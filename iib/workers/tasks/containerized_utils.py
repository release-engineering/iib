# SPDX-License-Identifier: GPL-3.0-or-later
"""This file contains utility functions for containerized IIB operations."""

import base64
import json
import logging
import os
import posixpath
import queue
import re
import shutil
import subprocess
import tempfile
import threading
import time
from contextlib import nullcontext
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple, Union

from operator_manifest.operator import ImageName

from iib.exceptions import ArtifactNotFoundError, IIBError, FileNotFoundInImageError
from iib.workers.api_utils import get_request, set_request_state, update_request
from iib.workers.config import get_worker_config
from iib.workers.tasks.iib_static_types import BundleImage, UpdateRequestPayload
from iib.workers.tasks.catalog_recovery import (
    catalog_producer,
    catalog_tree,
    retain_catalog_revision,
    verify_or_repair_catalog,
)
from iib.workers.tasks.build import _skopeo_copy, _update_index_image_pull_spec, _verify_index_image
from iib.workers.tasks.git_utils import (
    clone_git_repo,
    close_mr,
    create_mr,
    get_git_token,
    get_last_commit_sha,
    merge_mr,
    remote_branch_exists,
    resolve_git_url,
    revert_last_commit,
    revert_merged_commit,
)
from iib.workers.tasks.konflux_utils import (
    find_pipelinerun,
    get_pipelinerun_image_url,
    wait_for_pipeline_completion,
)
from iib.workers.tasks.oras_utils import (
    CONFIGS_TREE_ANNOTATION,
    GIT_COMMIT_ANNOTATION,
    INDEX_DB_SHA256_ANNOTATION,
    find_existing_index_db_artifact,
    get_index_tag,
    get_indexdb_artifact_pullspec,
    get_imagestream_artifact_pullspec,
    get_oras_artifact,
    get_request_indexdb_artifact_pullspec,
    index_db_sha256,
    push_oras_artifact,
    read_published_index_db_artifact,
    refresh_indexdb_cache_for_image,
    verify_indexdb_cache_for_image,
    verify_existing_index_db_artifact,
)
from iib.workers.tasks.utils import (
    get_image_label,
    get_resolved_image,
    run_cmd,
    run_skopeo_copy,
    sanitize_log_text,
    set_registry_token,
    skopeo_inspect,
)

log = logging.getLogger(__name__)


_REQUEST_ID_SENTINEL = '__IIB_REQUEST_ID__'
_CHAINED_REQUEST_TYPES = frozenset({'add', 'rm', 'fbc-operations'})


@dataclass(frozen=True)
class ChainedBuildSource:
    """Immutable ancestry and immediate-parent data for a chained build."""

    parent_request_id: int
    parent_index_image: str
    parent_index_image_resolved: str
    original_from_index: str
    ancestry: Tuple[int, ...]


def get_iib_output_request_id(image: str) -> Optional[int]:
    """Return the request ID when an image exactly matches an IIB output template."""
    conf = get_worker_config()
    registries = {conf['iib_registry']}
    if conf.get('iib_index_image_output_registry'):
        registries.add(conf['iib_index_image_output_registry'])

    for registry in registries:
        rendered = conf['iib_image_push_template'].format(
            registry=registry,
            request_id=_REQUEST_ID_SENTINEL,
        )
        pattern = re.escape(rendered).replace(
            re.escape(_REQUEST_ID_SENTINEL),
            r'(?P<request_id>[0-9]+)',
        )
        match = re.fullmatch(pattern, image)
        if match:
            return int(match.group('request_id'))
    return None


def resolve_chained_build_source(
    from_index: str,
    overwrite_from_index: bool,
    overwrite_from_index_token: Optional[str],
) -> Optional[ChainedBuildSource]:
    """Resolve immutable ancestry when ``from_index`` is an IIB build output."""
    parent_id = get_iib_output_request_id(from_index)
    if parent_id is None:
        return None
    if overwrite_from_index or overwrite_from_index_token:
        raise IIBError(
            f'Chained from_index {from_index} cannot be overwritten; '
            'IIB output images are read-only build results.'
        )

    current_image = from_index
    current_id: Optional[int] = parent_id
    seen: Set[int] = set()
    ancestry: List[int] = []
    immediate_parent: Optional[Dict[str, Any]] = None

    while current_id is not None:
        if current_id in seen:
            raise IIBError(f'Build chain contains a cycle at request {current_id}: {ancestry}')
        seen.add(current_id)
        ancestry.append(current_id)
        request_data = get_request(current_id)

        if request_data.get('state') != 'complete':
            raise IIBError(f'Parent request {current_id} is not complete.')
        if request_data.get('request_type') not in _CHAINED_REQUEST_TYPES:
            raise IIBError(
                f'Parent request {current_id} has unsupported request type '
                f"{request_data.get('request_type')!r}."
            )
        if request_data.get('index_image') != current_image:
            raise IIBError(
                f'Parent request {current_id} index_image '
                f"{request_data.get('index_image')!r} does not match "
                f'{current_image!r}.'
            )
        if not request_data.get('index_image_resolved'):
            raise IIBError(f'Parent request {current_id} has no resolved index image.')
        if immediate_parent is None:
            immediate_parent = request_data

        next_image = request_data.get('from_index')
        if not next_image:
            raise IIBError(f'Parent request {current_id} has no from_index.')
        current_image = next_image
        current_id = get_iib_output_request_id(current_image)

    if immediate_parent is None:
        raise IIBError(f'Failed to resolve parent request {parent_id}.')
    return ChainedBuildSource(
        parent_request_id=parent_id,
        parent_index_image=immediate_parent['index_image'],
        parent_index_image_resolved=immediate_parent['index_image_resolved'],
        original_from_index=current_image,
        ancestry=tuple(ancestry),
    )


def extract_files_from_image_non_privileged(image: str, src_path: str, dest_path: str) -> None:
    """
    Extract a file or directory from a container image, unprivileged.

    Delegates to ``oc image extract``, which correctly applies OCI layer and
    whiteout semantics and handles the absolute symlinks (e.g. /etc/alternatives,
    /etc/crypto-policies) and read-only cross-layer overwrites (e.g. /etc/machine-id)
    that a hand-rolled ``tarfile`` reconstruction of the whole root filesystem
    chokes on. It works without a container runtime, so it is safe in the
    unprivileged API/worker containers. ``oc`` is already installed in the worker
    base image (see docker/Dockerfile-base-image).

    ``oc image extract`` distinguishes files from directories by argument shape and
    exits 0 while extracting nothing when the path is absent, so this function
    probes both shapes and treats "nothing extracted" as a missing path:

    * directory: ``--path=<dir>/*:<dst>`` unpacks the directory's contents into
      ``dest_path`` (matching the previous copytree-of-contents behaviour);
    * file: ``--path=<file>:<dst>`` places the file at ``<dst>/<basename>``, which
      is then copied to ``dest_path`` (which may have a different basename).

    A glob on a file path matches nothing, so trying the directory form first is
    safe; the file form is only reached (a second ``oc`` invocation) when the
    directory form yields nothing.

    ``oc image extract`` only unpacks file entries: an empty directory (a directory
    with no files under it, e.g. an empty index's ``/configs``) contributes no
    entries and is indistinguishable here from an absent path — both raise
    ``FileNotFoundInImageError``. Callers that can legitimately expect an empty
    directory (because they hold another signal, such as the image's configs
    label) must catch this and treat it as empty rather than missing.

    :param str image: the pull specification of the container image
    :param str src_path: the absolute path within the container image to copy from
    :param str dest_path: the path on the local host to copy into
    :raises FileNotFoundInImageError: if src_path is absent (or an empty directory)
    :raises IIBError: if src_path is not absolute or ``oc image extract`` fails
    """
    if not src_path.startswith('/'):
        raise IIBError(f'src_path must be an absolute image path, got {src_path!r}')

    normalized = src_path.rstrip('/')
    if not normalized:
        raise IIBError(f'src_path must name a path under /, got {src_path!r}')

    with tempfile.TemporaryDirectory(prefix='iib-extract-') as temp_dir:
        temp_path = Path(temp_dir)

        # 1) Directory form: unpack the directory's children into a staging dir.
        dir_staging = temp_path / 'dir'
        dir_staging.mkdir()
        log.info('Extracting %s from image %s to %s', src_path, image, dest_path)
        run_cmd(
            [
                'oc',
                'image',
                'extract',
                '--confirm',
                f'--path={normalized}/*:{dir_staging.as_posix()}',
                image,
            ],
            exc_msg=f'Failed to extract {src_path} from image {image}',
        )
        if any(dir_staging.iterdir()):
            dest = Path(dest_path)
            dest.mkdir(parents=True, exist_ok=True)
            # Copy the directory's contents into dest_path, preserving any nested
            # symlinks verbatim (symlinks=True) rather than resolving them against
            # the host root during the copy.
            shutil.copytree(dir_staging, dest, dirs_exist_ok=True, symlinks=True)
            log.info(
                'Extracted %s from image %s to %s as a directory (glob form)',
                src_path,
                image,
                dest_path,
            )
            return
        log.debug(
            'Directory-glob form matched nothing for %s in image %s; trying no-glob form',
            src_path,
            image,
        )

        # 2) File form: the path is a single file, placed at <staging>/<basename>.
        file_staging = temp_path / 'file'
        file_staging.mkdir()
        run_cmd(
            [
                'oc',
                'image',
                'extract',
                '--confirm',
                f'--path={normalized}:{file_staging.as_posix()}',
                image,
            ],
            exc_msg=f'Failed to extract {src_path} from image {image}',
        )
        extracted_file = file_staging / posixpath.basename(normalized)
        if extracted_file.is_file():
            dest = Path(dest_path)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(extracted_file, dest)
            log.info(
                'Extracted %s from image %s to %s as a file (no-glob form)',
                src_path,
                image,
                dest_path,
            )
            return

        # 3) Neither shape produced output. Because 'oc image extract' unpacks only
        # file entries, this means src_path is either absent or an empty directory
        # (the two are indistinguishable here). Raise the specific
        # FileNotFoundInImageError (a subclass of IIBError) so callers can tell this
        # apart from an 'oc' failure above and, where they have another signal (e.g.
        # a configs label), treat an empty directory as empty rather than missing.
        log.error(
            'Nothing extracted for %s in image %s: neither the directory-glob nor the '
            'no-glob form of "oc image extract" produced output (path is absent or an '
            'empty directory)',
            src_path,
            image,
        )
        raise FileNotFoundInImageError(f'Path {src_path} not found in image {image}.')


def _reject_escaping_symlinks(root: str, image: str, description: str) -> None:
    """
    Fail if any symlink under ``root`` resolves outside of ``root``.

    Content extracted from an index image is copied into the git catalog and
    committed. ``extract_files_from_image_non_privileged`` deliberately stages
    with ``symlinks=True`` so a link is never followed against the worker's own
    filesystem, but that only defers the question: a later plain
    ``shutil.copytree`` resolves what the link points at, and an image carrying
    ``/configs/x -> /etc/passwd`` would get host content committed and pushed.

    An FBC catalog is declarative JSON/YAML, so a symlink leaving the extraction
    root is not a legitimate shape for an index image to have. Reject it by name
    rather than silently dropping it, so a malformed or hostile image is
    reported instead of quietly producing a subtly wrong catalog. Links that
    stay inside ``root`` are left alone.

    :param str root: The extraction directory to validate.
    :param str image: The image the content came from, for the error message.
    :param str description: What ``root`` holds, for the error message.
    :raises IIBError: If a symlink under ``root`` points outside of ``root``.
    """
    root_resolved = Path(root).resolve()
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        for name in dirnames + filenames:
            entry = Path(dirpath) / name
            if not entry.is_symlink():
                continue
            # resolve() walks the whole link chain and, being non-strict, still
            # yields a path for a dangling link -- so an absolute link to a
            # non-existent host path is caught here too.
            target = entry.resolve()
            if target.is_relative_to(root_resolved):
                continue
            raise IIBError(
                f"{description} in image {image} contains a symlink that points outside "
                f"the extracted content: {entry.relative_to(root)} -> {os.readlink(entry)}."
            )


def extract_catalog_from_image(from_index_resolved: str, temp_dir: str) -> str:
    """Extract FBC configs from an index image, unprivileged.

    The caller must pass the digest-resolved pullspec (``from_index_resolved``),
    not the mutable tag, so the extracted content matches the image the request
    already inspected during prebuild.

    :param str from_index_resolved: The digest-resolved from_index image pullspec.
    :param str temp_dir: Base temp directory for extraction.
    :return: Path to the extracted configs directory.
    :rtype: str
    :raises IIBError: If the image has no FBC configs label or if its configs tree
        contains a symlink pointing outside the extracted content.
    """
    configs_label = get_image_label(
        from_index_resolved, 'operators.operatorframework.io.index.configs.v1'
    )
    if not configs_label:
        raise IIBError(f"Index image {from_index_resolved} does not contain a file-based catalog.")

    configs_dir = str(Path(temp_dir) / 'extracted_configs')
    log.info(
        'Extracting FBC configs from %s (label path %s) to %s',
        from_index_resolved,
        configs_label,
        configs_dir,
    )
    try:
        extract_files_from_image_non_privileged(from_index_resolved, configs_label, configs_dir)
    except FileNotFoundInImageError:
        # The image declares a configs label but nothing is stored under it. 'oc
        # image extract' cannot represent an empty directory, so this is an empty
        # FBC catalog (an empty index), not a broken image. Use an empty configs
        # directory; the handler's add/rm operation writes the operators into it.
        log.info(
            'Configs path %s in %s is empty; using an empty catalog directory at %s',
            configs_label,
            from_index_resolved,
            configs_dir,
        )
        Path(configs_dir).mkdir(parents=True, exist_ok=True)

    # The configs tree is committed to git verbatim, so refuse one that would
    # drag content in from outside the extraction root when it is copied.
    _reject_escaping_symlinks(configs_dir, from_index_resolved, 'FBC configs directory')
    return configs_dir


def extract_catalog_and_db_from_image(from_index_resolved: str, temp_dir: str) -> Tuple[str, str]:
    """
    Extract FBC configs and index.db from an index image, unprivileged.

    Used on the divergent-tag path where no git branch / ORAS artifact exists yet.
    The image is the source of truth for its own content.

    The caller must pass the digest-resolved pullspec (``from_index_resolved``),
    not the mutable tag, so the extracted content matches the image the request
    already inspected during prebuild (OPM version, build metadata) and so the
    repeated image reads here cannot disagree with each other.

    Only the FBC configs and the hidden index.db are extracted. The hidden db is
    the sole source of truth for the SQLite index; there is no fallback to the
    labeled database path and no synthesised empty db. An image that carries no
    hidden index.db has not been onboarded to the containerized build flow and
    the request is failed so the image can be onboarded first.

    The configs label is the signal that the image declares an FBC root, so a
    declared-but-empty configs directory (an empty index, whose ``/configs`` holds
    no files) is treated as an empty catalog rather than a missing path — the
    divergent add/rm operation then populates it.

    :param str from_index_resolved: The digest-resolved from_index image pullspec.
    :param str temp_dir: Base temp directory for extraction.
    :return: Tuple of (configs_dir_path, index_db_path).
    :rtype: Tuple[str, str]
    :raises IIBError: If the image has no FBC configs label, if its configs tree
        contains a symlink pointing outside the extracted content, if it carries
        no hidden index.db, or if the hidden-db extraction fails for any other
        reason (e.g. a registry, OCI parsing, layer, or tar error).
    """
    configs_dir = extract_catalog_from_image(from_index_resolved, temp_dir)

    index_db_path = str(Path(temp_dir) / 'extracted_index.db')
    conf = get_worker_config()
    hidden_db_path = conf['hidden_index_db_path']

    try:
        # The hidden db is the only source of truth for the SQLite index.
        log.info(
            'Extracting hidden index.db from %s (image path %s) to %s',
            from_index_resolved,
            hidden_db_path,
            index_db_path,
        )
        extract_files_from_image_non_privileged(from_index_resolved, hidden_db_path, index_db_path)
    except FileNotFoundInImageError as e:
        raise IIBError(
            f"No index.db found in image {from_index_resolved} at hidden path "
            f"{hidden_db_path}. Onboard the image to build."
        ) from e

    log.info('Extracted FBC configs to %s and index.db to %s', configs_dir, index_db_path)
    return configs_dir, index_db_path


class ValidateBundlesThread(threading.Thread):
    """Thread to validate whether the bundle pullspecs are present in the registry."""

    def __init__(self, bundles_queue: queue.Queue) -> None:
        """
        Initialize the thread to validate whether the bundle pullspecs are present in the registry.

        :param queue.Queue bundles_queue: the queue of bundles to validate
        """
        super().__init__()
        self.bundles_queue = bundles_queue
        self.exception: Optional[Exception] = None
        self.bundle: Optional[str] = None

    def run(self) -> None:
        """Execute the validation of the bundle pullspecs."""
        bundle = None
        try:
            while not self.bundles_queue.empty():
                bundle = self.bundles_queue.get()
                b_path = str(bundle["bundlePath"]) if isinstance(bundle, dict) else str(bundle)
                skopeo_inspect(f'docker://{b_path}', '--raw', return_json=False)
        except IIBError as e:
            self.bundle = bundle
            bundle_str = (
                bundle["bundlePath"]
                if bundle and isinstance(bundle, dict) and "bundlePath" in bundle
                else bundle
            )
            log.error(
                "Error validating bundle %s: %s",
                sanitize_log_text(str(bundle_str)),
                sanitize_log_text(str(e)),
            )
            self.exception = e
        finally:
            while not self.bundles_queue.empty():
                self.bundles_queue.task_done()


def wait_for_bundle_validation_threads(validation_threads: List[ValidateBundlesThread]) -> None:
    """
    Wait for all bundle validation threads to complete.

    :param list threads: the list of threads to wait for
    """
    for t in validation_threads:
        t.join()
        if t.exception:
            if t.bundle and isinstance(t.bundle, dict) and "bundlePath" in t.bundle:
                bundle_str = t.bundle["bundlePath"]
            else:
                bundle_str = str(t.bundle) if t.bundle else "unknown"
            safe_exception = sanitize_log_text(str(t.exception))
            safe_bundle = sanitize_log_text(str(bundle_str))
            log.error("Error validating bundle %s: %s", safe_bundle, safe_exception)
            raise IIBError(f"Error validating bundle {safe_bundle}: {safe_exception}")


def validate_bundles_in_parallel(
    bundles: Union[List[BundleImage], List[str]], threads=5, wait=True
) -> Optional[List[ValidateBundlesThread]]:
    """
    Validate bundles in parallel.

    :param list bundles: the list of bundles or bundle pullspecsto validate
    :param int threads: the number of threads to use
    :param bool wait: whether to wait for all threads to complete
    :return: the list of threads if not waiting, None otherwise
    :rtype: Optional[List[ValidateBundlesThread]]
    """
    bundles_queue: queue.Queue[Union[BundleImage, str]] = queue.Queue()

    for bundle in bundles:
        bundles_queue.put(bundle)

    validation_threads: List[ValidateBundlesThread] = []
    for _ in range(threads):
        validation_thread = ValidateBundlesThread(bundles_queue)
        validation_threads.append(validation_thread)
        validation_thread.start()

    if wait:
        wait_for_bundle_validation_threads(validation_threads)
    else:
        return validation_threads
    return None


def pull_index_db_artifact(from_index: str, temp_dir: str) -> str:
    """
    Pull index.db artifact from registry, using ImageStream cache if available.

    This function determines whether to use OpenShift ImageStream cache or pull directly
    from the registry based on the iib_use_imagestream_cache configuration.

    :param str from_index: The from_index pullspec
    :param str temp_dir: Temporary directory where the artifact will be extracted
    :return: Path to the directory containing the extracted artifact
    :rtype: str
    :raises IIBError: If the artifact does not exist (the image was never onboarded) or if the
        pull fails for any other reason. The two cases carry different messages.
    """
    conf = get_worker_config()
    if conf.get('iib_use_imagestream_cache', False):
        log.info('ImageStream cache is enabled. Checking cache sync status.')
        # Only ImageStream-specific operations are inside the try/except.
        # If the ImageStream pull succeeds, return early. Otherwise fall
        # through to the Quay pull below so that Quay failures are never
        # masked as ImageStream cache errors.
        try:
            if verify_indexdb_cache_for_image(from_index):
                log.info('Index.db cache is synced. Pulling from ImageStream.')
                imagestream_ref = get_imagestream_artifact_pullspec(from_index)
                artifact_dir = get_oras_artifact(
                    imagestream_ref,
                    temp_dir,
                )
                return artifact_dir
            else:
                # Cache is stale — refresh it for future requests
                log.info('Index.db cache is not synced. Refreshing cache.')
                refresh_indexdb_cache_for_image(from_index)
        except IIBError as e:
            log.warning(
                'ImageStream cache access failed, falling back to Quay: %s',
                sanitize_log_text(str(e)),
            )
    else:
        log.info('ImageStream cache is disabled. Pulling index.db artifact directly from registry.')

    # Pull directly from Quay — either cache is disabled, stale, or unavailable
    artifact_ref = get_indexdb_artifact_pullspec(from_index)
    log.info('Pulling index.db artifact %s into %s', sanitize_log_text(artifact_ref), temp_dir)
    try:
        return get_oras_artifact(
            artifact_ref,
            temp_dir,
        )
    except ArtifactNotFoundError as e:
        log.error(
            'index.db artifact %s not found for image %s',
            sanitize_log_text(artifact_ref),
            sanitize_log_text(from_index),
        )
        raise IIBError(
            f"No index.db found for the image {sanitize_log_text(from_index)} "
            f"(artifact {sanitize_log_text(artifact_ref)}). "
            "Onboard the image to build."
        ) from e
    except IIBError as e:
        # The registry could not answer (unreachable, auth, 5xx). Telling the user to onboard
        # an image that is already onboarded sends them down the wrong path, so say what
        # actually happened and let the request be retried.
        log.error(
            'Failed to pull index.db artifact %s for image %s',
            sanitize_log_text(artifact_ref),
            sanitize_log_text(from_index),
        )
        raise IIBError(
            f"Failed to pull the index.db artifact {sanitize_log_text(artifact_ref)} "
            f"for the image {sanitize_log_text(from_index)}: "
            f"{sanitize_log_text(str(e))}. This is not a missing artifact; "
            "the registry could not be reached or "
            "refused the request."
        ) from e


def fetch_and_verify_request_index_db_artifact(
    index_image_resolved: str, request_id: int, temp_dir: str
) -> str:
    """
    Fetch a request-specific index.db artifact and verify its payload.

    :param str index_image_resolved: The producing request's resolved output image.
    :param int request_id: The producing IIB request ID.
    :param str temp_dir: Directory where the artifact should be downloaded.
    :return: Path to the canonical or legacy-compatible index database payload.
    :rtype: str
    :raises IIBError: If the artifact cannot be fetched or has no supported payload.
    """
    artifact_ref = get_request_indexdb_artifact_pullspec(index_image_resolved, request_id)
    try:
        artifact_dir = get_oras_artifact(artifact_ref, temp_dir)
    except ArtifactNotFoundError as e:
        raise IIBError(
            f'Request-specific index.db artifact {sanitize_log_text(artifact_ref)} not found for '
            f'parent request {request_id}.'
        ) from e
    except IIBError as e:
        raise IIBError(
            f'Failed to pull request-specific index.db artifact '
            f'{sanitize_log_text(artifact_ref)}: '
            f'{sanitize_log_text(str(e))}'
        ) from e

    index_db = Path(artifact_dir) / 'index.db'
    if not index_db.is_file():
        # Divergent builds published this basename before payload normalization.
        legacy_index_db = Path(artifact_dir) / 'extracted_index.db'
        if not legacy_index_db.is_file():
            raise IIBError(f'Index.db file not found at {index_db}.')
        return str(legacy_index_db)
    return str(index_db)


def write_build_metadata(
    local_repo_path: str,
    opm_version: str,
    ocp_version: str,
    distribution_scope: str,
    binary_image: str,
    request_id: int,
    arches: set,
) -> None:
    """
    Write build metadata file for Konflux build task.

    This function creates a JSON metadata file that contains information needed by the
    Konflux build task, including OPM version, labels, binary image, request ID, and arches.

    :param str local_repo_path: Path to local Git repository
    :param str opm_version: OPM version string (e.g., "opm-1.40.0")
    :param str ocp_version: OCP version (e.g., "v4.19")
    :param str distribution_scope: Distribution scope (e.g., "PROD")
    :param str binary_image: Binary image pullspec
    :param int request_id: Request ID
    :param set arches: Set of architectures (e.g., {'amd64', 's390x'})
    """
    metadata = {
        'opm_version': opm_version,
        'labels': {
            'com.redhat.index.delivery.version': ocp_version,
            'com.redhat.index.delivery.distribution_scope': distribution_scope,
        },
        'binary_image': binary_image,
        'request_id': request_id,
        'arches': sorted(list(arches)),
    }

    metadata_path = Path(local_repo_path) / '.iib-build-metadata.json'
    with open(metadata_path, 'w') as f:
        json.dump(metadata, f, indent=2)

    log.info('Written build metadata to %s', str(metadata_path))


def get_list_of_output_pullspec(
    request_id: int, build_tags: Optional[List[str]] = None
) -> List[str]:
    """
    Build list of output pull specifications for index images.

    Creates pull specs for the request ID and any additional build tags,
    using the worker configuration template.

    :param int request_id: The IIB request ID
    :param Optional[List[str]] build_tags: Additional tags to create pull specs for
    :return: List of output pull specifications
    :rtype: List[str]
    """
    _tags = [str(request_id)]
    if build_tags:
        _tags.extend(build_tags)
    conf = get_worker_config()
    output_pull_specs = []
    for tag in _tags:
        output_pull_spec = conf['iib_image_push_template'].format(
            registry=conf['iib_registry'], request_id=tag
        )
        output_pull_specs.append(output_pull_spec)
    return output_pull_specs


def push_index_db_artifact(
    request_id: int,
    from_index: str,
    index_db_path: str,
    operators: List[str],
    output_image: str,
    overwrite_from_index: bool = False,
    request_type: str = 'rm',
    git_commit: Optional[str] = None,
    configs_tree: Optional[str] = None,
) -> None:
    """
    Push the updated index.db artifact for the built image.

    When the database exists, publish a per-request tag for traceability.
    Overwrites also require an artifact tagged by the output image digest so that
    subsequent builds can find the matching database as soon as the index tag moves.
    A retry may reuse that digest tag only when its producer, Git revision,
    configs tree, and database bytes all match. The original digest's artifact
    remains available if publication fails.

    :param int request_id: The IIB request ID
    :param str from_index: The from_index pullspec
    :param str index_db_path: Path to the index.db file to push
    :param List[str] operators: List of operators involved in the operation
    :param str output_image: The built output image pullspec, used to derive the content key
    :param bool overwrite_from_index: Whether to publish the artifact for the output digest
    :param str request_type: Type of request (e.g., 'rm', 'add')
    :param Optional[str] git_commit: Built Git revision to bind to the artifact
    :param Optional[str] configs_tree: Object ID of the built configs tree
    :raises IIBError: If an overwrite lacks a database or Git binding, an existing
        digest tag conflicts, or the artifact push fails
    """
    if not (index_db_path and Path(index_db_path).exists()):
        if overwrite_from_index:
            raise IIBError(
                f'Cannot publish overwrite for request {request_id}: updated index.db is missing'
            )
        return

    index_db_file = Path(index_db_path)
    index_db_dir = str(index_db_file.parent)

    set_request_state(request_id, 'in_progress', 'Pushing updated index database')
    request_artifact_ref = get_request_indexdb_artifact_pullspec(output_image, request_id)
    artifact_refs = [request_artifact_ref]
    if overwrite_from_index:
        if not git_commit or not configs_tree:
            raise IIBError('Cannot publish overwrite without a Git catalog binding')
        # For digest D and request 42, publish both idb-D-42 (traceability) and
        # idb-D (lookup by the next build after the index tag advances to D).
        artifact_refs.append(get_indexdb_artifact_pullspec(output_image))

    annotations = {
        'request_id': str(request_id),
        'request_type': request_type,
        'from_index': from_index,
        'output_image': output_image,
    }
    if git_commit and configs_tree:
        annotations[GIT_COMMIT_ANNOTATION] = git_commit
        annotations[CONFIGS_TREE_ANNOTATION] = configs_tree
        annotations[INDEX_DB_SHA256_ANNOTATION] = index_db_sha256(index_db_path)
    if operators:
        annotations['operators'] = ','.join(operators)

    # ORAS preserves local filenames in the payload. Stage noncanonical inputs
    # without renaming or overwriting the source database used by the build.
    with (
        nullcontext(index_db_dir)
        if index_db_file.name == 'index.db'
        else tempfile.TemporaryDirectory(prefix='iib-index-db-')
    ) as artifact_dir:
        if index_db_file.name != 'index.db':
            shutil.copyfile(index_db_file, Path(artifact_dir) / 'index.db')
        log.info('Pushing index.db from directory: %s', artifact_dir)
        existing = None
        if overwrite_from_index:
            # Check the immutable digest tag before either upload. A conflicting
            # binding must not be replaced, including on a Celery retry.
            existing = find_existing_index_db_artifact(output_image, artifact_dir)
            if existing is not None:
                verify_existing_index_db_artifact(
                    existing,
                    request_id=request_id,
                    git_commit=git_commit or '',
                    configs_tree=configs_tree or '',
                    index_db_path=index_db_path,
                )
        for artifact_ref in artifact_refs:
            if existing is not None and artifact_ref == existing.artifact_ref:
                continue
            push_oras_artifact(
                artifact_ref=artifact_ref,
                local_path='index.db',
                cwd=artifact_dir,
                annotations=annotations.copy(),
            )
            log.info('Pushed %s to registry', artifact_ref)


def cleanup_on_failure(
    mr_details: Optional[Dict[str, str]],
    last_commit_sha: Optional[str],
    index_git_repo: Optional[str],
    overwrite_from_index: bool,
    request_id: int,
    from_index: str,
    index_repo_map: Dict[str, str],
    reason: str = "error",
) -> None:
    """
    Clean up Git changes after a build or replication failure.

    Close an open MR or undo a direct push. Content-addressed artifacts need no rollback.

    :param Optional[Dict[str, str]] mr_details: Details of the merge request if one was created
    :param Optional[str] last_commit_sha: The SHA of the last commit
    :param Optional[str] index_git_repo: URL of the Git repository
    :param bool overwrite_from_index: Whether to overwrite the from_index
    :param int request_id: The IIB request ID
    :param str from_index: The from_index pullspec
    :param Dict[str, str] index_repo_map: Mapping of index images to Git repositories
    :param str reason: Reason for the cleanup (used in log messages)
    """
    if mr_details and index_git_repo:
        # If we created an MR, just close it (commit is only in feature branch)
        log.info("Closing merge request due to %s", sanitize_log_text(reason))
        try:
            close_mr(mr_details, index_git_repo)
            log.info(
                "Closed merge request: %s",
                sanitize_log_text(str(mr_details.get('mr_url') or '')),
            )
        except Exception as close_error:
            log.warning("Failed to close merge request: %s", sanitize_log_text(str(close_error)))
    elif overwrite_from_index and last_commit_sha:
        log.error("Reverting commit due to %s", sanitize_log_text(reason))
        try:
            revert_last_commit(
                request_id=request_id,
                from_index=from_index,
                index_repo_map=index_repo_map,
            )
        except Exception as revert_error:
            log.error("Failed to revert commit: %s", sanitize_log_text(str(revert_error)))
    else:
        log.error(
            "Neither MR nor commit to revert. No cleanup needed for %s",
            sanitize_log_text(reason),
        )


class BuildSourceKind(str, Enum):
    """Describe how build content and Git/Konflux scaffolding are sourced."""

    STANDARD = 'standard'
    DIVERGENT = 'divergent'
    CHAINED = 'chained'


@dataclass(frozen=True)
class BuildSources:
    """Resolved inputs and merge policy for a containerized build."""

    index_git_repo: str
    local_git_repo_path: str
    localized_git_catalog_path: str
    index_db_path: Optional[str]  # None => caller pulls; set => verified or extracted DB
    target_branch: str
    source_kind: BuildSourceKind

    @property
    def merge_allowed(self) -> bool:
        """Return whether a build may merge its generated merge request."""
        return self.source_kind is BuildSourceKind.STANDARD


def prepare_build_sources(
    request_id: int,
    from_index: str,
    from_index_resolved: str,
    temp_dir: str,
    ocp_version: str,
    index_to_gitlab_push_map: Dict[str, str],
    overwrite_from_index: bool,
    overwrite_from_index_token: Optional[str] = None,
) -> BuildSources:
    """
    Resolve Git/Konflux scaffolding and content for a containerized build.

    Standard path: a branch named after the image tag exists -> build against it
    (overwrite allowed). For overwrites, use one digest-pinned Quay artifact to
    select the database and verify or repair that Git branch before returning.
    Divergent path: no branch for the tag -> reject
    overwrite, reuse the base OCP branch's Konflux Component, and seed content
    by extracting configs+index.db from the image. Chained path: select Git
    scaffolding from the original ancestor and seed configs+index.db from the
    immediate parent's immutable outputs.

    Standard/divergent branch selection keys on the mutable tag
    (``from_index``), but divergent content is extracted from the digest-resolved pullspec
    (``from_index_resolved``) so it matches the image the request already
    inspected during prebuild and cannot drift if the tag moves mid-request.
    The same resolved pullspec selects the published pair on the overwrite path.

    :param int request_id: The IIB request ID
    :param str from_index: The from_index pullspec (tag form, used for branch selection)
    :param str from_index_resolved: The digest-resolved from_index pullspec (content source)
    :param str temp_dir: Temporary directory to clone into / extract to
    :param str ocp_version: Base OCP version branch, e.g. "v4.19"
    :param Dict[str, str] index_to_gitlab_push_map: Mapping of index images to Git repositories
    :param bool overwrite_from_index: Whether the request wants to overwrite from_index
    :param Optional[str] overwrite_from_index_token: Registry credentials supplied for overwrite
    :return: The resolved build sources
    :rtype: BuildSources
    :raises IIBError: if the git mapping is missing, overwrite is requested on
        the divergent or chained path, or required Git scaffolding is not onboarded.
    """
    index_db_path: Optional[str]
    chained_source = resolve_chained_build_source(
        from_index, overwrite_from_index, overwrite_from_index_token
    )
    mapping_index = chained_source.original_from_index if chained_source else from_index
    index_git_repo = resolve_git_url(
        from_index=mapping_index,
        index_repo_map=index_to_gitlab_push_map,
    )
    if not index_git_repo:
        raise IIBError(
            f"Git repository mapping not found for from_index: {mapping_index}. "
            "index_to_gitlab_push_map is required."
        )
    token_name, git_token = get_git_token(index_git_repo)

    tag = get_index_tag(mapping_index)

    if chained_source:
        target_branch = tag
        if not remote_branch_exists(index_git_repo, target_branch, token_name, git_token):
            target_branch = ocp_version
            if not remote_branch_exists(index_git_repo, target_branch, token_name, git_token):
                raise IIBError(
                    f"Base OCP branch '{target_branch}' is not onboarded for "
                    f'{sanitize_log_text(index_git_repo)}; chained build '
                    'scaffolding is unavailable.'
                )

        set_request_state(request_id, 'in_progress', 'Cloning Git repository')
        local_git_repo_path = Path(temp_dir) / 'git' / target_branch
        local_git_repo_path.mkdir(parents=True, exist_ok=True)
        clone_git_repo(
            index_git_repo,
            target_branch,
            token_name,
            git_token,
            str(local_git_repo_path),
        )
        catalog_path = local_git_repo_path / 'configs'
        if not catalog_path.exists():
            raise IIBError(f'Catalogs directory not found in {local_git_repo_path}')

        parent_catalog = extract_catalog_from_image(
            chained_source.parent_index_image_resolved, temp_dir
        )
        shutil.rmtree(catalog_path)
        shutil.copytree(parent_catalog, catalog_path, symlinks=True)
        index_db_path = fetch_and_verify_request_index_db_artifact(
            chained_source.parent_index_image_resolved,
            chained_source.parent_request_id,
            temp_dir,
        )
        return BuildSources(
            index_git_repo=index_git_repo,
            local_git_repo_path=str(local_git_repo_path),
            localized_git_catalog_path=str(catalog_path),
            index_db_path=index_db_path,
            target_branch=target_branch,
            source_kind=BuildSourceKind.CHAINED,
        )

    set_request_state(request_id, 'in_progress', 'Cloning Git repository')

    if remote_branch_exists(index_git_repo, tag, token_name, git_token):
        # Normal path — build against the tag branch. Overwrites read one
        # pinned artifact and repair the branch before applying the request.
        target_branch = tag
        local_git_repo_path = Path(temp_dir) / 'git' / target_branch
        local_git_repo_path.mkdir(parents=True, exist_ok=True)
        clone_git_repo(
            index_git_repo, target_branch, token_name, git_token, str(local_git_repo_path)
        )
        catalog_path = local_git_repo_path / 'configs'
        # An interrupted overwrite may have removed the whole tracked tree.
        # Check for configs/ only after the published revision can restore it.
        if not catalog_path.exists() and not overwrite_from_index:
            raise IIBError(f"Catalogs directory not found in {local_git_repo_path}")
        index_db_path = None
        if overwrite_from_index:
            published_artifact = read_published_index_db_artifact(from_index_resolved, temp_dir)
            verify_or_repair_catalog(
                repo=str(local_git_repo_path),
                repo_url=index_git_repo,
                branch=target_branch,
                image=from_index,
                published=from_index_resolved,
                token=overwrite_from_index_token,
                revision=published_artifact.git_commit,
                tree=published_artifact.configs_tree,
                producer=str(published_artifact.request_id),
                request_id=request_id,
            )
            index_db_path = published_artifact.index_db_path
        if not catalog_path.exists():
            raise IIBError(f"Catalogs directory not found in {local_git_repo_path}")
        return BuildSources(
            index_git_repo=index_git_repo,
            local_git_repo_path=str(local_git_repo_path),
            localized_git_catalog_path=str(catalog_path),
            index_db_path=index_db_path,
            target_branch=target_branch,
            source_kind=BuildSourceKind.STANDARD,
        )

    # Divergent path.
    if overwrite_from_index:
        raise IIBError(
            f"Cannot overwrite tag '{tag}' of {from_index}: no onboarded branch/Component "
            f"exists for it. Onboard a '{tag}' branch to enable overwrite."
        )

    target_branch = ocp_version
    if not remote_branch_exists(index_git_repo, target_branch, token_name, git_token):
        raise IIBError(
            f"Base OCP branch '{target_branch}' is not onboarded for "
            f"{sanitize_log_text(index_git_repo)}. "
            "Onboard the index before building divergent tags."
        )

    local_git_repo_path = Path(temp_dir) / 'git' / target_branch
    local_git_repo_path.mkdir(parents=True, exist_ok=True)
    clone_git_repo(index_git_repo, target_branch, token_name, git_token, str(local_git_repo_path))

    # Content from the image (source of truth), scaffolding from the OCP branch.
    # Extract from the digest-resolved pullspec, not the mutable tag.
    extracted_configs, extracted_db = extract_catalog_and_db_from_image(
        from_index_resolved, temp_dir
    )
    catalog_path = local_git_repo_path / 'configs'
    if catalog_path.exists():
        shutil.rmtree(catalog_path)
    # symlinks=True for the same reason as the extraction copy: escaping links are
    # already rejected, and the ones that remain are internal to the catalog, so copy
    # them verbatim instead of materializing duplicate regular files in the commit.
    shutil.copytree(extracted_configs, catalog_path, symlinks=True)

    return BuildSources(
        index_git_repo=index_git_repo,
        local_git_repo_path=str(local_git_repo_path),
        localized_git_catalog_path=str(catalog_path),
        index_db_path=extracted_db,
        target_branch=target_branch,
        source_kind=BuildSourceKind.DIVERGENT,
    )


def prepare_git_repository_for_build(
    request_id: int,
    from_index: str,
    temp_dir: str,
    branch: str,
    index_to_gitlab_push_map: Dict[str, str],
    allow_missing_catalog: bool = False,
) -> Tuple[str, str, str]:
    """
    Set up and clone Git repository for containerized build.

    This function resolves the Git repository URL from the from_index,
    gets the Git token, clones the repository, and normally verifies that
    ``configs/`` exists. Merge overwrites defer this check until recovery has
    had a chance to restore a branch whose entire tracked catalog was removed.

    Intentionally retained alongside :func:`prepare_build_sources` for the request
    types where divergent-tag detection does not apply (merge, create_empty_index).
    These requests require the caller-selected branch. Merge overwrites select
    it from the target image tag.

    :param int request_id: The IIB request ID
    :param str from_index: The from_index pullspec
    :param str temp_dir: Temporary directory where repository will be cloned
    :param str branch: Git branch to clone
    :param Dict[str, str] index_to_gitlab_push_map: Mapping of index images to Git repositories
    :param bool allow_missing_catalog: Let the caller restore an absent catalog before use.
    :return: Tuple of (index_git_repo, local_git_repo_path, localized_git_catalog_path)
    :rtype: Tuple[str, str, str]
    :raises IIBError: If chaining is unsupported, the Git repository cannot be
        resolved, or the required configs directory is not found.
    """
    parent_request_id = get_iib_output_request_id(from_index)
    if parent_request_id is not None:
        raise IIBError(
            'Chaining is only supported for add, rm, and fbc-operations requests; '
            f'{from_index} is the output of request {parent_request_id}.'
        )

    # Get Git repository information
    index_git_repo = resolve_git_url(from_index=from_index, index_repo_map=index_to_gitlab_push_map)
    if not index_git_repo:
        raise IIBError(
            f"Git repository mapping not found for from_index: {from_index}. "
            "index_to_gitlab_push_map is required."
        )
    log.info("Git repo for %s: %s", from_index, sanitize_log_text(index_git_repo))

    token_name, git_token = get_git_token(index_git_repo)

    # Clone Git repository
    set_request_state(request_id, 'in_progress', 'Cloning Git repository')
    local_git_repo_path = Path(temp_dir) / 'git' / branch
    local_git_repo_path.mkdir(parents=True, exist_ok=True)

    clone_git_repo(index_git_repo, branch, token_name, git_token, str(local_git_repo_path))

    localized_git_catalog_path = local_git_repo_path / 'configs'
    if not localized_git_catalog_path.exists() and not allow_missing_catalog:
        raise IIBError(f"Catalogs directory not found in {local_git_repo_path}")

    return index_git_repo, str(local_git_repo_path), str(localized_git_catalog_path)


def fetch_and_verify_index_db_artifact(
    from_index: str,
    temp_dir: str,
) -> str:
    """
    Pull index.db artifact and verify it exists.

    This function pulls the index.db artifact from the registry and verifies
    that the file exists in the expected location.

    :param str from_index: The from_index pullspec
    :param str temp_dir: Temporary directory where artifact will be extracted
    :return: Path to the index.db file
    :rtype: str
    :raises IIBError: If index.db file not found after pulling
    """
    artifact_dir = pull_index_db_artifact(from_index, temp_dir)
    artifact_index_db_file = Path(artifact_dir) / "index.db"

    log.debug("Artifact DB path %s", artifact_index_db_file)
    if not artifact_index_db_file.exists():
        log.error("Index.db file not found at %s", artifact_index_db_file)
        raise IIBError(f"Index.db file not found at {artifact_index_db_file}")

    return str(artifact_index_db_file)


def git_commit_and_create_mr(
    request_id: int,
    local_git_repo_path: str,
    index_git_repo: str,
    branch: str,
    commit_message: str,
) -> Tuple[Dict[str, str], str]:
    """
    Commit changes and trigger Konflux pipeline by creating an MR.

    All requests (both overwrite and throw-away) go through the MR path.
    The environment name from worker config is used to prefix the source branch,
    enabling PaC CEL expression routing to the correct Konflux tenant.

    :param int request_id: The IIB request ID
    :param str local_git_repo_path: Path to local Git repository
    :param str index_git_repo: URL of the Git repository
    :param str branch: Git branch name
    :param str commit_message: Commit message to use
    :return: Tuple of (mr_details, last_commit_sha)
    :rtype: Tuple[Dict[str, str], str]
    """
    set_request_state(request_id, 'in_progress', 'Committing changes to Git repository')
    log.info("Committing changes to Git repository. Triggering KONFLUX pipeline.")

    conf = get_worker_config()
    environment_name = conf.get('iib_environment_name')

    mr_details = create_mr(
        request_id=request_id,
        local_repo_path=local_git_repo_path,
        repo_url=index_git_repo,
        branch=branch,
        commit_message=commit_message,
        environment_name=environment_name,
    )
    log.info("Created merge request: %s", sanitize_log_text(str(mr_details.get('mr_url') or '')))

    last_commit_sha = get_last_commit_sha(local_repo_path=local_git_repo_path)

    return mr_details, last_commit_sha


def monitor_pipeline_and_extract_image(request_id: int, last_commit_sha: str) -> str:
    """
    Wait for Konflux pipeline to complete and return the built image URL.

    This function finds the pipelinerun associated with the commit SHA,
    waits for it to complete, and extracts the built image URL from the results.

    :param int request_id: The IIB request ID
    :param str last_commit_sha: SHA of the last commit that triggered the pipeline
    :return: URL of the built image
    :rtype: str
    :raises IIBError: If pipelinerun not found or pipeline fails
    """
    # Wait for Konflux pipeline
    set_request_state(request_id, 'in_progress', 'Waiting on KONFLUX build')

    # find_pipelinerun has retry decorator to handle delays in pipelinerun creation
    pipelines = find_pipelinerun(last_commit_sha)

    # Get the first pipelinerun (should typically be only one)
    pipelinerun = pipelines[0]
    pipelinerun_name = pipelinerun.get('metadata', {}).get('name')
    if not pipelinerun_name:
        raise IIBError("Pipelinerun name not found in pipeline metadata")

    run = wait_for_pipeline_completion(pipelinerun_name)

    return get_pipelinerun_image_url(pipelinerun_name, run)


def replicate_image_to_tagged_destinations(
    request_id: int,
    image_url: str,
    build_tags: Optional[List[str]] = None,
    overwrite_tag: Optional[str] = None,
) -> List[str]:
    """
    Copy the built index from Konflux to the request tag and any extra build tags.

    Defer the overwrite destination even if it was included in ``build_tags``.
    The request tag must remain available to stage the image for final publication.

    :param int request_id: The IIB request ID
    :param str image_url: URL of the built image from Konflux
    :param Optional[List[str]] build_tags: Additional tags to apply
    :param Optional[str] overwrite_tag: Index pull specification reserved for final publication
    :return: Pull specifications copied to, with the request tag first
    :rtype: List[str]
    :raises IIBError: If the overwrite destination matches the request tag or a copy fails
    """
    set_request_state(request_id, 'in_progress', 'Copying built index to IIB registry')

    output_pull_specs = get_list_of_output_pullspec(request_id, build_tags)

    if overwrite_tag:
        conf = get_worker_config()
        external = conf.get('iib_index_image_output_registry')
        # build_tags use the internal registry, while from_index may use its public
        # alias. For example, public/catalog:v4 becomes internal/catalog:v4
        # before comparing it with the destinations generated from build_tags.
        if external and overwrite_tag.startswith(f'{external}/'):
            overwrite_tag = overwrite_tag.replace(external, conf['iib_registry'], 1)
        if output_pull_specs[0] == overwrite_tag:
            raise IIBError('The request output and overwrite destination must have distinct tags')
        # A caller may also include the overwrite tag in build_tags. Copying it
        # here would expose the new digest before its index.db and MR are ready.
        output_pull_specs = [spec for spec in output_pull_specs if spec != overwrite_tag]

    # Copy the built index from Konflux to all output pull specs
    for spec in output_pull_specs:
        _skopeo_copy(
            source=f'docker://{image_url}',
            destination=f'docker://{spec}',
            copy_all=True,
            exc_msg=f'Failed to copy built index from Konflux to {spec}',
        )
        log.info("Successfully copied image to %s", spec)

    return output_pull_specs


def _get_publication_digest(
    destination: str, authfile: Optional[str], deadline: Optional[float]
) -> str:
    """Read the destination digest with the overwrite credentials and remaining copy budget."""

    def remaining() -> Optional[float]:
        if deadline is None:
            return None
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise IIBError(f'Copy timeout exceeded while checking {destination}')
        return seconds

    inspect_args = ['--authfile', authfile] if authfile else []
    # Inspect the top-level manifest without selecting a worker architecture.
    # Let Skopeo compute its digest, including schema 1 signature handling.
    with tempfile.NamedTemporaryFile() as manifest:
        try:
            run_cmd(
                [
                    'skopeo',
                    '--command-timeout',
                    get_worker_config().iib_skopeo_timeout,
                    'inspect',
                    '--raw',
                    *inspect_args,
                    f'docker://{destination}',
                ],
                params={'stdout': manifest, 'timeout': remaining()},
                exc_msg=f'Failed to check {destination} before retrying publication',
            )
            return run_cmd(
                ['skopeo', 'manifest-digest', manifest.name],
                params={'timeout': remaining()},
                exc_msg=f'Failed to compute the digest for {destination}',
            ).strip()
        except subprocess.TimeoutExpired:
            raise IIBError(f'Copy timeout exceeded while checking {destination}') from None


def _copy_overwrite_image(
    candidate: str, destination: str, token: Optional[str], original_image: str
) -> None:
    """
    Publish the pinned index image and preserve its manifest digests.

    The manifest list digest must match the key used to upload index.db.
    Use the overwrite token only for the destination so the staged image can
    still be read with the worker's registry credentials.

    :param str original_image: Digest-pinned destination recorded before the build
    :param str candidate: Digest-pinned pull specification of the staged index image
    :param str destination: Pull specification of the index tag to overwrite
    :param Optional[str] token: Destination registry credentials in ``user:password`` format
    :raises IIBError: If skopeo fails to copy the image
    """
    # --all copies every architecture; --preserve-digests keeps the manifest
    # list digest equal to the digest used for the idb-D artifact tag.
    args = ['--all', '--preserve-digests']
    with tempfile.NamedTemporaryFile(mode='w') if token else nullcontext() as authfile:
        if authfile is not None and token:
            registry = ImageName.parse(destination).registry
            auth = base64.b64encode(token.encode()).decode()
            json.dump({'auths': {registry: {'auth': auth}}}, authfile)
            authfile.flush()
            args.extend(['--dest-authfile', authfile.name])

        def retry_needed(deadline: Optional[float]) -> bool:
            digest = _get_publication_digest(
                destination, authfile.name if authfile else None, deadline
            )
            if digest == candidate.split('@', 1)[1]:
                return False
            if digest != original_image.split('@', 1)[1]:
                raise IIBError(f'Tag {destination} moved to {digest} during publication')
            return True

        run_skopeo_copy(
            [*args, f'docker://{candidate}', f'docker://{destination}'],
            exc_msg=f'Failed to publish {candidate} to {destination}',
            retry_needed=retry_needed,
        )


def finalize_index_image(
    *,
    request_id: int,
    output_pull_spec: str,
    from_index: str,
    original_image: str,
    overwrite: bool,
    token: Optional[str],
    mr_details: Dict[str, str],
    index_git_repo: str,
    branch: str,
    index_db_path: str,
    operators: List[str],
    request_type: str,
    arches: Set[str],
    pipeline_image: Optional[str] = None,
    local_git_repo_path: Optional[str] = None,
    built_commit: Optional[str] = None,
) -> None:
    """
    Finalize a containerized index build after image replication.

    Share the publication sequence across handlers so the public index tag moves
    only after the matching index.db and Git revision are bound to the candidate
    digest and the catalog MR is merged. This lets the next build resolve the
    new digest and fetch its database immediately. Throw-away builds record
    their revision in the per-request database artifact, then close their MR.

    :param int request_id: The IIB request ID
    :param str output_pull_spec: Pull specification of the image staged under the request tag
    :param str from_index: Pull specification of the input index or the tag to overwrite
    :param str original_image: Digest-pinned input index recorded before the build
    :param bool overwrite: Whether the request and its build source allow publishing an overwrite
    :param Optional[str] token: Overwrite registry credentials in ``user:password`` format
    :param Dict[str, str] mr_details: Details of the catalog merge request
    :param str index_git_repo: URL of the catalog Git repository
    :param str branch: Target branch of the merge request
    :param str index_db_path: Path to the updated index.db
    :param List[str] operators: Operators to include in the artifact annotations
    :param str request_type: IIB request type used for annotations and response fields
    :param Set[str] arches: Architectures built for the request
    :param Optional[str] pipeline_image: Konflux image used for the artifact of a throw-away merge
    :param Optional[str] local_git_repo_path: Checkout containing the built commit
    :param Optional[str] built_commit: Git revision that Konflux built, retained
        before the MR source branch can be removed
    :raises IIBError: If image verification, artifact upload, or publication fails
    """
    # Overwrite: stage under the request tag -> resolve digest D -> publish idb-D
    # -> merge catalog MR -> move the public tag to D -> record request metadata.
    # In the absence of another publisher, the public tag still points to the
    # original image until the last copy.
    candidate: Optional[str]
    built_configs_tree: Optional[str] = None
    try:
        if overwrite:
            # Resolve the staged copy rather than the mutable Konflux tag. This
            # exact digest keys index.db and is later copied to the public tag.
            candidate = get_resolved_image(output_pull_spec)
            # Fail before publishing if another request already moved the input tag.
            _verify_index_image(original_image, from_index, token)
            if not local_git_repo_path or not built_commit:
                raise IIBError('Cannot publish overwrite without its built Git revision')
            built_configs_tree = catalog_tree(local_git_repo_path, built_commit)
            if catalog_producer(local_git_repo_path, built_commit) != str(request_id):
                raise IIBError('Built catalog producer differs from this request')
            # GitLab may squash and delete the MR source branch. Retain the
            # exact Konflux commit before uploading its database binding.
            retain_catalog_revision(
                local_git_repo_path, candidate, built_commit, built_configs_tree, str(request_id)
            )
        else:
            # Throw-away requests retain the usual request-image metadata. Merge
            # requests historically key their trace artifact from the Konflux image.
            request_image_resolved = _update_index_image_pull_spec(
                output_pull_spec=output_pull_spec,
                request_id=request_id,
                arches=arches,
                from_index=from_index,
                overwrite_from_index_token=token,
                add_or_rm=request_type != 'merge',
            )
            candidate = pipeline_image or request_image_resolved
            if not candidate:
                raise IIBError(f'request {request_id} has no resolved index image.')
            if local_git_repo_path and built_commit:
                # Pin the Konflux image before deriving its request artifact key.
                if not re.search(r'@sha256:[0-9a-f]{64}$', candidate):
                    candidate = get_resolved_image(candidate)
                built_configs_tree = catalog_tree(local_git_repo_path, built_commit)
                if catalog_producer(local_git_repo_path, built_commit) != str(request_id):
                    raise IIBError('Built catalog producer differs from this request')

        push_index_db_artifact(
            request_id=request_id,
            from_index=from_index,
            index_db_path=index_db_path,
            operators=operators,
            output_image=candidate,
            overwrite_from_index=overwrite,
            request_type=request_type,
            git_commit=built_commit if built_configs_tree else None,
            configs_tree=built_configs_tree,
        )
        if overwrite:
            # Resolve the newly uploaded digest tag again before merging Git.
            # This catches an unreadable or conflicting artifact while the
            # public image tag still points to the original digest.
            with tempfile.TemporaryDirectory(prefix='iib-verify-artifact-') as verify_dir:
                bound_artifact = read_published_index_db_artifact(candidate, verify_dir)
                verify_existing_index_db_artifact(
                    bound_artifact,
                    request_id=request_id,
                    git_commit=built_commit or '',
                    configs_tree=built_configs_tree or '',
                    index_db_path=index_db_path,
                )
    except Exception:
        # Nothing has merged or overwritten yet, so closing the MR is sufficient.
        # An already uploaded idb-D artifact is immutable and needs no deletion.
        cleanup_merge_request_if_exists(mr_details, index_git_repo)
        raise

    if not overwrite:
        cleanup_merge_request_if_exists(
            mr_details, index_git_repo, raise_on_error=request_type != 'merge'
        )
        return

    # Compare digests using the destination repository. A staged image such as
    # staging/catalog@sha256:D becomes public/catalog@sha256:D after publication.
    expected_public_image = original_image.split('@', 1)[0] + '@' + candidate.split('@', 1)[1]
    merge_sha = merge_mr_after_build(mr_details, index_git_repo)
    try:
        if not local_git_repo_path or not built_configs_tree:
            raise IIBError('Missing Git catalog to verify after merge')
        # A squash merge has a new commit ID. Compare the resulting target
        # tree and producer with what Konflux built, not commit IDs.
        run_cmd(
            ['git', '-C', local_git_repo_path, 'fetch', '--depth', '1', 'origin', branch],
            exc_msg='Failed to fetch merged catalog',
        )
        merged_configs_tree = catalog_tree(local_git_repo_path, 'FETCH_HEAD')
        merged_producer = catalog_producer(local_git_repo_path, 'FETCH_HEAD')
        if merged_configs_tree != built_configs_tree or merged_producer != str(request_id):
            raise IIBError('Merged catalog differs from the built revision')
        # Catch a concurrent tag change during artifact upload or MR merge. The
        # first check above cannot protect this later interval by itself.
        _verify_index_image(original_image, from_index, token)
    except Exception:
        # The tag is still untouched by this request, so its Git change can be reverted.
        revert_merged_commit(index_git_repo, branch, merge_sha)
        raise
    try:
        _copy_overwrite_image(candidate, from_index, token, original_image)
    except Exception:
        # A copy can report failure after the registry accepts the manifest.
        # If the tag now resolves to D, finish recording success; if it still
        # resolves to the original digest, revert the MR commit. An unrelated
        # digest may be another publisher's work and must not trigger a revert.
        # This check assumes any earlier tag write has already settled before
        # this sequential worker starts the next request.
        with set_registry_token(token, from_index, append=True):
            current_public_image = get_resolved_image(from_index)
        if current_public_image != expected_public_image:
            if current_public_image == original_image:
                revert_merged_commit(index_git_repo, branch, merge_sha)
            else:
                # Ownership of a third digest is unknown; leave Git for a later
                # recovery instead of reverting another publisher's catalog.
                log.error(
                    'Tag %s moved to %s after merge %s',
                    from_index,
                    current_public_image,
                    merge_sha,
                )
            raise

    # Record the overwrite only after the public tag points to the staged digest.
    # The request tag remains as an internal copy for debugging and traceability.
    payload: UpdateRequestPayload = {'arches': list(arches), 'index_image': from_index}
    if request_type != 'merge':
        payload['index_image_resolved'] = expected_public_image
        payload['internal_index_image_copy'] = output_pull_spec
        payload['internal_index_image_copy_resolved'] = candidate
    update_request(request_id, payload, exc_msg='Failed setting the index image on the request')


def cleanup_merge_request_if_exists(
    mr_details: Optional[Dict[str, str]],
    index_git_repo: Optional[str],
    raise_on_error: bool = False,
) -> None:
    """
    Close merge request if it was created.

    This function attempts to close a merge request. By default it logs a warning
    if closure fails; callers may require the error to propagate for a success-path cleanup.

    :param Optional[Dict[str, str]] mr_details: Details of the merge request
    :param Optional[str] index_git_repo: URL of the Git repository
    :param bool raise_on_error: Re-raise closure errors when cleanup is a required success step.
    :raises IIBError: If closure fails and ``raise_on_error`` is true.
    """
    if mr_details and index_git_repo:
        try:
            close_mr(mr_details, index_git_repo)
            log.info(
                "Closed merge request: %s",
                sanitize_log_text(str(mr_details.get('mr_url') or '')),
            )
        except IIBError as e:
            log.warning("Failed to close merge request: %s", sanitize_log_text(str(e)))
            if raise_on_error:
                raise


def merge_mr_after_build(
    mr_details: Dict[str, str],
    index_git_repo: str,
) -> str:
    """
    Merge the catalog MR after a successful Konflux build.

    Return the commit to revert if overwrite publication later fails and the
    original image is still published. Attempt to close the MR if merging fails.

    :param Dict[str, str] mr_details: Details of the merge request
    :param str index_git_repo: URL of the Git repository
    :return: The SHA of the commit GitLab added to the target branch
    :rtype: str
    :raises IIBError: If the merge fails
    """
    try:
        merge_commit_sha = merge_mr(mr_details, index_git_repo)
        log.info("Successfully merged MR %s, commit: %s", mr_details.get('mr_id'), merge_commit_sha)
        return merge_commit_sha
    except IIBError as e:
        log.error(
            "Failed to merge MR %s after build: %s",
            mr_details.get('mr_id'),
            sanitize_log_text(str(e)),
        )
        try:
            close_mr(mr_details, index_git_repo)
            log.info("Closed MR %s after merge failure", mr_details.get('mr_id'))
        except Exception as close_error:
            log.warning(
                "Failed to close MR after merge failure: %s", sanitize_log_text(str(close_error))
            )
        raise IIBError(f"Failed to merge MR after successful build: {sanitize_log_text(str(e))}")
