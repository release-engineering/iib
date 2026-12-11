# SPDX-License-Identifier: GPL-3.0-or-later
import inspect
import json
import os
import subprocess
from types import SimpleNamespace
from contextlib import nullcontext
from pathlib import Path
from unittest import mock
from unittest.mock import patch

import pytest

from iib.exceptions import ArtifactNotFoundError, IIBError, FileNotFoundInImageError
from iib.workers.tasks import containerized_utils as cu
from iib.workers.tasks import build, utils
from iib.workers.tasks.containerized_utils import (
    ChainedBuildSource,
    get_iib_output_request_id,
    resolve_chained_build_source,
    extract_catalog_from_image,
    extract_catalog_and_db_from_image,
    extract_files_from_image_non_privileged,
    fetch_and_verify_request_index_db_artifact,
    pull_index_db_artifact,
    push_index_db_artifact,
    write_build_metadata,
    cleanup_on_failure,
    validate_bundles_in_parallel,
    wait_for_bundle_validation_threads,
    git_commit_and_create_mr,
    merge_mr_after_build,
)


@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@pytest.mark.parametrize(
    ('image', 'expected'),
    (
        ('registry.internal/iib-build:42', 42),
        ('registry.external/iib-build:42', 42),
        ('registry.internal/iib-build:latest', None),
        ('registry.other/iib-build:42', None),
        ('registry.internal/not-iib-build:42', None),
    ),
)
def test_get_iib_output_request_id(mock_config, image, expected):
    mock_config.return_value = {
        'iib_registry': 'registry.internal',
        'iib_index_image_output_registry': 'registry.external',
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
    }
    assert get_iib_output_request_id(image) == expected


@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
def test_get_iib_output_request_id_honors_custom_template(mock_config):
    mock_config.return_value = {
        'iib_registry': 'registry.internal/team',
        'iib_index_image_output_registry': None,
        'iib_image_push_template': '{registry}/request-{request_id}/index:latest',
    }
    assert get_iib_output_request_id('registry.internal/team/request-73/index:latest') == 73


def test_prepare_git_repository_rejects_iib_output_before_git_lookup(tmp_path):
    """Unsupported request types reject tagged IIB outputs before Git side effects."""
    config = {
        'iib_registry': 'registry.internal',
        'iib_index_image_output_registry': None,
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
    }
    with mock.patch(
        'iib.workers.tasks.containerized_utils.get_worker_config', return_value=config
    ), mock.patch(
        'iib.workers.tasks.containerized_utils.resolve_git_url', return_value=None
    ) as mock_resolve_git_url:
        with pytest.raises(
            IIBError,
            match='Chaining is only supported for add, rm, and fbc-operations requests',
        ):
            cu.prepare_git_repository_for_build(
                request_id=100,
                from_index='registry.internal/iib-build:42',
                temp_dir=str(tmp_path),
                branch='v4.19',
                index_to_gitlab_push_map={},
            )

    mock_resolve_git_url.assert_not_called()


def _chain_request(request_id, from_index, **changes):
    output = f'registry.internal/iib-build:{request_id}'
    request = {
        'id': request_id,
        'state': 'complete',
        'request_type': 'add',
        'from_index': from_index,
        'index_image': output,
        'index_image_resolved': f'{output}@sha256:{request_id:064x}',
    }
    request.update(changes)
    return request


@mock.patch('iib.workers.tasks.containerized_utils.get_request')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
def test_resolve_chained_build_source_multi_hop(mock_config, mock_get_request):
    mock_config.return_value = {
        'iib_registry': 'registry.internal',
        'iib_index_image_output_registry': None,
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
    }
    requests = {
        55: _chain_request(55, 'registry.internal/iib-build:42', request_type='rm'),
        42: _chain_request(42, 'quay.io/ns/index:v4.17', request_type='fbc-operations'),
    }
    mock_get_request.side_effect = requests.__getitem__

    result = resolve_chained_build_source('registry.internal/iib-build:55', False, None)

    assert isinstance(result, ChainedBuildSource)
    assert result.parent_request_id == 55
    assert result.parent_index_image == 'registry.internal/iib-build:55'
    assert result.parent_index_image_resolved == (
        'registry.internal/iib-build:55@sha256:' f'{55:064x}'
    )
    assert result.original_from_index == 'quay.io/ns/index:v4.17'
    assert result.ancestry == (55, 42)


@mock.patch('iib.workers.tasks.containerized_utils.get_request')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
def test_resolve_chained_build_source_returns_none_for_standard(mock_config, mock_get_request):
    mock_config.return_value = {
        'iib_registry': 'registry.internal',
        'iib_index_image_output_registry': None,
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
    }
    assert resolve_chained_build_source('quay.io/ns/index:v4.17', False, None) is None
    mock_get_request.assert_not_called()


@mock.patch('iib.workers.tasks.containerized_utils.get_request')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@pytest.mark.parametrize(
    ('overwrite', 'token'),
    ((True, None), (False, 'user:token'), (True, 'user:token')),
)
def test_resolve_chained_build_source_rejects_overwrite(
    mock_config, mock_get_request, overwrite, token
):
    mock_config.return_value = {
        'iib_registry': 'registry.internal',
        'iib_index_image_output_registry': None,
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
    }
    with pytest.raises(IIBError, match='cannot be overwritten'):
        resolve_chained_build_source('registry.internal/iib-build:42', overwrite, token)
    mock_get_request.assert_not_called()


@mock.patch('iib.workers.tasks.containerized_utils.get_request')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@pytest.mark.parametrize(
    ('change', 'message'),
    (
        ({'state': 'in_progress'}, 'is not complete'),
        ({'request_type': 'merge-index-image'}, 'unsupported request type'),
        ({'index_image': 'registry.internal/iib-build:999'}, 'does not match'),
        ({'index_image_resolved': None}, 'has no resolved index image'),
        ({'from_index': None}, 'has no from_index'),
    ),
)
def test_resolve_chained_build_source_rejects_invalid_parent(
    mock_config, mock_get_request, change, message
):
    mock_config.return_value = {
        'iib_registry': 'registry.internal',
        'iib_index_image_output_registry': None,
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
    }
    parent = _chain_request(42, 'quay.io/ns/index:v4.17')
    parent.update(change)
    mock_get_request.return_value = parent
    with pytest.raises(IIBError, match=message):
        resolve_chained_build_source('registry.internal/iib-build:42', False, None)


@mock.patch('iib.workers.tasks.containerized_utils.get_request')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
def test_resolve_chained_build_source_rejects_cycle(mock_config, mock_get_request):
    mock_config.return_value = {
        'iib_registry': 'registry.internal',
        'iib_index_image_output_registry': None,
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
    }
    requests = {
        42: _chain_request(42, 'registry.internal/iib-build:55'),
        55: _chain_request(55, 'registry.internal/iib-build:42'),
    }
    mock_get_request.side_effect = requests.__getitem__
    with pytest.raises(IIBError, match='cycle'):
        resolve_chained_build_source('registry.internal/iib-build:42', False, None)


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.refresh_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.verify_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_imagestream_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
def test_pull_index_db_artifact_imagestream_enabled_cache_synced(
    mock_get_oras_artifact,
    mock_get_imagestream_artifact_pullspec,
    mock_get_indexdb_artifact_pullspec,
    mock_verify_cache,
    mock_refresh_cache,
    mock_log,
    mock_get_worker_config,
):
    """When ImageStream cache enabled and synced, pull from ImageStream."""
    mock_get_worker_config.return_value = {'iib_use_imagestream_cache': True}
    mock_verify_cache.return_value = True

    from_index = 'quay.io/ns/index-image@sha256:abc'
    temp_dir = '/tmp/some-dir'
    imagestream_ref = 'imagestream-ref'
    artifact_dir = '/tmp/artifact-dir'

    mock_get_imagestream_artifact_pullspec.return_value = imagestream_ref
    mock_get_oras_artifact.return_value = artifact_dir

    result = pull_index_db_artifact(from_index, temp_dir)

    assert result == artifact_dir
    mock_verify_cache.assert_called_once_with(from_index)
    mock_refresh_cache.assert_not_called()
    mock_get_imagestream_artifact_pullspec.assert_called_once_with(from_index)
    mock_get_indexdb_artifact_pullspec.assert_not_called()
    mock_get_oras_artifact.assert_called_once_with(imagestream_ref, temp_dir)
    mock_log.info.assert_any_call('ImageStream cache is enabled. Checking cache sync status.')
    mock_log.info.assert_any_call('Index.db cache is synced. Pulling from ImageStream.')


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.refresh_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.verify_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_imagestream_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
def test_pull_index_db_artifact_imagestream_enabled_cache_not_synced(
    mock_get_oras_artifact,
    mock_get_imagestream_artifact_pullspec,
    mock_get_indexdb_artifact_pullspec,
    mock_verify_cache,
    mock_refresh_cache,
    mock_log,
    mock_get_worker_config,
):
    """When ImageStream cache enabled but not synced, refresh and pull from registry."""
    mock_get_worker_config.return_value = {'iib_use_imagestream_cache': True}
    mock_verify_cache.return_value = False

    from_index = 'quay.io/ns/index-image@sha256:def'
    temp_dir = '/tmp/some-dir'
    artifact_ref = 'quay.io/ns/index-image-indexdb:v4.19'
    artifact_dir = '/tmp/artifact-dir'

    mock_get_indexdb_artifact_pullspec.return_value = artifact_ref
    mock_get_oras_artifact.return_value = artifact_dir

    result = pull_index_db_artifact(from_index, temp_dir)

    assert result == artifact_dir
    mock_verify_cache.assert_called_once_with(from_index)
    mock_refresh_cache.assert_called_once_with(from_index)
    mock_get_imagestream_artifact_pullspec.assert_not_called()
    mock_get_indexdb_artifact_pullspec.assert_called_once_with(from_index)
    mock_get_oras_artifact.assert_called_once_with(artifact_ref, temp_dir)
    mock_log.info.assert_any_call('ImageStream cache is enabled. Checking cache sync status.')
    mock_log.info.assert_any_call('Index.db cache is not synced. Refreshing cache.')


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.refresh_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.verify_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_imagestream_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
def test_pull_index_db_artifact_imagestream_disabled(
    mock_get_oras_artifact,
    mock_get_imagestream_artifact_pullspec,
    mock_get_indexdb_artifact_pullspec,
    mock_verify_cache,
    mock_refresh_cache,
    mock_log,
    mock_get_worker_config,
):
    """When ImageStream cache disabled, pull directly from registry."""
    mock_get_worker_config.return_value = {'iib_use_imagestream_cache': False}

    from_index = 'quay.io/ns/index-image@sha256:ghi'
    temp_dir = '/tmp/some-dir'
    artifact_ref = 'quay.io/ns/index-image-indexdb:v4.20'
    artifact_dir = '/tmp/artifact-dir'

    mock_get_indexdb_artifact_pullspec.return_value = artifact_ref
    mock_get_oras_artifact.return_value = artifact_dir

    result = pull_index_db_artifact(from_index, temp_dir)

    assert result == artifact_dir
    mock_verify_cache.assert_not_called()
    mock_refresh_cache.assert_not_called()
    mock_get_imagestream_artifact_pullspec.assert_not_called()
    mock_get_indexdb_artifact_pullspec.assert_called_once_with(from_index)
    mock_get_oras_artifact.assert_called_once_with(artifact_ref, temp_dir)
    mock_log.info.assert_any_call(
        'ImageStream cache is disabled. Pulling index.db artifact directly from registry.'
    )


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
def test_pull_index_db_artifact_default_config_behaves_as_disabled(
    mock_get_oras_artifact,
    mock_get_indexdb_artifact_pullspec,
    mock_get_worker_config,
):
    """If configuration lacks the key, default is to treat ImageStream as disabled."""
    mock_get_worker_config.return_value = {}
    from_index = 'quay.io/ns/index@sha256:jkl'
    temp_dir = '/tmp/some-dir'
    artifact_ref = 'artifact-ref'
    artifact_dir = '/tmp/artifact-dir'

    mock_get_indexdb_artifact_pullspec.return_value = artifact_ref
    mock_get_oras_artifact.return_value = artifact_dir

    result = pull_index_db_artifact(from_index, temp_dir)

    assert result == artifact_dir
    mock_get_indexdb_artifact_pullspec.assert_called_once_with(from_index)
    mock_get_oras_artifact.assert_called_once_with(artifact_ref, temp_dir)


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.refresh_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.verify_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_imagestream_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
def test_pull_index_db_artifact_verify_cache_fails_falls_back_to_quay(
    mock_get_oras_artifact,
    mock_get_imagestream_artifact_pullspec,
    mock_get_indexdb_artifact_pullspec,
    mock_verify_cache,
    mock_refresh_cache,
    mock_log,
    mock_get_worker_config,
):
    """When ImageStream verify raises IIBError, fall back to Quay."""
    mock_get_worker_config.return_value = {'iib_use_imagestream_cache': True}
    error = IIBError('registry error at https://user:secret@registry.example/path')
    mock_verify_cache.side_effect = error

    from_index = 'quay.io/ns/index-image@sha256:abc'
    temp_dir = '/tmp/some-dir'
    artifact_ref = 'quay.io/ns/index-image-indexdb:v4.19'
    artifact_dir = '/tmp/artifact-dir'

    mock_get_indexdb_artifact_pullspec.return_value = artifact_ref
    mock_get_oras_artifact.return_value = artifact_dir

    result = pull_index_db_artifact(from_index, temp_dir)

    assert result == artifact_dir
    mock_verify_cache.assert_called_once_with(from_index)
    mock_get_indexdb_artifact_pullspec.assert_called_once_with(from_index)
    mock_get_oras_artifact.assert_called_once_with(artifact_ref, temp_dir)
    mock_log.warning.assert_called_once_with(
        'ImageStream cache access failed, falling back to Quay: %s',
        'registry error at https://*****:*******@registry.example/path',
    )


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.refresh_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.verify_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_imagestream_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
def test_pull_index_db_artifact_imagestream_pull_fails_falls_back_to_quay(
    mock_get_oras_artifact,
    mock_get_imagestream_artifact_pullspec,
    mock_get_indexdb_artifact_pullspec,
    mock_verify_cache,
    mock_refresh_cache,
    mock_log,
    mock_get_worker_config,
):
    """When ImageStream pull raises IIBError, fall back to Quay."""
    mock_get_worker_config.return_value = {'iib_use_imagestream_cache': True}
    mock_verify_cache.return_value = True
    mock_get_imagestream_artifact_pullspec.return_value = 'imagestream-ref'
    error = IIBError('Failed to pull from https://user:secret@registry.example/path')
    artifact_ref = 'quay.io/ns/index-image-indexdb:v4.19'
    artifact_dir = '/tmp/artifact-dir'
    mock_get_oras_artifact.side_effect = [error, artifact_dir]
    mock_get_indexdb_artifact_pullspec.return_value = artifact_ref

    from_index = 'quay.io/ns/index-image@sha256:abc'
    temp_dir = '/tmp/some-dir'

    result = pull_index_db_artifact(from_index, temp_dir)

    assert result == artifact_dir
    mock_get_oras_artifact.assert_any_call('imagestream-ref', temp_dir)
    mock_get_oras_artifact.assert_any_call(artifact_ref, temp_dir)
    mock_log.warning.assert_called_once_with(
        'ImageStream cache access failed, falling back to Quay: %s',
        'Failed to pull from https://*****:*******@registry.example/path',
    )


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.refresh_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.verify_indexdb_cache_for_image')
@patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_imagestream_artifact_pullspec')
@patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
def test_pull_index_db_artifact_refresh_cache_fails_falls_back_to_quay(
    mock_get_oras_artifact,
    mock_get_imagestream_artifact_pullspec,
    mock_get_indexdb_artifact_pullspec,
    mock_verify_cache,
    mock_refresh_cache,
    mock_log,
    mock_get_worker_config,
):
    """When cache refresh raises IIBError, fall back to Quay."""
    mock_get_worker_config.return_value = {'iib_use_imagestream_cache': True}
    mock_verify_cache.return_value = False
    error = IIBError('oc import-image failed at https://user:secret@registry.example/path')
    mock_refresh_cache.side_effect = error

    from_index = 'quay.io/ns/index-image@sha256:abc'
    temp_dir = '/tmp/some-dir'
    artifact_ref = 'quay.io/ns/index-image-indexdb:v4.19'
    artifact_dir = '/tmp/artifact-dir'

    mock_get_indexdb_artifact_pullspec.return_value = artifact_ref
    mock_get_oras_artifact.return_value = artifact_dir

    result = pull_index_db_artifact(from_index, temp_dir)

    assert result == artifact_dir
    mock_refresh_cache.assert_called_once_with(from_index)
    mock_get_indexdb_artifact_pullspec.assert_called_once_with(from_index)
    mock_get_oras_artifact.assert_called_once_with(artifact_ref, temp_dir)
    mock_log.warning.assert_called_once_with(
        'ImageStream cache access failed, falling back to Quay: %s',
        'oc import-image failed at https://*****:*******@registry.example/path',
    )


@mock.patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
def test_pull_raises_when_artifact_missing(m_gwc, m_ref, m_pull):
    """When the digest-keyed artifact is missing in Quay, the request must fail.

    The normal path never falls back to extracting index.db from the image; an
    un-onboarded image has no artifact and the request is failed so it can be
    onboarded first.
    """
    m_gwc.return_value = {'iib_use_imagestream_cache': False}
    m_ref.return_value = 'quay.io/iib/index-db:idb-x'
    m_pull.side_effect = ArtifactNotFoundError('not found')  # Quay miss
    with pytest.raises(IIBError, match='No index.db found for the image'):
        pull_index_db_artifact('quay.io/ns/foo:v4.17', '/tmp/req')


@mock.patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
def test_pull_reports_registry_failure_as_distinct_from_missing(m_gwc, m_ref, m_pull):
    """A registry that cannot answer must not be reported as an un-onboarded image.

    Telling the user to onboard an image that is already onboarded sends them
    down the wrong path, so a transient pull failure keeps its own message.
    """
    m_gwc.return_value = {'iib_use_imagestream_cache': False}
    m_ref.return_value = 'quay.io/iib/index-db:idb-x'
    m_pull.side_effect = IIBError('Failed to pull OCI artifact: 503 Service Unavailable')

    with pytest.raises(IIBError, match='Failed to pull the index.db artifact') as exc_info:
        pull_index_db_artifact('quay.io/ns/foo:v4.17', '/tmp/req')

    assert 'Onboard the image' not in str(exc_info.value)
    assert '503 Service Unavailable' in str(exc_info.value)


@mock.patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_request_indexdb_artifact_pullspec')
@pytest.mark.parametrize('filename', ('index.db', 'extracted_index.db'))
def test_fetch_request_index_db_artifact(mock_ref, mock_pull, filename, tmp_path):
    artifact_dir = tmp_path / 'artifact'
    artifact_dir.mkdir()
    index_db = artifact_dir / filename
    index_db.write_bytes(b'sqlite')
    mock_ref.return_value = 'quay.io/iib/index-db:idb-abc-42'
    mock_pull.return_value = str(artifact_dir)

    result = fetch_and_verify_request_index_db_artifact(
        'registry.internal/iib-build:42@sha256:abc', 42, str(tmp_path)
    )

    assert result == str(index_db)
    mock_ref.assert_called_once_with('registry.internal/iib-build:42@sha256:abc', 42)


@mock.patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_request_indexdb_artifact_pullspec')
def test_fetch_request_index_db_artifact_rejects_unknown_filename(mock_ref, mock_pull, tmp_path):
    (tmp_path / 'other.db').write_bytes(b'sqlite')
    mock_ref.return_value = 'quay.io/iib/index-db:idb-abc-42'
    mock_pull.return_value = str(tmp_path)

    with pytest.raises(IIBError, match='Index.db file not found'):
        fetch_and_verify_request_index_db_artifact(
            'registry.internal/iib-build:42@sha256:abc', 42, str(tmp_path)
        )


@mock.patch('iib.workers.tasks.oras_utils.get_worker_config')
@mock.patch('iib.workers.tasks.oras_utils.get_image_digest', return_value='sha256:abc')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@pytest.mark.parametrize('filename', ('index.db', 'extracted_index.db'))
@pytest.mark.parametrize('overwrite', (False, True))
def test_push_request_artifact_normalizes_payload(
    mock_state, mock_digest, mock_config, filename, overwrite, tmp_path, monkeypatch
):
    mock_config.return_value = {
        'iib_index_db_artifact_registry': 'quay.io/iib',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }
    source_db = tmp_path / filename
    source_db.write_bytes(b'parent database contents')
    artifacts = {}

    def publish_artifact(artifact_ref, local_path, cwd, annotations):
        artifacts[artifact_ref] = {local_path: (Path(cwd) / local_path).read_bytes()}

    def pull_artifact(artifact_ref, base_dir):
        artifact_dir = Path(base_dir) / 'pulled'
        artifact_dir.mkdir()
        for name, contents in artifacts[artifact_ref].items():
            (artifact_dir / name).write_bytes(contents)
        return str(artifact_dir)

    monkeypatch.setattr(cu, 'push_oras_artifact', publish_artifact)
    monkeypatch.setattr(cu, 'get_oras_artifact', pull_artifact)
    monkeypatch.setattr(cu, 'find_existing_index_db_artifact', lambda *args: None)
    push_index_db_artifact(
        request_id=42,
        from_index='quay.io/ns/index:test',
        index_db_path=str(source_db),
        operators=['op1'],
        output_image='registry.internal/iib-build:42@sha256:abc',
        overwrite_from_index=overwrite,
        request_type='add',
        git_commit='a' * 40 if overwrite else None,
        configs_tree='b' * 40 if overwrite else None,
    )

    expected_refs = {'quay.io/iib/index-db:idb-abc-42'}
    if overwrite:
        expected_refs.add('quay.io/iib/index-db:idb-abc')
    assert set(artifacts) == expected_refs
    for payload in artifacts.values():
        assert payload == {'index.db': b'parent database contents'}
    assert source_db.read_bytes() == b'parent database contents'

    fetched = fetch_and_verify_request_index_db_artifact(
        'registry.internal/iib-build:42@sha256:abc', 42, str(tmp_path)
    )
    assert Path(fetched).name == 'index.db'
    assert Path(fetched).read_bytes() == b'parent database contents'


@mock.patch('iib.workers.tasks.containerized_utils.get_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_request_indexdb_artifact_pullspec')
@pytest.mark.parametrize(
    ('error', 'message'),
    (
        (ArtifactNotFoundError('missing'), 'not found'),
        (IIBError('registry timeout'), 'Failed to pull'),
    ),
)
def test_fetch_request_index_db_artifact_preserves_failure_kind(
    mock_ref, mock_pull, error, message, tmp_path
):
    mock_ref.return_value = 'quay.io/iib/index-db:idb-abc-42'
    mock_pull.side_effect = error
    with pytest.raises(IIBError, match=message):
        fetch_and_verify_request_index_db_artifact(
            'registry.internal/iib-build:42@sha256:abc', 42, str(tmp_path)
        )


@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_request_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('pathlib.Path.exists', return_value=True)
def test_push_keys_current_artifact_on_output_digest(
    m_exists, m_state, m_request_ref, m_current_ref, m_push, tmp_path
):
    db = tmp_path / 'index.db'
    db.write_text('x')
    output_image = 'quay.io/ns/foo@sha256:' + 'f' * 64
    m_request_ref.return_value = 'quay.io/iib/index-db:idb-' + 'f' * 64 + '-42'
    m_current_ref.return_value = 'quay.io/iib/index-db:idb-' + 'f' * 64
    with mock.patch.object(cu, 'find_existing_index_db_artifact', return_value=None):
        result = push_index_db_artifact(
            request_id=42,
            from_index='quay.io/ns/foo:v4.17',
            index_db_path=str(db),
            operators=['op1'],
            output_image=output_image,
            overwrite_from_index=True,
            request_type='add',
            git_commit='a' * 40,
            configs_tree='b' * 40,
        )
    assert result is None
    m_request_ref.assert_called_once_with(output_image, 42)
    m_current_ref.assert_called_once_with(output_image)
    pushed_refs = {c.kwargs['artifact_ref'] for c in m_push.call_args_list}
    assert 'quay.io/iib/index-db:idb-' + 'f' * 64 in pushed_refs  # warm-push (overwrite)
    assert 'quay.io/iib/index-db:idb-' + 'f' * 64 + '-42' in pushed_refs  # per-request tag


@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_request_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('pathlib.Path.exists', return_value=True)
def test_push_throwaway_skips_current_artifact(
    m_exists, m_state, m_request_ref, m_current_ref, m_push, tmp_path
):
    db = tmp_path / 'index.db'
    db.write_text('x')
    output_image = 'quay.io/ns/foo@sha256:' + 'a' * 64
    m_request_ref.return_value = 'quay.io/iib/index-db:idb-' + 'a' * 64 + '-7'
    push_index_db_artifact(
        request_id=7,
        from_index='quay.io/ns/foo:v4.17',
        index_db_path=str(db),
        operators=[],
        output_image=output_image,
        overwrite_from_index=False,
        request_type='add',
    )
    m_request_ref.assert_called_once_with(output_image, 7)
    m_current_ref.assert_not_called()
    pushed_refs = {c.kwargs['artifact_ref'] for c in m_push.call_args_list}
    assert pushed_refs == {'quay.io/iib/index-db:idb-' + 'a' * 64 + '-7'}  # only per-request tag


@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_request_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('pathlib.Path.exists', return_value=True)
def test_push_honors_helper_defined_artifact_refs(
    m_exists, m_state, m_request_ref, m_current_ref, m_push, tmp_path
):
    db = tmp_path / 'index.db'
    db.write_text('x')
    output_image = 'quay.io/ns/foo@sha256:' + 'b' * 64
    m_request_ref.return_value = 'quay.io/iib/index-db:cache-' + 'b' * 64 + '-9'
    m_current_ref.return_value = 'quay.io/iib/index-db:cache-' + 'b' * 64
    with mock.patch.object(cu, 'find_existing_index_db_artifact', return_value=None):
        push_index_db_artifact(
            request_id=9,
            from_index='quay.io/ns/foo:v4.17',
            index_db_path=str(db),
            operators=[],
            output_image=output_image,
            overwrite_from_index=True,
            request_type='add',
            git_commit='a' * 40,
            configs_tree='b' * 40,
        )
    m_request_ref.assert_called_once_with(output_image, 9)
    m_current_ref.assert_called_once_with(output_image)
    pushed_refs = {c.kwargs['artifact_ref'] for c in m_push.call_args_list}
    assert pushed_refs == {
        'quay.io/iib/index-db:cache-' + 'b' * 64,
        'quay.io/iib/index-db:cache-' + 'b' * 64 + '-9',
    }


def test_push_rejects_conflicting_digest_binding_before_any_upload(tmp_path, monkeypatch):
    """A candidate digest already owned by another catalog cannot be rebound."""
    db = tmp_path / 'index.db'
    db.write_bytes(b'candidate database')
    pushed = mock.Mock()
    monkeypatch.setattr(cu, 'set_request_state', mock.Mock())
    monkeypatch.setattr(cu, 'get_request_indexdb_artifact_pullspec', lambda *args: 'request')
    monkeypatch.setattr(cu, 'get_indexdb_artifact_pullspec', lambda *args: 'digest')
    monkeypatch.setattr(cu, 'find_existing_index_db_artifact', lambda *args: object())
    monkeypatch.setattr(
        cu, 'verify_existing_index_db_artifact', mock.Mock(side_effect=IIBError('conflicting'))
    )
    monkeypatch.setattr(cu, 'push_oras_artifact', pushed)

    with pytest.raises(IIBError, match='conflicting'):
        push_index_db_artifact(
            request_id=42,
            from_index='quay.io/ns/index:v4.17',
            index_db_path=str(db),
            operators=[],
            output_image='quay.io/ns/index@sha256:' + 'f' * 64,
            overwrite_from_index=True,
            git_commit='a' * 40,
            configs_tree='b' * 40,
        )
    pushed.assert_not_called()


@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('pathlib.Path.exists', return_value=False)
def test_push_overwrite_requires_index_db(mock_exists, mock_state):
    with pytest.raises(IIBError, match='updated index.db is missing'):
        push_index_db_artifact(
            request_id=9,
            from_index='quay.io/ns/foo:v4.17',
            index_db_path='/missing/index.db',
            operators=[],
            output_image='quay.io/ns/foo@sha256:' + 'b' * 64,
            overwrite_from_index=True,
            request_type='add',
        )


@pytest.mark.parametrize('tag', ['latest', '17'])
def test_replication_defers_overwrite_tag(monkeypatch, tag):
    conf = {
        'iib_registry': 'internal',
        'iib_index_image_output_registry': 'external',
        'iib_image_push_template': '{registry}/catalog:{request_id}',
    }
    copy = mock.Mock()
    monkeypatch.setattr(cu, 'get_worker_config', lambda: conf)
    monkeypatch.setattr(cu, '_skopeo_copy', copy)
    monkeypatch.setattr(cu, 'set_request_state', mock.Mock())
    with pytest.raises(IIBError, match='distinct tags') if tag == '17' else nullcontext():
        outputs = cu.replicate_image_to_tagged_destinations(
            17, 'pipeline/image', ['latest'], overwrite_tag=f'external/catalog:{tag}'
        )
    if tag == '17':
        copy.assert_not_called()
    else:
        assert outputs == ['internal/catalog:17']
        assert [call.kwargs['destination'] for call in copy.call_args_list] == [
            'docker://internal/catalog:17'
        ]


@pytest.mark.parametrize(
    'failure,current,expected',
    [
        ('artifact', None, ['artifact', 'close']),
        ('merge', None, ['artifact', 'merge']),
        ('verify', None, ['artifact', 'merge', 'revert']),
        ('copy', 'old', ['artifact', 'merge', 'copy', 'revert']),
        ('copy', 'new', ['artifact', 'merge', 'copy', 'metadata']),
        ('copy', 'third', ['artifact', 'merge', 'copy']),
        ('metadata', None, ['artifact', 'merge', 'copy', 'metadata']),
        (None, None, ['artifact', 'merge', 'copy', 'metadata']),
    ],
)
def test_finalize_overwrite(monkeypatch, failure, current, expected):
    events = []

    def step(name, result=None):
        def execute(*args, **kwargs):
            events.append(name)
            if name == failure:
                raise IIBError(name)
            return result

        return mock.Mock(side_effect=execute)

    source = 'registry/build@sha256:new'
    target = 'registry/catalog'
    resolve = mock.Mock(side_effect=[source, f'{target}@sha256:{current}'])
    monkeypatch.setattr(cu, 'get_resolved_image', resolve)
    monkeypatch.setattr(cu, 'set_registry_token', mock.Mock(return_value=nullcontext()))
    verify = mock.Mock(side_effect=[None, IIBError('verify')] if failure == 'verify' else None)
    monkeypatch.setattr(cu, '_verify_index_image', verify)
    monkeypatch.setattr(cu, 'cleanup_merge_request_if_exists', step('close'))
    artifact = step('artifact')
    monkeypatch.setattr(cu, 'push_index_db_artifact', artifact)
    monkeypatch.setattr(cu, 'merge_mr_after_build', step('merge', 'merged-sha'))
    copy = step('copy')
    revert = step('revert')
    metadata = step('metadata')
    monkeypatch.setattr(cu, '_copy_overwrite_image', copy)
    monkeypatch.setattr(cu, 'revert_merged_commit', revert)
    monkeypatch.setattr(cu, 'update_request', metadata)
    monkeypatch.setattr(cu, 'catalog_tree', lambda *args: 'b' * 40)
    monkeypatch.setattr(cu, 'catalog_producer', lambda *args: '17')
    retain = mock.Mock()
    monkeypatch.setattr(cu, 'retain_catalog_revision', retain)
    monkeypatch.setattr(cu, 'run_cmd', mock.Mock())
    monkeypatch.setattr(cu, 'read_published_index_db_artifact', mock.Mock())
    monkeypatch.setattr(cu, 'verify_existing_index_db_artifact', mock.Mock())
    with pytest.raises(IIBError, match=failure) if failure and current != 'new' else nullcontext():
        cu.finalize_index_image(
            request_id=17,
            output_pull_spec='registry/build:17',
            from_index=target + ':v1',
            original_image=target + '@sha256:old',
            overwrite=True,
            token='user:token',
            mr_details={'mr_id': '17'},
            index_git_repo='git-url',
            branch='v1',
            index_db_path='/index.db',
            operators=[],
            request_type='add',
            arches={'amd64'},
            local_git_repo_path='/repo',
            built_commit='a' * 40,
        )
    assert events == expected
    retain.assert_called_once_with('/repo', source, 'a' * 40, 'b' * 40, '17')
    assert artifact.call_args.kwargs['output_image'] == source
    if copy.called:
        copy.assert_called_once_with(source, target + ':v1', 'user:token', target + '@sha256:old')
    if revert.called:
        revert.assert_called_once_with('git-url', 'v1', 'merged-sha')
    if metadata.called:
        payload = metadata.call_args.args[1]
        assert payload['index_image_resolved'] == target + '@sha256:new'
        assert payload['internal_index_image_copy_resolved'] == source


def test_finalize_does_not_merge_if_uploaded_binding_cannot_be_verified(monkeypatch):
    """An unreadable digest artifact leaves the public tag and Git unchanged."""
    merge = mock.Mock()
    publish = mock.Mock()
    close = mock.Mock()
    monkeypatch.setattr(cu, 'get_resolved_image', lambda image: 'registry/build@sha256:new')
    monkeypatch.setattr(cu, '_verify_index_image', mock.Mock())
    monkeypatch.setattr(cu, 'catalog_tree', lambda *args: 'b' * 40)
    monkeypatch.setattr(cu, 'catalog_producer', lambda *args: '17')
    monkeypatch.setattr(cu, 'retain_catalog_revision', mock.Mock())
    monkeypatch.setattr(cu, 'push_index_db_artifact', mock.Mock())
    monkeypatch.setattr(
        cu, 'read_published_index_db_artifact', mock.Mock(side_effect=IIBError('unreadable'))
    )
    monkeypatch.setattr(cu, 'merge_mr_after_build', merge)
    monkeypatch.setattr(cu, '_copy_overwrite_image', publish)
    monkeypatch.setattr(cu, 'cleanup_merge_request_if_exists', close)

    with pytest.raises(IIBError, match='unreadable'):
        cu.finalize_index_image(
            request_id=17,
            output_pull_spec='registry/build:17',
            from_index='registry/catalog:v1',
            original_image='registry/catalog@sha256:old',
            overwrite=True,
            token='user:token',
            mr_details={'mr_id': '17'},
            index_git_repo='git-url',
            branch='v1',
            index_db_path='/index.db',
            operators=[],
            request_type='add',
            arches={'amd64'},
            local_git_repo_path='/repo',
            built_commit='a' * 40,
        )
    close.assert_called_once()
    merge.assert_not_called()
    publish.assert_not_called()


def test_finalize_throwaway_publishes_pinned_artifact_without_retaining_ref(monkeypatch):
    """A throw-away build records its revision in ORAS without creating a Git tag."""
    candidate = 'registry.example.com/index@sha256:' + 'd' * 64
    retain = mock.Mock()
    push = mock.Mock()
    close = mock.Mock()
    resolve = mock.Mock(return_value=candidate)
    monkeypatch.setattr(cu, '_update_index_image_pull_spec', lambda **kwargs: 'registry/index:7')
    monkeypatch.setattr(cu, 'get_resolved_image', resolve)
    monkeypatch.setattr(cu, 'catalog_tree', lambda *args: 'b' * 40)
    monkeypatch.setattr(cu, 'catalog_producer', lambda *args: '7')
    monkeypatch.setattr(cu, 'retain_catalog_revision', retain)
    monkeypatch.setattr(cu, 'push_index_db_artifact', push)
    monkeypatch.setattr(cu, 'cleanup_merge_request_if_exists', close)

    cu.finalize_index_image(
        request_id=7,
        output_pull_spec='registry/index:7',
        from_index='registry/public:v4.17',
        original_image='registry/public@sha256:' + 'a' * 64,
        overwrite=False,
        token=None,
        mr_details={'mr_id': '7'},
        index_git_repo='git-url',
        branch='v4.17',
        index_db_path='/index.db',
        operators=[],
        request_type='add',
        arches={'amd64'},
        local_git_repo_path='/repo',
        built_commit='c' * 40,
    )

    retain.assert_not_called()
    assert push.call_args.kwargs['output_image'] == candidate
    assert push.call_args.kwargs['git_commit'] == 'c' * 40
    assert push.call_args.kwargs['configs_tree'] == 'b' * 40
    close.assert_called_once_with({'mr_id': '7'}, 'git-url', raise_on_error=True)
    resolve.assert_called_once_with('registry/index:7')


@pytest.mark.parametrize('token', [None, 'user:token'])
def test_copy_overwrite_image(monkeypatch, token):
    def check_copy(cmd, params, exc_msg, on_error):
        assert params == {'timeout': 300}
        assert cmd[:10] == [
            'skopeo',
            '--command-timeout',
            '5m',
            'copy',
            '--retry-times',
            '0',
            '--retry-delay',
            '5s',
            '--all',
            '--preserve-digests',
        ]
        assert cmd[-2:] == ['docker://quay.io/build@sha256:abc', 'docker://quay.io/catalog:v1']
        auth_args = cmd[10:-2]
        if token:
            auth_flag, auth_path = auth_args
            assert auth_flag == '--dest-authfile'
            authfile = Path(auth_path)
            assert authfile.stat().st_mode & 0o077 == 0
            assert json.loads(authfile.read_text()) == {
                'auths': {'quay.io': {'auth': 'dXNlcjp0b2tlbg=='}}
            }
        else:
            assert not auth_args

    monkeypatch.setattr(
        utils,
        'get_worker_config',
        lambda: {
            'iib_skopeo_timeout': '30s',
            'iib_skopeo_copy_timeout': '5m',
            'iib_skopeo_retry_times': 2,
            'iib_retry_multiplier': 5,
            'iib_skopeo_retry_delay': '5s',
        },
    )
    monkeypatch.setattr(utils, 'run_cmd', check_copy)
    cu._copy_overwrite_image(
        'quay.io/build@sha256:abc', 'quay.io/catalog:v1', token, 'quay.io/catalog@sha256:old'
    )


@pytest.mark.parametrize(
    'stderr, retries_left',
    [
        ('checking whether a blob sha256:abc exists in registry/repo: StatusCode: 408, ""', 3),
        (
            'level=warning msg="Failed, retrying in 1s ... (1/4). Error: writing blob: EOF"\n'
            'level=fatal msg="checking whether a blob sha256:abc exists in registry/repo: '
            'StatusCode: 408, ""',
            2,
        ),
        (
            'checking whether a blob abc exists in repo: '
            'received unexpected HTTP status: 408 Request Timeout',
            3,
        ),
        ('checking whether a blob abc exists in repo: received unexpected HTTP status: 4080', None),
        ('reading source manifest: received unexpected HTTP status: 408 Request Timeout', None),
        (
            'checking whether a blob abc exists in repo: '
            'received unexpected HTTP status: 401 Unauthorized',
            None,
        ),
        ('writing blob: connection reset by peer', 3),
        ('writing blob: broken pipe', 3),
        ('writing blob: unexpected EOF', 3),
        ('writing blob: Post "https://registry/v2/catalog/blobs/uploads/": EOF', 3),
        ('level=fatal msg="writing blob: Patch: context deadline exceeded"', 3),
        ('Error: writing blob: write tcp: use of closed network connection', 3),
        ('Manifest list must be converted: Instructed to preserve digests', None),
        (
            'level=warning msg="Failed, retrying in 1s ... (1/4). Error: writing blob: EOF"\n'
            'Error: checking whether a blob sha256:abc exists in registry/repo: '
            'StatusCode: 403, ""',
            None,
        ),
    ],
)
def test_skopeo_copy_retries_transient_final_errors(monkeypatch, stderr, retries_left):
    source = 'registry/build@sha256:abc'
    dest = 'registry/catalog:v1'
    clock = mock.Mock()
    clock.monotonic.side_effect = [100, 120, 125]
    monkeypatch.setattr(utils, 'time', clock)
    failed = subprocess.CompletedProcess([], 1, stdout='', stderr=stderr)
    succeeded = subprocess.CompletedProcess([], 0, stdout='', stderr='')
    with mock.patch.object(utils.subprocess, 'run', side_effect=[failed, succeeded]) as run:
        args = (f'docker://{source}', f'docker://{dest}')

        if retries_left is not None:
            build._skopeo_copy(*args)
            assert run.call_count == 2
            clock.sleep.assert_called_once_with(5)
            first_cmd, retry_cmd = (call.args[0] for call in run.call_args_list)
            assert [call.kwargs['timeout'] for call in run.call_args_list] == [300, 275]
            assert first_cmd[2] == '300s'
            assert retry_cmd[2] == '275000ms'
            expected_retry = first_cmd.copy()
            expected_retry[2] = '275000ms'
            expected_retry[5] = str(retries_left)
            assert retry_cmd == expected_retry
        else:
            with pytest.raises(IIBError):
                build._skopeo_copy(*args)
            run.assert_called_once()
            clock.sleep.assert_not_called()


@pytest.mark.parametrize(
    'timeout, times, retry_times, native_retries, expected_timeouts, expected_sleep',
    [
        ('2h', [100, 3700, 3705], 1, 0, ['2h', '3595000ms'], True),
        ('300s', [100, 130, 135, 170, 180], 2, 0, ['300s', '265000ms', '220000ms'], True),
        ('0s', [100, 130, 135, 170, 180], 2, 0, ['0s', '0s', '0s'], True),
        ('300s', [100], 0, 0, ['300s'], False),
        ('300s', [100], 2, 2, ['300s'], False),
        ('300s', [100, 396], 4, 0, ['300s'], False),
        ('300s', [100, 394, 401], 4, 0, ['300s'], True),
        ('2h', [100, 7300], 4, 0, ['2h'], False),
    ],
)
def test_skopeo_copy_stops_when_either_budget_is_exhausted(
    monkeypatch, timeout, times, retry_times, native_retries, expected_timeouts, expected_sleep
):
    clock = mock.Mock()
    clock.monotonic.side_effect = times
    monkeypatch.setattr(utils, 'time', clock)
    config = utils.get_worker_config()
    monkeypatch.setattr(
        utils,
        'get_worker_config',
        lambda: {
            **config,
            'iib_skopeo_retry_times': retry_times,
            'iib_skopeo_copy_timeout': timeout,
        },
    )
    stderr = (
        'level=warning msg="Failed, retrying in 1s ... (1/2). Error: writing blob: EOF"\n'
        * native_retries
        + 'Error: writing blob: context deadline exceeded'
    )
    failed = subprocess.CompletedProcess([], 1, stdout='', stderr=stderr)

    with mock.patch.object(utils.subprocess, 'run', return_value=failed) as run:
        with pytest.raises(IIBError, match='context deadline exceeded'):
            build._skopeo_copy('docker://registry/build@sha256:abc', 'docker://registry/catalog:v1')

    assert [call.args[0][2] for call in run.call_args_list] == expected_timeouts
    assert [int(call.args[0][5]) for call in run.call_args_list] == list(
        range(retry_times, retry_times - len(expected_timeouts), -1)
    )
    assert clock.sleep.called == expected_sleep
    if len(expected_timeouts) == 3:
        assert clock.sleep.call_args_list == [mock.call(5), mock.call(10)]
    if timeout == '0s':
        assert all(call.kwargs['timeout'] is None for call in run.call_args_list)


@pytest.mark.parametrize(
    'current, check_end, error, writes',
    [
        ('old', 115, None, 2),
        ('new', 115, None, 1),
        ('other', 115, 'moved', 1),
        ('old', 401, 'EOF', 1),
    ],
)
def test_publication_rechecks_tag_after_backoff(monkeypatch, current, check_end, error, writes):
    tag = 'quay.io/catalog:v1'
    clock = mock.Mock()
    clock.monotonic.side_effect = [100, 105, 110, 112, check_end]
    monkeypatch.setattr(cu, 'time', clock)
    monkeypatch.setattr(utils, 'time', clock)
    calls = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        if len(calls) == 1:
            return subprocess.CompletedProcess(cmd, 1, stdout='', stderr='writing blob: EOF')
        if 'inspect' in cmd:
            clock.sleep.assert_called_once_with(5)
            assert kwargs['timeout'] == 290
            assert cmd[-1] == f'docker://{tag}'
            authfile = calls[0][calls[0].index('--dest-authfile') + 1]
            assert cmd[cmd.index('--authfile') + 1] == authfile
            assert Path(authfile).is_file()
            assert '--raw' in cmd
            kwargs['stdout'].write(current.encode())
            kwargs['stdout'].flush()
            return subprocess.CompletedProcess(cmd, 0, stdout=None, stderr='')
        if cmd[1] == 'manifest-digest':
            assert kwargs['timeout'] == 288
            assert Path(cmd[2]).read_text() == current
            return subprocess.CompletedProcess(cmd, 0, stdout=f'sha256:{current}\n', stderr='')
        assert kwargs['timeout'] == 285
        return subprocess.CompletedProcess(cmd, 0, stdout='', stderr='')

    monkeypatch.setattr(utils.subprocess, 'run', run)
    with pytest.raises(IIBError, match=error) if error else nullcontext():
        cu._copy_overwrite_image(
            'quay.io/build@sha256:new', tag, 'user:token', 'quay.io/catalog@sha256:old'
        )
    copies = [cmd for cmd in calls if 'copy' in cmd]
    assert len(copies) == writes
    assert all(cmd[cmd.index('--retry-times') + 1] == '0' for cmd in copies)
    assert len(calls) == writes + 2


def test_skopeo_process_timeout_stops_copy(monkeypatch):
    run = mock.Mock(side_effect=subprocess.TimeoutExpired('skopeo', 300))
    monkeypatch.setattr(utils.subprocess, 'run', run)
    with pytest.raises(IIBError, match='Failed to publish .*: copy timeout of 300s exceeded'):
        cu._copy_overwrite_image(
            'registry/build@sha256:abc', 'registry/catalog:v1', None, 'registry/catalog@sha256:old'
        )
    run.assert_called_once()


def test_reject_escaping_symlinks_allows_tree_without_symlinks(tmp_path):
    root = tmp_path / 'configs'
    (root / 'my-operator').mkdir(parents=True)
    (root / 'my-operator' / 'catalog.json').write_text('{}')

    assert cu._reject_escaping_symlinks(str(root), 'quay.io/ns/foo:v1', 'configs') is None


def test_reject_escaping_symlinks_allows_internal_relative_symlink(tmp_path):
    # A link that stays inside the extraction root resolves to real content that
    # was already extracted from the image, so it is not an escape.
    root = tmp_path / 'configs'
    (root / 'pkg').mkdir(parents=True)
    (root / 'pkg' / 'catalog.json').write_text('{}')
    (root / 'alias.json').symlink_to(Path('pkg') / 'catalog.json')

    assert cu._reject_escaping_symlinks(str(root), 'quay.io/ns/foo:v1', 'configs') is None


def test_reject_escaping_symlinks_rejects_absolute_symlink(tmp_path):
    # The exfiltration case: a hostile image ships /configs/x -> /etc/passwd, and
    # a later plain copytree would resolve it against the worker filesystem and
    # commit host content to git.
    root = tmp_path / 'configs'
    root.mkdir()
    (root / 'leak.json').symlink_to('/etc/passwd')

    with pytest.raises(IIBError, match='points outside the extracted content'):
        cu._reject_escaping_symlinks(str(root), 'quay.io/ns/foo:v1', 'FBC configs directory')


def test_reject_escaping_symlinks_rejects_relative_escape(tmp_path):
    outside = tmp_path / 'outside.txt'
    outside.write_text('secret')
    root = tmp_path / 'configs'
    root.mkdir()
    (root / 'leak.json').symlink_to(Path('..') / 'outside.txt')

    with pytest.raises(IIBError, match='points outside the extracted content'):
        cu._reject_escaping_symlinks(str(root), 'quay.io/ns/foo:v1', 'FBC configs directory')


def test_reject_escaping_symlinks_rejects_dangling_absolute_symlink(tmp_path):
    # resolve() is non-strict, so a link to a path that does not exist still
    # yields a target outside the root and is caught rather than skipped.
    root = tmp_path / 'configs'
    root.mkdir()
    (root / 'leak.json').symlink_to('/nonexistent/host/path')

    with pytest.raises(IIBError, match='points outside the extracted content'):
        cu._reject_escaping_symlinks(str(root), 'quay.io/ns/foo:v1', 'FBC configs directory')


def test_reject_escaping_symlinks_rejects_escaping_directory_symlink(tmp_path):
    outside = tmp_path / 'outside'
    outside.mkdir()
    (outside / 'secret.json').write_text('{}')
    root = tmp_path / 'configs'
    root.mkdir()
    (root / 'pkg').symlink_to(outside, target_is_directory=True)

    with pytest.raises(IIBError, match='points outside the extracted content'):
        cu._reject_escaping_symlinks(str(root), 'quay.io/ns/foo:v1', 'FBC configs directory')


@patch('iib.workers.tasks.containerized_utils.get_worker_config')
@patch('iib.workers.tasks.containerized_utils.extract_files_from_image_non_privileged')
@patch('iib.workers.tasks.containerized_utils.get_image_label')
def test_extract_catalog_and_db_rejects_escaping_symlink(m_label, m_extract, m_gwc, tmp_path):
    m_label.return_value = '/configs'
    m_gwc.return_value = {'hidden_index_db_path': '/var/lib/iib/_hidden/do.not.edit.db'}

    def fake_extract(image, src_path, dest_path):
        Path(dest_path).mkdir(parents=True, exist_ok=True)
        Path(dest_path, 'leak.json').symlink_to('/etc/passwd')

    m_extract.side_effect = fake_extract

    with pytest.raises(IIBError, match='points outside the extracted content'):
        extract_catalog_and_db_from_image('quay.io/ns/foo@sha256:abc', str(tmp_path))


@patch('iib.workers.tasks.containerized_utils.log')
def test_write_build_metadata_creates_expected_json(mock_log, tmp_path):
    """write_build_metadata should create JSON file with expected content."""
    local_repo_path = tmp_path
    opm_version = 'opm-1.40.0'
    ocp_version = 'v4.19'
    distribution_scope = 'PROD'
    binary_image = 'quay.io/ns/binary-image:tag'
    request_id = 12345
    arches = {'amd64', 's390x'}

    write_build_metadata(
        str(local_repo_path),
        opm_version,
        ocp_version,
        distribution_scope,
        binary_image,
        request_id,
        arches,
    )

    metadata_path = local_repo_path / '.iib-build-metadata.json'
    assert metadata_path.exists()

    with open(metadata_path, 'r') as f:
        data = json.load(f)

    assert data == {
        'opm_version': opm_version,
        'labels': {
            'com.redhat.index.delivery.version': ocp_version,
            'com.redhat.index.delivery.distribution_scope': distribution_scope,
        },
        'binary_image': binary_image,
        'request_id': request_id,
        'arches': ['amd64', 's390x'],
    }

    mock_log.info.assert_called_once_with('Written build metadata to %s', str(metadata_path))


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.close_mr')
def test_cleanup_on_failure_closes_mr_when_mr_details_and_repo_present(mock_close_mr, mock_log):
    """If MR details and index_git_repo are provided, close_mr should be called."""
    mr_details = {'mr_url': 'https://git.example.com/mr/1'}
    last_commit_sha = 'abc123'
    index_git_repo = 'https://git.example.com/repo.git'
    overwrite_from_index = False
    request_id = 1
    from_index = 'quay.io/ns/index:v4.19'
    index_repo_map = {'quay.io/ns/index:v4.19': 'https://git.example.com/repo.git'}

    cleanup_on_failure(
        mr_details=mr_details,
        last_commit_sha=last_commit_sha,
        index_git_repo=index_git_repo,
        overwrite_from_index=overwrite_from_index,
        request_id=request_id,
        from_index=from_index,
        index_repo_map=index_repo_map,
    )

    mock_close_mr.assert_called_once_with(mr_details, index_git_repo)
    mock_log.info.assert_any_call("Closing merge request due to %s", "error")
    mock_log.info.assert_any_call("Closed merge request: %s", mr_details.get('mr_url'))


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.close_mr')
def test_cleanup_on_failure_close_mr_failure_is_logged(mock_close_mr, mock_log):
    """If closing MR fails, error should be logged but function should not raise."""
    mock_close_mr.side_effect = RuntimeError("close failed")

    mr_details = {'mr_url': 'https://git.example.com/mr/2'}
    last_commit_sha = 'abc123'
    index_git_repo = 'https://git.example.com/repo.git'
    overwrite_from_index = False
    request_id = 1
    from_index = 'quay.io/ns/index:v4.19'
    index_repo_map = {}

    cleanup_on_failure(
        mr_details=mr_details,
        last_commit_sha=last_commit_sha,
        index_git_repo=index_git_repo,
        overwrite_from_index=overwrite_from_index,
        request_id=request_id,
        from_index=from_index,
        index_repo_map=index_repo_map,
    )

    mock_close_mr.assert_called_once_with(mr_details, index_git_repo)
    mock_log.warning.assert_called_once()
    assert "Failed to close merge request" in mock_log.warning.call_args[0][0]


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.revert_last_commit')
def test_cleanup_on_failure_reverts_commit_when_overwrite_and_commit_sha_present(
    mock_revert_last_commit, mock_log
):
    """If overwrite_from_index is True and last_commit_sha present, revert_last_commit is used."""
    mr_details = None
    last_commit_sha = 'abc123'
    index_git_repo = None
    overwrite_from_index = True
    request_id = 42
    from_index = 'quay.io/ns/index:v4.19'
    index_repo_map = {'quay.io/ns/index:v4.19': 'https://git.example.com/repo.git'}

    cleanup_on_failure(
        mr_details=mr_details,
        last_commit_sha=last_commit_sha,
        index_git_repo=index_git_repo,
        overwrite_from_index=overwrite_from_index,
        request_id=request_id,
        from_index=from_index,
        index_repo_map=index_repo_map,
    )

    mock_log.error.assert_any_call("Reverting commit due to %s", "error")
    mock_revert_last_commit.assert_called_once_with(
        request_id=request_id,
        from_index=from_index,
        index_repo_map=index_repo_map,
    )


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.revert_last_commit')
def test_cleanup_on_failure_revert_failure_is_logged(mock_revert_last_commit, mock_log):
    """If revert_last_commit fails, error should be logged."""
    mock_revert_last_commit.side_effect = RuntimeError(
        "revert failed at https://user:secret@registry.example/path"
    )

    mr_details = None
    last_commit_sha = 'abc123'
    index_git_repo = None
    overwrite_from_index = True
    request_id = 42
    from_index = 'quay.io/ns/index:v4.19'
    index_repo_map = {}

    cleanup_on_failure(
        mr_details=mr_details,
        last_commit_sha=last_commit_sha,
        index_git_repo=index_git_repo,
        overwrite_from_index=overwrite_from_index,
        request_id=request_id,
        from_index=from_index,
        index_repo_map=index_repo_map,
    )

    mock_revert_last_commit.assert_called_once()
    mock_log.error.assert_any_call(
        "Failed to revert commit: %s",
        "revert failed at https://*****:*******@registry.example/path",
    )


@patch('iib.workers.tasks.containerized_utils.log')
def test_cleanup_on_failure_no_mr_no_commit(mock_log):
    """If there is neither MR nor commit to revert, log that no cleanup is needed."""
    mr_details = None
    last_commit_sha = None
    index_git_repo = None
    overwrite_from_index = False
    request_id = 1
    from_index = 'quay.io/ns/index:v4.19'
    index_repo_map = {}

    cleanup_on_failure(
        mr_details=mr_details,
        last_commit_sha=last_commit_sha,
        index_git_repo=index_git_repo,
        overwrite_from_index=overwrite_from_index,
        request_id=request_id,
        from_index=from_index,
        index_repo_map=index_repo_map,
        reason='failed for https://user:secret@registry.example/path',
    )

    mock_log.error.assert_any_call(
        "Neither MR nor commit to revert. No cleanup needed for %s",
        'failed for https://*****:*******@registry.example/path',
    )


def test_cleanup_on_failure_has_no_rollback_param():
    """Content keys are immutable: cleanup_on_failure no longer restores artifacts."""
    params = inspect.signature(cleanup_on_failure).parameters
    assert 'original_index_db_digest' not in params


@patch('iib.workers.tasks.containerized_utils.close_mr')
def test_cleanup_merge_request_failure_is_best_effort_by_default(mock_close_mr):
    """Failure cleanup keeps the original error authoritative."""
    mock_close_mr.side_effect = IIBError('GitLab unavailable')

    cu.cleanup_merge_request_if_exists(
        {'mr_id': '12', 'mr_url': 'https://gitlab.example.com/mr/12'},
        'https://gitlab.example.com/project',
    )


@patch('iib.workers.tasks.containerized_utils.close_mr')
def test_cleanup_merge_request_failure_propagates_in_strict_mode(mock_close_mr):
    """Successful throw-away builds fail when their MR cannot be closed."""
    mock_close_mr.side_effect = IIBError('GitLab unavailable')

    with pytest.raises(IIBError, match='GitLab unavailable'):
        cu.cleanup_merge_request_if_exists(
            {'mr_id': '12', 'mr_url': 'https://gitlab.example.com/mr/12'},
            'https://gitlab.example.com/project',
            raise_on_error=True,
        )


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_success_single_bundle(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with a single bundle successfully."""
    bundles = [{"bundlePath": 'quay.io/ns/bundle1:v1.0.0'}]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=1, wait=True)

    assert result is None
    mock_skopeo_inspect.assert_called_once_with(
        'docker://quay.io/ns/bundle1:v1.0.0', '--raw', return_json=False
    )


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_success_multiple_bundles(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with multiple bundles successfully."""
    bundles = [
        {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'},
        {"bundlePath": 'quay.io/ns/bundle2:v2.0.0'},
        {"bundlePath": 'quay.io/ns/bundle3:v3.0.0'},
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=3, wait=True)

    assert result is None
    assert mock_skopeo_inspect.call_count == 3

    # Check that all bundles were validated (order may vary due to threading)
    actual_calls = [call[0] for call in mock_skopeo_inspect.call_args_list]
    assert len(actual_calls) == 3
    assert all('docker://quay.io/ns/bundle' in str(call[0]) for call in actual_calls)


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_empty_bundles(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with empty bundle list."""
    bundles = []

    result = validate_bundles_in_parallel(bundles, threads=5, wait=True)

    assert result is None
    mock_skopeo_inspect.assert_not_called()


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_custom_thread_count(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with custom thread count."""
    bundles = [
        {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'},
        {"bundlePath": 'quay.io/ns/bundle2:v2.0.0'},
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert result is None
    assert mock_skopeo_inspect.call_count == 2


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_wait_false_returns_threads(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with wait=False returns thread list."""
    bundles = [{"bundlePath": 'quay.io/ns/bundle1:v1.0.0'}]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=1, wait=False)

    assert result is not None
    assert len(result) == 1
    assert hasattr(result[0], 'join')
    # Wait for thread to complete to verify it worked
    result[0].join()
    mock_skopeo_inspect.assert_called_once_with(
        'docker://quay.io/ns/bundle1:v1.0.0', '--raw', return_json=False
    )


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_failure_raises_error(mock_skopeo_inspect, mock_log):
    """Test validate_bundles_in_parallel raises IIBError when bundle validation fails."""
    bundles = [{"bundlePath": 'quay.io/ns/bundle1:v1.0.0'}]
    error = IIBError('Bundle not found')
    mock_skopeo_inspect.side_effect = error

    with pytest.raises(IIBError, match='Error validating bundle'):
        validate_bundles_in_parallel(bundles, threads=1, wait=True)

    assert mock_skopeo_inspect.called
    # Error should be logged in the thread
    assert mock_log.error.called


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_more_bundles_than_threads(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with more bundles than threads."""
    bundles = [
        {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'},
        {"bundlePath": 'quay.io/ns/bundle2:v2.0.0'},
        {"bundlePath": 'quay.io/ns/bundle3:v3.0.0'},
        {"bundlePath": 'quay.io/ns/bundle4:v4.0.0'},
        {"bundlePath": 'quay.io/ns/bundle5:v5.0.0'},
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert result is None
    assert mock_skopeo_inspect.call_count == 5


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_default_parameters(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with default parameters."""
    bundles = [{"bundlePath": 'quay.io/ns/bundle1:v1.0.0'}]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles)

    assert result is None
    mock_skopeo_inspect.assert_called_once_with(
        'docker://quay.io/ns/bundle1:v1.0.0', '--raw', return_json=False
    )


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_multiple_threads_processing_queue(mock_skopeo_inspect):
    """Test that multiple threads properly process bundles from the queue."""
    bundles = [
        {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'},
        {"bundlePath": 'quay.io/ns/bundle2:v2.0.0'},
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert result is None
    # Both bundles should be validated
    assert mock_skopeo_inspect.call_count == 2
    # Verify all bundles were processed
    call_args = [call[0][0] for call in mock_skopeo_inspect.call_args_list]
    assert 'docker://quay.io/ns/bundle1:v1.0.0' in call_args
    assert 'docker://quay.io/ns/bundle2:v2.0.0' in call_args


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_one_bundle_fails_others_succeed(
    mock_skopeo_inspect, mock_log
):
    """Test that when one bundle fails, the error is logged and raised."""
    bundles = [
        {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'},
        {"bundlePath": 'quay.io/ns/bundle2:v2.0.0'},
    ]
    # First bundle succeeds, second fails
    mock_skopeo_inspect.side_effect = [None, IIBError('Bundle not found')]

    with pytest.raises(IIBError, match='Error validating bundle'):
        validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert mock_skopeo_inspect.call_count >= 1
    # Error should be logged in the thread
    assert mock_log.error.called


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_wait_for_bundle_validation_threads_success(mock_skopeo_inspect):
    """Test wait_for_bundle_validation_threads with successful validation."""
    from iib.workers.tasks.containerized_utils import ValidateBundlesThread
    import queue

    bundles_queue = queue.Queue()
    bundles_queue.put({"bundlePath": 'quay.io/ns/bundle1:v1.0.0'})
    mock_skopeo_inspect.return_value = None

    thread = ValidateBundlesThread(bundles_queue)
    thread.start()

    # Wait for the thread using the function
    wait_for_bundle_validation_threads([thread])

    mock_skopeo_inspect.assert_called_once_with(
        'docker://quay.io/ns/bundle1:v1.0.0', '--raw', return_json=False
    )
    assert thread.exception is None


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_wait_for_bundle_validation_threads_failure_raises_error(mock_skopeo_inspect, mock_log):
    """Test wait_for_bundle_validation_threads raises IIBError when validation fails."""
    from iib.workers.tasks.containerized_utils import ValidateBundlesThread
    import queue

    bundles_queue = queue.Queue()
    bundles_queue.put({"bundlePath": 'quay.io/ns/bundle1:v1.0.0'})
    error = IIBError('Bundle not found')
    mock_skopeo_inspect.side_effect = error

    thread = ValidateBundlesThread(bundles_queue)
    thread.start()

    with pytest.raises(IIBError, match='Error validating bundle quay.io/ns/bundle1:v1.0.0'):
        wait_for_bundle_validation_threads([thread])

    assert mock_skopeo_inspect.called
    assert thread.exception == error
    assert thread.bundle == {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'}
    mock_log.error.assert_called()


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_wait_for_bundle_validation_threads_multiple_threads_one_fails(
    mock_skopeo_inspect, mock_log
):
    """Test wait_for_bundle_validation_threads with multiple threads where one fails."""
    from iib.workers.tasks.containerized_utils import ValidateBundlesThread
    import queue

    bundles_queue1 = queue.Queue()
    bundles_queue1.put({"bundlePath": 'quay.io/ns/bundle1:v1.0.0'})
    bundles_queue2 = queue.Queue()
    bundles_queue2.put({"bundlePath": 'quay.io/ns/bundle2:v2.0.0'})

    mock_skopeo_inspect.side_effect = [None, IIBError('Bundle not found')]

    thread1 = ValidateBundlesThread(bundles_queue1)
    thread2 = ValidateBundlesThread(bundles_queue2)
    thread1.start()
    thread2.start()

    with pytest.raises(IIBError, match='Error validating bundle quay.io/ns/bundle2:v2.0.0'):
        wait_for_bundle_validation_threads([thread1, thread2])

    assert mock_skopeo_inspect.call_count == 2
    assert thread1.exception is None
    assert thread2.exception is not None
    mock_log.error.assert_called()


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_wait_false_then_wait_manually(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with wait=False and then manually waiting."""
    bundles = [
        {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'},
        {"bundlePath": 'quay.io/ns/bundle2:v2.0.0'},
    ]
    mock_skopeo_inspect.return_value = None

    # Get threads without waiting
    threads = validate_bundles_in_parallel(bundles, threads=2, wait=False)

    assert threads is not None
    assert len(threads) == 2

    # Manually wait for threads
    wait_for_bundle_validation_threads(threads)

    # Verify all bundles were validated
    assert mock_skopeo_inspect.call_count == 2
    call_args = [call[0][0] for call in mock_skopeo_inspect.call_args_list]
    assert 'docker://quay.io/ns/bundle1:v1.0.0' in call_args
    assert 'docker://quay.io/ns/bundle2:v2.0.0' in call_args


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_wait_false_then_wait_manually_with_failure(
    mock_skopeo_inspect, mock_log
):
    """Test validate_bundles_in_parallel with wait=False, then manually waiting when one fails."""
    bundles = [
        {"bundlePath": 'quay.io/ns/bundle1:v1.0.0'},
        {"bundlePath": 'quay.io/ns/bundle2:v2.0.0'},
    ]
    mock_skopeo_inspect.side_effect = [None, IIBError('Bundle not found')]

    # Get threads without waiting
    threads = validate_bundles_in_parallel(bundles, threads=2, wait=False)

    assert threads is not None
    assert len(threads) == 2

    # Manually wait for threads - should raise error
    with pytest.raises(IIBError, match='Error validating bundle'):
        wait_for_bundle_validation_threads(threads)

    assert mock_skopeo_inspect.call_count == 2
    mock_log.error.assert_called()


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_wait_for_bundle_validation_threads_empty_list(mock_skopeo_inspect):
    """Test wait_for_bundle_validation_threads with empty thread list."""
    wait_for_bundle_validation_threads([])
    mock_skopeo_inspect.assert_not_called()


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_wait_for_bundle_validation_threads_unknown_bundle_on_error(mock_skopeo_inspect, mock_log):
    """Test wait_for_bundle_validation_threads when bundle is None in error case."""
    from iib.workers.tasks.containerized_utils import ValidateBundlesThread
    import queue

    bundles_queue = queue.Queue()
    # Add a bundle to the queue so the thread will process it
    bundles_queue.put({"bundlePath": 'quay.io/ns/bundle1:v1.0.0'})
    error = IIBError('Bundle not found')
    mock_skopeo_inspect.side_effect = error

    thread = ValidateBundlesThread(bundles_queue)
    thread.start()
    thread.join()

    # Manually set bundle to None after thread completes to test the "unknown" case
    thread.bundle = None

    with pytest.raises(IIBError, match='Error validating bundle unknown'):
        wait_for_bundle_validation_threads([thread])

    assert mock_skopeo_inspect.called
    assert thread.exception == error
    mock_log.error.assert_called()


# Tests for List[str] format (pullspec strings)
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_success_single_bundle_string(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with a single bundle string successfully."""
    bundles = ['quay.io/ns/bundle1:v1.0.0']
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=1, wait=True)

    assert result is None
    mock_skopeo_inspect.assert_called_once_with(
        'docker://quay.io/ns/bundle1:v1.0.0', '--raw', return_json=False
    )


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_success_multiple_bundles_string(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with multiple bundle strings successfully."""
    bundles = [
        'quay.io/ns/bundle1:v1.0.0',
        'quay.io/ns/bundle2:v2.0.0',
        'quay.io/ns/bundle3:v3.0.0',
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=3, wait=True)

    assert result is None
    assert mock_skopeo_inspect.call_count == 3

    # Check that all bundles were validated (order may vary due to threading)
    actual_calls = [call[0] for call in mock_skopeo_inspect.call_args_list]
    assert len(actual_calls) == 3
    assert all('docker://quay.io/ns/bundle' in str(call[0]) for call in actual_calls)


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_custom_thread_count_string(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with custom thread count using string bundles."""
    bundles = [
        'quay.io/ns/bundle1:v1.0.0',
        'quay.io/ns/bundle2:v2.0.0',
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert result is None
    assert mock_skopeo_inspect.call_count == 2


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_wait_false_returns_threads_string(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with wait=False returns thread list for string bundles."""
    bundles = ['quay.io/ns/bundle1:v1.0.0']
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=1, wait=False)

    assert result is not None
    assert len(result) == 1
    assert hasattr(result[0], 'join')
    # Wait for thread to complete to verify it worked
    result[0].join()
    mock_skopeo_inspect.assert_called_once_with(
        'docker://quay.io/ns/bundle1:v1.0.0', '--raw', return_json=False
    )


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_failure_raises_error_string(mock_skopeo_inspect, mock_log):
    """Test validate_bundles_in_parallel raises IIBError when bundle string validation fails."""
    bundles = ['quay.io/ns/bundle1:v1.0.0']
    error = IIBError('Bundle not found')
    mock_skopeo_inspect.side_effect = error

    with pytest.raises(IIBError, match='Error validating bundle'):
        validate_bundles_in_parallel(bundles, threads=1, wait=True)

    assert mock_skopeo_inspect.called
    # Error should be logged in the thread
    assert mock_log.error.called


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_more_bundles_than_threads_string(mock_skopeo_inspect):
    """Test validate_bundles_in_parallel with more bundle strings than threads."""
    bundles = [
        'quay.io/ns/bundle1:v1.0.0',
        'quay.io/ns/bundle2:v2.0.0',
        'quay.io/ns/bundle3:v3.0.0',
        'quay.io/ns/bundle4:v4.0.0',
        'quay.io/ns/bundle5:v5.0.0',
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert result is None
    assert mock_skopeo_inspect.call_count == 5


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_multiple_threads_processing_queue_string(mock_skopeo_inspect):
    """Test that multiple threads properly process bundle strings from the queue."""
    bundles = [
        'quay.io/ns/bundle1:v1.0.0',
        'quay.io/ns/bundle2:v2.0.0',
    ]
    mock_skopeo_inspect.return_value = None

    result = validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert result is None
    # Both bundles should be validated
    assert mock_skopeo_inspect.call_count == 2
    # Verify all bundles were processed
    call_args = [call[0][0] for call in mock_skopeo_inspect.call_args_list]
    assert 'docker://quay.io/ns/bundle1:v1.0.0' in call_args
    assert 'docker://quay.io/ns/bundle2:v2.0.0' in call_args


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_validate_bundles_in_parallel_one_bundle_fails_others_succeed_string(
    mock_skopeo_inspect, mock_log
):
    """Test that when one bundle string fails, the error is logged and raised."""
    bundles = [
        'quay.io/ns/bundle1:v1.0.0',
        'quay.io/ns/bundle2:v2.0.0',
    ]
    # First bundle succeeds, second fails
    mock_skopeo_inspect.side_effect = [None, IIBError('Bundle not found')]

    with pytest.raises(IIBError, match='Error validating bundle'):
        validate_bundles_in_parallel(bundles, threads=2, wait=True)

    assert mock_skopeo_inspect.call_count >= 1
    # Error should be logged in the thread
    assert mock_log.error.called


@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_wait_for_bundle_validation_threads_success_string(mock_skopeo_inspect):
    """Test wait_for_bundle_validation_threads with successful validation for string bundles."""
    from iib.workers.tasks.containerized_utils import ValidateBundlesThread
    import queue

    bundles_queue = queue.Queue()
    bundles_queue.put('quay.io/ns/bundle1:v1.0.0')
    mock_skopeo_inspect.return_value = None

    thread = ValidateBundlesThread(bundles_queue)
    thread.start()

    # Wait for the thread using the function
    wait_for_bundle_validation_threads([thread])

    mock_skopeo_inspect.assert_called_once_with(
        'docker://quay.io/ns/bundle1:v1.0.0', '--raw', return_json=False
    )
    assert thread.exception is None


@patch('iib.workers.tasks.containerized_utils.log')
@patch('iib.workers.tasks.containerized_utils.skopeo_inspect')
def test_wait_for_bundle_validation_threads_failure_raises_error_string(
    mock_skopeo_inspect, mock_log
):
    """Ensure it raises IIBError when string bundle validation fails."""
    from iib.workers.tasks.containerized_utils import ValidateBundlesThread
    import queue

    bundles_queue = queue.Queue()
    bundles_queue.put('quay.io/ns/bundle1:v1.0.0')
    error = IIBError('Bundle not found')
    mock_skopeo_inspect.side_effect = error

    thread = ValidateBundlesThread(bundles_queue)
    thread.start()

    with pytest.raises(IIBError, match='Error validating bundle quay.io/ns/bundle1:v1.0.0'):
        wait_for_bundle_validation_threads([thread])

    assert mock_skopeo_inspect.called
    assert thread.exception == error
    assert thread.bundle == 'quay.io/ns/bundle1:v1.0.0'
    mock_log.error.assert_called()


# Tests for extract_files_from_image_non_privileged (backed by 'oc image extract')
def _parse_oc_extract_path(cmd):
    """Return (src, dst, is_dir_form) parsed from an 'oc image extract' argv."""
    assert cmd[:4] == ['oc', 'image', 'extract', '--confirm']
    path_arg = next(a for a in cmd if a.startswith('--path=')).removeprefix('--path=')
    src, dst = path_arg.rsplit(':', 1)
    if src.endswith('/*'):
        return src[: -len('/*')], dst, True
    return src, dst, False


@patch('iib.workers.tasks.containerized_utils.run_cmd')
def test_extract_files_from_image_non_privileged_success_directory(mock_run_cmd, tmpdir):
    """A directory is extracted via the '<dir>/*' glob form into dest_path."""

    def fake_oc(cmd, *args, **kwargs):
        src, dst, is_dir = _parse_oc_extract_path(cmd)
        if is_dir and src == '/manifests':
            # oc unpacks the directory's children into dst.
            os.makedirs(dst, exist_ok=True)
            with open(os.path.join(dst, 'test_manifest.yaml'), 'w') as f:
                f.write('test: data')

    mock_run_cmd.side_effect = fake_oc
    dest_dir = tmpdir.join('dest')

    extract_files_from_image_non_privileged('quay.io/ns/test:v1', '/manifests', str(dest_dir))

    extracted = dest_dir.join('test_manifest.yaml')
    assert extracted.check(file=True)
    assert extracted.read() == 'test: data'
    # Directory form is tried first and is sufficient (single oc invocation).
    mock_run_cmd.assert_called_once()
    src, _, is_dir = _parse_oc_extract_path(mock_run_cmd.call_args[0][0])
    assert (src, is_dir) == ('/manifests', True)


@patch('iib.workers.tasks.containerized_utils.run_cmd')
def test_extract_files_from_image_non_privileged_success_file(mock_run_cmd, tmpdir):
    """A single file is extracted via the no-glob form and copied to dest_path.

    dest_path may have a different basename than the source file (e.g. the hidden
    'do.not.edit.db' is copied to 'extracted_index.db').
    """

    def fake_oc(cmd, *args, **kwargs):
        src, dst, is_dir = _parse_oc_extract_path(cmd)
        # Directory form finds nothing for a file path; file form places the file
        # at <dst>/<basename>.
        if not is_dir and src == '/var/lib/iib/_hidden/do.not.edit.db':
            os.makedirs(dst, exist_ok=True)
            with open(os.path.join(dst, 'do.not.edit.db'), 'wb') as f:
                f.write(b'SQLite format 3\x00')

    mock_run_cmd.side_effect = fake_oc
    dest_file = tmpdir.join('extracted_index.db')

    extract_files_from_image_non_privileged(
        'quay.io/ns/test:v1', '/var/lib/iib/_hidden/do.not.edit.db', str(dest_file)
    )

    assert dest_file.check(file=True)
    assert dest_file.read_binary() == b'SQLite format 3\x00'
    # Directory form first (empty), then file form.
    assert mock_run_cmd.call_count == 2
    forms = [_parse_oc_extract_path(c[0][0])[2] for c in mock_run_cmd.call_args_list]
    assert forms == [True, False]


@patch('iib.workers.tasks.containerized_utils.run_cmd')
def test_extract_files_from_image_non_privileged_path_not_found(mock_run_cmd, tmpdir):
    """When neither form extracts anything, FileNotFoundInImageError is raised.

    'oc image extract' unpacks only file entries, so an absent path and an empty
    directory both extract nothing and are indistinguishable at this layer.
    """
    # oc exits 0 and extracts nothing when the path is absent: run_cmd is a no-op.
    mock_run_cmd.return_value = ''

    with pytest.raises(FileNotFoundInImageError, match='Path /manifests not found in image'):
        extract_files_from_image_non_privileged(
            'quay.io/ns/test:v1', '/manifests', str(tmpdir.join('dest'))
        )
    assert mock_run_cmd.call_count == 2


@patch('iib.workers.tasks.containerized_utils.run_cmd')
def test_extract_files_from_image_non_privileged_oc_failure(mock_run_cmd, tmpdir):
    """A failure from 'oc image extract' propagates as IIBError."""
    mock_run_cmd.side_effect = IIBError('Failed to extract /manifests from image')

    with pytest.raises(IIBError, match='Failed to extract /manifests from image'):
        extract_files_from_image_non_privileged(
            'quay.io/ns/test:v1', '/manifests', str(tmpdir.join('dest'))
        )


@patch('iib.workers.tasks.containerized_utils.run_cmd')
def test_extract_files_from_image_non_privileged_relative_src_rejected(mock_run_cmd, tmpdir):
    """A non-absolute src_path is rejected before invoking oc."""
    with pytest.raises(IIBError, match='must be an absolute image path'):
        extract_files_from_image_non_privileged(
            'quay.io/ns/test:v1', 'manifests', str(tmpdir.join('dest'))
        )
    mock_run_cmd.assert_not_called()


@patch('iib.workers.tasks.containerized_utils.run_cmd')
def test_extract_files_from_image_non_privileged_root_src_rejected(mock_run_cmd, tmpdir):
    """A src_path of '/' names no path under root and is rejected."""
    with pytest.raises(IIBError, match='must name a path under /'):
        extract_files_from_image_non_privileged('quay.io/ns/test:v1', '/', str(tmpdir.join('dest')))
    mock_run_cmd.assert_not_called()


@patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@patch('iib.workers.tasks.containerized_utils.create_mr')
@patch('iib.workers.tasks.containerized_utils.set_request_state')
@patch('iib.workers.tasks.containerized_utils.get_worker_config')
def test_git_commit_always_creates_mr_for_overwrite(
    mock_config, mock_set_state, mock_create_mr, mock_get_sha
):
    """Test that git_commit_and_create_mr always creates MR."""
    mock_config.return_value = type(
        'obj', (object,), {'get': lambda self, key: 'qe' if key == 'iib_environment_name' else None}
    )()
    mock_create_mr.return_value = {
        'mr_id': '123',
        'mr_url': 'https://gitlab.example.com/merge_requests/123',
        'source_branch': 'iib-qe-request-1-v4.14',
    }
    mock_get_sha.return_value = 'abc123'

    mr_details, sha = git_commit_and_create_mr(
        request_id=1,
        local_git_repo_path='/tmp/repo',
        index_git_repo='https://gitlab.example.com/project',
        branch='v4.14',
        commit_message='test',
    )

    assert mr_details is not None
    assert mr_details['mr_id'] == '123'
    mock_create_mr.assert_called_once_with(
        request_id=1,
        local_repo_path='/tmp/repo',
        repo_url='https://gitlab.example.com/project',
        branch='v4.14',
        commit_message='test',
        environment_name='qe',
    )


@patch('iib.workers.tasks.containerized_utils.close_mr')
@patch('iib.workers.tasks.containerized_utils.merge_mr')
def test_merge_mr_after_build_success(mock_merge_mr, mock_close_mr):
    """Test successful MR merge after build."""
    mock_merge_mr.return_value = 'merge_sha_123'
    mr_details = {'mr_id': '123', 'mr_url': 'https://example.com/mr/123'}

    result = merge_mr_after_build(mr_details, 'https://gitlab.example.com/project')

    assert result == 'merge_sha_123'
    mock_merge_mr.assert_called_once_with(mr_details, 'https://gitlab.example.com/project')
    mock_close_mr.assert_not_called()


@patch('iib.workers.tasks.containerized_utils.close_mr')
@patch('iib.workers.tasks.containerized_utils.merge_mr')
def test_merge_mr_after_build_failure_closes_mr(mock_merge_mr, mock_close_mr):
    """Test that merge failure closes the MR and raises IIBError."""
    mock_merge_mr.side_effect = IIBError("Failed to merge")
    mr_details = {'mr_id': '123', 'mr_url': 'https://example.com/mr/123'}

    with pytest.raises(IIBError, match="Failed to merge MR after successful build"):
        merge_mr_after_build(mr_details, 'https://gitlab.example.com/project')

    mock_close_mr.assert_called_once_with(mr_details, 'https://gitlab.example.com/project')


@mock.patch('iib.workers.tasks.containerized_utils._reject_escaping_symlinks')
@mock.patch('iib.workers.tasks.containerized_utils.extract_files_from_image_non_privileged')
@mock.patch('iib.workers.tasks.containerized_utils.get_image_label')
def test_extract_catalog_from_image(mock_label, mock_extract, mock_reject, tmp_path):
    image = 'registry.internal/iib-build:42@sha256:abc'
    mock_label.return_value = '/configs'
    result = extract_catalog_from_image(image, str(tmp_path))
    assert result == str(tmp_path / 'extracted_configs')
    mock_extract.assert_called_once_with(image, '/configs', result)
    mock_reject.assert_called_once_with(result, image, 'FBC configs directory')


@mock.patch('iib.workers.tasks.containerized_utils._reject_escaping_symlinks')
@mock.patch('iib.workers.tasks.containerized_utils.extract_files_from_image_non_privileged')
@mock.patch('iib.workers.tasks.containerized_utils.get_image_label')
def test_extract_catalog_from_image_accepts_declared_empty_catalog(
    mock_label, mock_extract, mock_reject, tmp_path
):
    mock_label.return_value = '/configs'
    mock_extract.side_effect = FileNotFoundInImageError('empty')
    result = extract_catalog_from_image('registry.internal/iib-build:42@sha256:abc', str(tmp_path))
    assert Path(result).is_dir()
    mock_reject.assert_called_once()


@mock.patch('iib.workers.tasks.containerized_utils.get_image_label')
def test_extract_catalog_from_image_rejects_non_fbc_image(mock_label, tmp_path):
    mock_label.return_value = None
    with pytest.raises(IIBError, match='does not contain a file-based catalog'):
        extract_catalog_from_image('registry/image@sha256:abc', str(tmp_path))


@patch(
    'iib.workers.tasks.containerized_utils.extract_catalog_from_image',
    return_value='/tmp/extracted-configs',
)
@patch('iib.workers.tasks.containerized_utils.extract_files_from_image_non_privileged')
def test_extract_catalog_and_db_prefers_hidden_db(mock_extract, mock_catalog, tmp_path):
    """When a hidden index.db exists, it is preferred over the labeled db."""
    configs_dir, index_db = extract_catalog_and_db_from_image(
        'quay.io/redhat/my-index:test', str(tmp_path)
    )

    assert configs_dir.endswith('configs')
    assert index_db.endswith('index.db')
    mock_catalog.assert_called_once_with('quay.io/redhat/my-index:test', str(tmp_path))
    # Only the hidden db is extracted here; the catalog helper owns config extraction.
    mock_extract.assert_called_once()


@patch(
    'iib.workers.tasks.containerized_utils.extract_catalog_from_image',
    return_value='/tmp/extracted-configs',
)
@patch('iib.workers.tasks.containerized_utils.extract_files_from_image_non_privileged')
def test_extract_catalog_and_db_raises_when_no_hidden_db(mock_extract, mock_catalog, tmp_path):
    """When the hidden db is absent, the request fails; there is no labeled-db or empty-db fallback.

    An image with no hidden index.db has not been onboarded to the containerized
    build flow, so the request must fail rather than degrade to a labeled db or a
    synthesised empty db.
    """
    mock_extract.side_effect = FileNotFoundInImageError('no hidden db')

    with pytest.raises(IIBError, match='No index.db found in image'):
        extract_catalog_and_db_from_image('quay.io/redhat/my-index:test', str(tmp_path))

    # The labeled database.v1 path is never read.
    mock_catalog.assert_called_once_with('quay.io/redhat/my-index:test', str(tmp_path))
    mock_extract.assert_called_once()


@patch(
    'iib.workers.tasks.containerized_utils.extract_catalog_from_image',
    return_value='/tmp/extracted-configs',
)
@patch('iib.workers.tasks.containerized_utils.extract_files_from_image_non_privileged')
def test_extract_catalog_and_db_propagates_real_extraction_error(
    mock_extract, mock_catalog, tmp_path
):
    """A genuine extraction failure (not a missing path) must propagate, not degrade.

    Only FileNotFoundInImageError signals an absent hidden db; a plain IIBError
    (registry/OCI/layer/tar failure) must not be silently swallowed as "no hidden
    db", which would build an image from an incomplete index.db.
    """
    mock_extract.side_effect = IIBError('registry unreachable')

    with pytest.raises(IIBError, match='registry unreachable'):
        extract_catalog_and_db_from_image('quay.io/redhat/my-index:test', str(tmp_path))


@pytest.mark.parametrize('digest,producer', [('0' * 64, 40), ('1' * 64, 41)])
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists', return_value=True)
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token', return_value=('n', 't'))
@mock.patch(
    'iib.workers.tasks.containerized_utils.resolve_git_url', return_value='https://gitlab/x.git'
)
def test_prepare_build_sources_normal(
    mock_url, mock_tok, mock_exists, mock_clone, mock_state, tmp_path, digest, producer
):
    (tmp_path / 'git' / 'v4.14' / 'configs').mkdir(parents=True)
    published = SimpleNamespace(
        git_commit='a' * 40,
        configs_tree='b' * 40,
        request_id=producer,
        index_db_path=str(tmp_path / digest / 'index.db'),
    )
    with (
        mock.patch.object(cu, 'read_published_index_db_artifact', return_value=published) as read,
        mock.patch.object(cu, 'verify_or_repair_catalog') as repair,
    ):
        src = cu.prepare_build_sources(
            request_id=1,
            from_index='quay.io/redhat/my-index:v4.14',
            from_index_resolved=f'quay.io/redhat/my-index@sha256:{digest}',
            temp_dir=str(tmp_path),
            ocp_version='v4.14',
            index_to_gitlab_push_map={'quay.io/redhat/my-index': 'https://gitlab/x.git'},
            overwrite_from_index=True,
        )
    read.assert_called_once_with(f'quay.io/redhat/my-index@sha256:{digest}', str(tmp_path))
    repair.assert_called_once()
    assert repair.call_args.kwargs['published'] == f'quay.io/redhat/my-index@sha256:{digest}'
    assert repair.call_args.kwargs['producer'] == str(producer)
    assert src.source_kind is cu.BuildSourceKind.STANDARD
    assert src.merge_allowed
    assert src.target_branch == 'v4.14'
    assert src.index_db_path == published.index_db_path


@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists', return_value=True)
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token', return_value=('n', 't'))
@mock.patch('iib.workers.tasks.containerized_utils.resolve_git_url', return_value='git')
def test_prepare_build_sources_stops_on_missing_published_binding(
    mock_url, mock_token, mock_exists, mock_clone, mock_state, tmp_path
):
    """An unverified baseline cannot cause Git repair or a build of B."""
    (tmp_path / 'git' / 'v4.14' / 'configs').mkdir(parents=True)
    with (
        mock.patch.object(
            cu, 'read_published_index_db_artifact', side_effect=IIBError('no verified binding')
        ),
        mock.patch.object(cu, 'verify_or_repair_catalog') as repair,
    ):
        with pytest.raises(IIBError, match='no verified binding'):
            cu.prepare_build_sources(
                request_id=2,
                from_index='quay.io/ns/index:v4.14',
                from_index_resolved='quay.io/ns/index@sha256:' + 'f' * 64,
                temp_dir=str(tmp_path),
                ocp_version='v4.14',
                index_to_gitlab_push_map={},
                overwrite_from_index=True,
            )
    repair.assert_not_called()


def test_build_sources_merge_policy():
    common = {
        'index_git_repo': 'https://gitlab.example/repo.git',
        'local_git_repo_path': '/tmp/git/v4.17',
        'localized_git_catalog_path': '/tmp/git/v4.17/configs',
        'index_db_path': None,
        'target_branch': 'v4.17',
    }
    assert cu.BuildSources(**common, source_kind=cu.BuildSourceKind.STANDARD).merge_allowed
    assert not cu.BuildSources(**common, source_kind=cu.BuildSourceKind.DIVERGENT).merge_allowed
    assert not cu.BuildSources(**common, source_kind=cu.BuildSourceKind.CHAINED).merge_allowed


@pytest.mark.parametrize(
    ('ancestor_from_index', 'branch_results', 'expected_branches'),
    (
        ('quay.io/ns/index:v4.17', (True,), ('v4.17',)),
        ('quay.io/ns/index:test', (False, True), ('test', 'v4.17')),
    ),
)
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.fetch_and_verify_request_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils.extract_catalog_from_image')
@mock.patch('iib.workers.tasks.containerized_utils.resolve_chained_build_source')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.containerized_utils.resolve_git_url')
def test_prepare_build_sources_chained_selects_ancestor_scaffolding(
    mock_resolve_git,
    mock_token,
    mock_branch_exists,
    mock_clone,
    mock_resolve_chain,
    mock_extract_catalog,
    mock_fetch_db,
    mock_set_state,
    ancestor_from_index,
    branch_results,
    expected_branches,
    tmp_path,
):
    chained = ChainedBuildSource(
        parent_request_id=42,
        parent_index_image='registry.internal/iib-build:42',
        parent_index_image_resolved='registry.internal/iib-build:42@sha256:abc',
        original_from_index=ancestor_from_index,
        ancestry=(42,),
    )
    mock_resolve_chain.return_value = chained
    mock_resolve_git.return_value = 'https://gitlab.example/repo.git'
    mock_token.return_value = ('token-name', 'token-value')
    if len(branch_results) == 1:
        mock_branch_exists.return_value = branch_results[0]
    else:
        mock_branch_exists.side_effect = branch_results

    clone_catalog = tmp_path / 'git' / 'v4.17' / 'configs'
    clone_catalog.mkdir(parents=True)
    (clone_catalog / 'stale.yaml').write_text('stale')
    parent_catalog = tmp_path / 'parent-configs'
    (parent_catalog / 'operator').mkdir(parents=True)
    (parent_catalog / 'operator' / 'catalog.json').write_text('{}')
    mock_extract_catalog.return_value = str(parent_catalog)
    mock_fetch_db.return_value = str(tmp_path / 'parent-index.db')

    result = cu.prepare_build_sources(
        request_id=99,
        from_index='registry.internal/iib-build:42',
        from_index_resolved='registry.internal/iib-build:42@sha256:abc',
        temp_dir=str(tmp_path),
        ocp_version='v4.17',
        index_to_gitlab_push_map={'quay.io/ns/index': 'https://gitlab.example/repo.git'},
        overwrite_from_index=False,
        overwrite_from_index_token=None,
    )

    assert result.source_kind is cu.BuildSourceKind.CHAINED
    assert result.target_branch == 'v4.17'
    assert result.index_db_path == str(tmp_path / 'parent-index.db')
    assert not (clone_catalog / 'stale.yaml').exists()
    assert (clone_catalog / 'operator' / 'catalog.json').is_file()
    mock_resolve_git.assert_called_once_with(
        from_index=chained.original_from_index,
        index_repo_map={'quay.io/ns/index': 'https://gitlab.example/repo.git'},
    )
    mock_extract_catalog.assert_called_once_with(chained.parent_index_image_resolved, str(tmp_path))
    mock_fetch_db.assert_called_once_with(chained.parent_index_image_resolved, 42, str(tmp_path))
    assert tuple(call.args[1] for call in mock_branch_exists.call_args_list) == expected_branches


@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token', return_value=('n', 't'))
@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists', return_value=False)
@mock.patch(
    'iib.workers.tasks.containerized_utils.resolve_git_url', return_value='https://gitlab/x.git'
)
def test_prepare_build_sources_divergent_rejects_overwrite(
    mock_url, mock_exists, mock_tok, mock_state, tmp_path
):
    with pytest.raises(IIBError, match='overwrite'):
        cu.prepare_build_sources(
            request_id=1,
            from_index='quay.io/redhat/my-index:test',
            from_index_resolved='quay.io/redhat/my-index@sha256:deadbeef',
            temp_dir=str(tmp_path),
            ocp_version='v4.14',
            index_to_gitlab_push_map={'quay.io/redhat/my-index': 'https://gitlab/x.git'},
            overwrite_from_index=True,
        )


@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.extract_catalog_and_db_from_image')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token', return_value=('n', 't'))
@mock.patch(
    'iib.workers.tasks.containerized_utils.resolve_git_url', return_value='https://gitlab/x.git'
)
def test_prepare_build_sources_divergent_extracts(
    mock_url, mock_tok, mock_clone, mock_extract, mock_state, tmp_path
):
    # tag branch missing, ocp branch present
    with mock.patch(
        'iib.workers.tasks.containerized_utils.remote_branch_exists',
        side_effect=[False, True],
    ):
        cfg = tmp_path / 'ex_configs'
        cfg.mkdir()
        (cfg / 'op').mkdir()
        mock_extract.return_value = (str(cfg), str(tmp_path / 'ex.db'))
        src = cu.prepare_build_sources(
            request_id=1,
            from_index='quay.io/redhat/my-index:test',
            from_index_resolved='quay.io/redhat/my-index@sha256:deadbeef',
            temp_dir=str(tmp_path),
            ocp_version='v4.14',
            index_to_gitlab_push_map={'quay.io/redhat/my-index': 'https://gitlab/x.git'},
            overwrite_from_index=False,
        )
    assert src.source_kind is cu.BuildSourceKind.DIVERGENT
    assert not src.merge_allowed
    assert src.target_branch == 'v4.14'
    assert src.index_db_path == str(tmp_path / 'ex.db')
    # Divergent extraction must read the resolved digest, not the mutable tag, so
    # the index.db matches the exact image the request resolved to.
    mock_extract.assert_called_once()
    assert mock_extract.call_args.args[0] == 'quay.io/redhat/my-index@sha256:deadbeef'


@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.extract_catalog_and_db_from_image')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token', return_value=('n', 't'))
@mock.patch(
    'iib.workers.tasks.containerized_utils.resolve_git_url', return_value='https://gitlab/x.git'
)
def test_prepare_build_sources_divergent_preserves_internal_symlinks(
    mock_url, mock_tok, mock_clone, mock_extract, mock_state, tmp_path
):
    # _reject_escaping_symlinks permits links that stay inside the extraction root, so
    # the copy into the git catalog must keep them as links rather than dereferencing
    # them into duplicate regular files in the commit.
    with mock.patch(
        'iib.workers.tasks.containerized_utils.remote_branch_exists',
        side_effect=[False, True],
    ):
        cfg = tmp_path / 'ex_configs'
        (cfg / 'op').mkdir(parents=True)
        (cfg / 'op' / 'catalog.json').write_text('{}')
        (cfg / 'op' / 'alias.json').symlink_to('catalog.json')
        mock_extract.return_value = (str(cfg), str(tmp_path / 'ex.db'))
        src = cu.prepare_build_sources(
            request_id=1,
            from_index='quay.io/redhat/my-index:test',
            from_index_resolved='quay.io/redhat/my-index@sha256:deadbeef',
            temp_dir=str(tmp_path),
            ocp_version='v4.14',
            index_to_gitlab_push_map={'quay.io/redhat/my-index': 'https://gitlab/x.git'},
            overwrite_from_index=False,
        )

    copied_alias = Path(src.localized_git_catalog_path) / 'op' / 'alias.json'
    assert copied_alias.is_symlink()
    assert os.readlink(copied_alias) == 'catalog.json'
