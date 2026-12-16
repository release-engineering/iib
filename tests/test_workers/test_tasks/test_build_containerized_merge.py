# SPDX-License-Identifier: GPL-3.0-or-later
import os
from types import SimpleNamespace
import pytest
from unittest import mock

from iib.exceptions import IIBError
from iib.workers.tasks import build_containerized_merge, containerized_utils
from iib.workers.tasks.utils import RequestConfigMerge

pytestmark = pytest.mark.usefixtures('mock_overwrite_registry')


@pytest.fixture(autouse=True)
def _mock_catalog_binding():
    """Read the target from a synthetic published binding in handler tests."""

    class AnyProducer:
        def __ne__(self, other):
            return False

    def published(image, base):
        return SimpleNamespace(
            git_commit='a' * 40,
            configs_tree='b' * 40,
            request_id=1,
            index_db_path=build_containerized_merge.fetch_and_verify_index_db_artifact(image, base),
        )

    with (
        mock.patch.object(
            build_containerized_merge, 'read_published_index_db_artifact', side_effect=published
        ),
        mock.patch.object(build_containerized_merge, 'verify_or_repair_catalog') as repair,
        mock.patch.object(containerized_utils, 'catalog_tree', return_value='b' * 40),
        mock.patch.object(containerized_utils, 'catalog_producer', return_value=AnyProducer()),
        mock.patch.object(containerized_utils, 'retain_catalog_revision'),
        mock.patch.object(containerized_utils, 'run_git_read'),
        mock.patch.object(containerized_utils, 'read_published_index_db_artifact'),
        mock.patch.object(containerized_utils, 'verify_existing_index_db_artifact'),
    ):
        yield repair


# Store original set before mocking
_original_set = set


def _mock_set_for_bundles(iterable=None):
    """Define a helper to handle set() calls on lists of dictionaries (bundles)."""
    if iterable is None:
        return _original_set()

    if not iterable:
        return _original_set()

    # Convert to list if needed
    if not isinstance(iterable, (list, tuple)):
        iterable = list(iterable)
    if len(iterable) > 0 and isinstance(iterable[0], dict):
        # For bundles (dicts), deduplicate based on bundlePath
        seen_paths = []
        result = []
        for item in iterable:
            bundle_path = item.get('bundlePath', str(item))
            if bundle_path not in seen_paths:
                seen_paths.append(bundle_path)
                result.append(item)

        # Return a set-like object that can be converted to list
        class SetLike:
            def __init__(self, items):
                self.items = items

            def __iter__(self):
                return iter(self.items)

            def __len__(self):
                return len(self.items)

        return SetLike(result)
    # For other types, use the real set
    return _original_set(iterable)


@pytest.fixture(autouse=True)
def mock_remove_deprecated_operators_from_git_catalog():
    with mock.patch(
        'iib.workers.tasks.build_containerized_merge.remove_deprecated_operators_from_git_catalog'
    ) as mock_remove:
        yield mock_remove


@pytest.mark.parametrize('target_tag', ['v4.15', 'v4.15-hotfix'])
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_success(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
    mock_merge_mr,
    _mock_catalog_binding,
    target_tag,
):
    """Test successful merge request with all operations."""
    # Setup
    request_id = 1
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = f'quay.io/namespace/target-index:{target_tag}'
    deprecation_list = ['bundle1:1.0', 'bundle2:2.0']
    binary_image = 'registry.io/binary:latest'
    overwrite_target_index_token = 'user:token'

    # Mock temp directory
    temp_dir = '/tmp/iib-1-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    # Mock prepare_request_for_build
    prebuild_info = {
        'arches': {'amd64', 's390x'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc123',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def456',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi789',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    # Mock OPM
    mock_opm.opm_version = 'v1.28.0'

    # Mock git repository setup
    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    # Mock index.db artifacts
    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    # Mock bundles
    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'},
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111', 'bundle2@sha256:222']
    target_bundles = [
        {'bundlePath': 'bundle3@sha256:333', 'csvName': 'bundle3-3.0', 'packageName': 'bundle3'},
        {'bundlePath': 'bundle4@sha256:444', 'csvName': 'bundle4-4.0', 'packageName': 'bundle4'},
    ]
    target_bundles_pull_spec = ['bundle3@sha256:333', 'bundle4@sha256:444']
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    # Mock missing bundles
    missing_bundles = [
        {'bundlePath': 'bundle3@sha256:333', 'csvName': 'bundle3-3.0', 'packageName': 'bundle3'},
    ]
    invalid_bundles = []
    mock_gmbfts.return_value = (missing_bundles, invalid_bundles)

    # Mock deprecation bundles
    mock_gbfdl.return_value = ['bundle1:1.0']
    mock_gblv.return_value = ['bundle1:1.0']

    # Mock FBC migration
    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    # Mock bundles in DB
    bundles_in_db = [
        {'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle3@sha256:333', 'packageName': 'bundle3'},
    ]
    mock_glb.return_value = bundles_in_db

    # Mock file system operations
    mock_exists.return_value = True

    # Mock git commit
    mr_details = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/repo/-/merge_requests/1',
        'source_branch': f'iib-request-1-{target_tag}',
    }
    last_commit_sha = 'abc123commit'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    # Mock Konflux pipeline
    image_url = 'quay.io/konflux/built-image@sha256:xyz789'
    mock_mpaei.return_value = image_url

    # Mock image replication
    output_pull_specs = ['quay.io/iib/iib-build:1']
    mock_ritd.return_value = output_pull_specs

    # Mock index.db push
    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=deprecation_list,
        request_id=request_id,
        binary_image=binary_image,
        target_index=target_index,
        overwrite_target_index=True,
        overwrite_target_index_token=overwrite_target_index_token,
        distribution_scope='prod',
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify prepare_request_for_build was called
    mock_prfb.assert_called_once_with(
        request_id,
        RequestConfigMerge(
            _binary_image=binary_image,
            overwrite_target_index_token=overwrite_target_index_token,
            source_from_index=source_from_index,
            target_index=target_index,
            distribution_scope='prod',
            binary_image_config=None,
        ),
    )

    # Verify OPM version was set with effective_index_image_resolved (target when provided)
    mock_opm.set_opm_version.assert_called_once_with(prebuild_info['target_index_resolved'])

    # Verify git repository was prepared with effective values
    mock_pgrfb.assert_called_once()
    pgrfb_kwargs = mock_pgrfb.call_args[1]
    assert pgrfb_kwargs['from_index'] == target_index
    assert pgrfb_kwargs['branch'] == target_tag
    _mock_catalog_binding.assert_called_once()
    assert _mock_catalog_binding.call_args.kwargs['branch'] == target_tag

    # Verify index.db artifacts were fetched
    assert mock_favida.call_count == 2

    # Verify bundles were retrieved
    assert mock_gpb.call_count == 2

    # Verify bundles were validated
    mock_vbip.assert_called_once()
    # Verify it was called with List[str] format (pullspec strings)
    call_args = mock_vbip.call_args
    bundles_arg = call_args[0][0] if call_args[0] else call_args[1]['bundles']
    assert isinstance(bundles_arg, list)
    # All items should be strings (pullspecs), not BundleImage dicts
    assert all(isinstance(b, str) for b in bundles_arg)
    # Verify expected bundles are in the list
    expected_bundles = set(source_bundles_pull_spec + target_bundles_pull_spec)
    assert set(bundles_arg) == expected_bundles

    # Verify missing bundles were identified with effective ocp_version
    mock_gmbfts.assert_called_once()
    gmbfts_kwargs = mock_gmbfts.call_args[1]
    assert gmbfts_kwargs['request_id'] == request_id
    assert gmbfts_kwargs['ignore_bundle_ocp_version'] is False
    assert gmbfts_kwargs['ocp_version'] == prebuild_info['target_ocp_version']

    # Verify missing bundles were added
    mock_ora.assert_called_once()

    # Verify deprecation was processed
    mock_dbd.assert_called_once()

    # Verify FBC migration
    mock_om.assert_called_once()

    # Verify catalog merge
    mock_mcd.assert_called_once()

    # Verify FBC validation
    mock_ov.assert_called_once()

    # Verify build metadata was written with effective ocp_version
    mock_wbm.assert_called_once()
    wbm_args = mock_wbm.call_args[0]
    assert wbm_args[2] == prebuild_info['target_ocp_version']

    # Verify git commit/push
    mock_gccmop.assert_called_once()
    assert mock_gccmop.call_args.kwargs['branch'] == target_tag

    # Verify MR merge for overwrite flow
    mock_merge_mr.assert_called_once_with(mr_details, index_git_repo)

    # Verify pipeline monitoring
    mock_mpaei.assert_called_once()

    # Verify image replication
    mock_ritd.assert_called_once()

    mock_uiips.assert_not_called()

    # Verify index.db push with effective from_index
    mock_pida.assert_called_once()
    pida_kwargs = mock_pida.call_args[1]
    assert pida_kwargs['from_index'] == target_index

    # Verify final state
    final_call = mock_srs.call_args_list[-1]
    assert final_call[0][0] == request_id
    assert final_call[0][1] == 'complete'
    assert 'successfully merged' in final_call[0][2]

    # Verify reset_docker_config was called
    assert mock_rdc.call_count >= 1


@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_success_with_deprecations(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
    mock_merge_mr,
    mock_remove_deprecated_operators_from_git_catalog,
):
    """Test successful merge request with deprecations executed correctly."""
    # Setup
    request_id = 9
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'
    deprecation_list = ['bundle1:1.0', 'bundle2:2.0']
    binary_image = 'registry.io/binary:latest'
    overwrite_target_index_token = 'user:token'

    # Mock temp directory
    temp_dir = '/tmp/iib-9-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    # Mock prepare_request_for_build
    prebuild_info = {
        'arches': {'amd64', 's390x'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc123',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def456',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi789',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    # Mock OPM
    mock_opm.opm_version = 'v1.28.0'

    # Mock git repository setup
    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    # Mock index.db artifacts
    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    # Mock bundles
    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'},
        {'bundlePath': 'bundle3@sha256:333', 'csvName': 'bundle3-3.0', 'packageName': 'bundle3'},
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111', 'bundle2@sha256:222', 'bundle3@sha256:333']
    target_bundles = [
        {'bundlePath': 'bundle4@sha256:444', 'csvName': 'bundle4-4.0', 'packageName': 'bundle4'},
    ]
    target_bundles_pull_spec = ['bundle4@sha256:444']
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    # Mock missing bundles
    missing_bundles = [
        {'bundlePath': 'bundle4@sha256:444', 'csvName': 'bundle4-4.0', 'packageName': 'bundle4'},
    ]
    invalid_bundles = []
    mock_gmbfts.return_value = (missing_bundles, invalid_bundles)

    # Mock deprecation bundles - these should be found from the deprecation_list
    deprecation_bundles_from_list = ['bundle1@sha256:111', 'bundle2@sha256:222']
    deprecation_bundles_latest = ['bundle1@sha256:111', 'bundle2@sha256:222']
    mock_gbfdl.return_value = deprecation_bundles_from_list
    mock_gblv.return_value = deprecation_bundles_latest

    # Mock FBC migration
    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    # Mock bundles in DB
    bundles_in_db = [
        {'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'packageName': 'bundle2'},
        {'bundlePath': 'bundle3@sha256:333', 'packageName': 'bundle3'},
        {'bundlePath': 'bundle4@sha256:444', 'packageName': 'bundle4'},
    ]
    mock_glb.return_value = bundles_in_db

    # Mock file system operations
    mock_exists.return_value = True

    # Mock git commit
    mr_details = {
        'mr_id': '9',
        'mr_url': 'https://gitlab.com/repo/-/merge_requests/9',
        'source_branch': 'iib-request-9-v4.15',
    }
    last_commit_sha = 'abc123commit'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    # Mock Konflux pipeline
    image_url = 'quay.io/konflux/built-image@sha256:xyz789'
    mock_mpaei.return_value = image_url

    # Mock image replication
    output_pull_specs = ['quay.io/iib/iib-build:9']
    mock_ritd.return_value = output_pull_specs

    # Mock index.db push
    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=deprecation_list,
        request_id=request_id,
        binary_image=binary_image,
        target_index=target_index,
        overwrite_target_index=True,
        overwrite_target_index_token=overwrite_target_index_token,
        distribution_scope='prod',
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify prepare_request_for_build was called
    mock_prfb.assert_called_once_with(
        request_id,
        RequestConfigMerge(
            _binary_image=binary_image,
            overwrite_target_index_token=overwrite_target_index_token,
            source_from_index=source_from_index,
            target_index=target_index,
            distribution_scope='prod',
            binary_image_config=None,
        ),
    )

    # Verify OPM version was set with effective_index_image_resolved (target when provided)
    mock_opm.set_opm_version.assert_called_once_with(prebuild_info['target_index_resolved'])

    # Verify git repository was prepared
    mock_pgrfb.assert_called_once()

    # Verify index.db artifacts were fetched
    assert mock_favida.call_count == 2

    # Verify bundles were retrieved
    assert mock_gpb.call_count == 2

    # Verify bundles were validated
    mock_vbip.assert_called_once()
    # Verify it was called with List[str] format (pullspec strings)
    call_args = mock_vbip.call_args
    bundles_arg = call_args[0][0] if call_args[0] else call_args[1]['bundles']
    assert isinstance(bundles_arg, list)
    # All items should be strings (pullspecs), not BundleImage dicts
    assert all(isinstance(b, str) for b in bundles_arg)
    # Verify expected bundles are in the list
    expected_bundles = set(source_bundles_pull_spec + target_bundles_pull_spec)
    assert set(bundles_arg) == expected_bundles

    # Verify missing bundles were identified
    mock_gmbfts.assert_called_once()

    # Verify missing bundles were added
    mock_ora.assert_called_once()

    # Verify deprecation processing was executed
    # 1. get_bundles_from_deprecation_list should be called with
    # intermediate_bundles and deprecation_list
    mock_gbfdl.assert_called_once()
    gbfdl_call_args = mock_gbfdl.call_args
    assert deprecation_list == gbfdl_call_args[0][1]
    # Verify intermediate_bundles includes missing bundles + source bundles
    intermediate_bundles = gbfdl_call_args[0][0]
    assert 'bundle4@sha256:444' in intermediate_bundles  # missing bundle
    assert 'bundle1@sha256:111' in intermediate_bundles  # source bundle

    # 2. get_bundles_latest_version should be called with deprecation bundles and all bundles
    mock_gblv.assert_called_once()
    gblv_call_args = mock_gblv.call_args
    assert deprecation_bundles_from_list == gblv_call_args[0][0]
    all_bundles = gblv_call_args[0][1]
    # Verify all_bundles includes both source and target bundles
    assert len(all_bundles) == len(source_bundles) + len(target_bundles)

    # 3. deprecate_bundles_db should be called with the latest deprecation bundles
    mock_dbd.assert_called_once()
    dbd_call_args = mock_dbd.call_args
    assert dbd_call_args[1]['base_dir'] == temp_dir
    assert dbd_call_args[1]['index_db_file'] == source_index_db_path
    assert dbd_call_args[1]['bundles'] == deprecation_bundles_latest
    # Verify the deprecation bundles match what was expected
    assert 'bundle1@sha256:111' in dbd_call_args[1]['bundles']
    assert 'bundle2@sha256:222' in dbd_call_args[1]['bundles']

    # Verify deprecated operator directories were removed from Git catalog before merge
    mock_remove_deprecated_operators_from_git_catalog.assert_called_once_with(
        localized_git_catalog_path, deprecation_bundles_latest
    )

    # Verify FBC migration
    mock_om.assert_called_once()

    # Verify catalog merge
    mock_mcd.assert_called_once()

    # Verify FBC validation
    mock_ov.assert_called_once()

    # Verify build metadata was written
    mock_wbm.assert_called_once()

    # Verify git commit/push
    mock_gccmop.assert_called_once()

    # Verify MR merge for overwrite flow
    mock_merge_mr.assert_called_once_with(mr_details, index_git_repo)

    # Verify pipeline monitoring
    mock_mpaei.assert_called_once()

    # Verify image replication
    mock_ritd.assert_called_once()

    # Verify index.db push
    mock_pida.assert_called_once()

    # Verify final state - operation completed successfully
    final_call = mock_srs.call_args_list[-1]
    assert final_call[0][0] == request_id
    assert final_call[0][1] == 'complete'
    assert 'successfully merged' in final_call[0][2]

    # Verify reset_docker_config was called
    assert mock_rdc.call_count >= 1


def _run_minimal_merge_handler(
    mock_tempdir,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_gmbfts,
    mock_gbfdl,
    mock_gblv,
    mock_om,
    mock_glb,
    mock_exists,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_pida,
    temp_dir,
    deprecation_list,
    invalid_bundles=None,
):
    """Run merge handler with minimal mocks for focused deprecation tests."""
    request_id = 10
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'
    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')

    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {'user': 'test-user'}
    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc123',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def456',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi789',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_opm.opm_version = 'v1.48.0'
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'},
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111']
    target_bundles = []
    target_bundles_pull_spec = []
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]
    mock_gmbfts.return_value = ([], invalid_bundles or [])
    mock_gblv.side_effect = lambda bundles, all_bundles: bundles
    mock_om.return_value = (os.path.join(temp_dir, 'fbc_catalog'), None)
    mock_glb.return_value = [
        {'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'},
    ]
    mock_exists.return_value = True
    mr_details = {
        'mr_id': str(request_id),
        'mr_url': f'https://gitlab.com/repo/-/merge_requests/{request_id}',
        'source_branch': f'iib-request-{request_id}-v4.15',
    }
    mock_gccmop.return_value = (mr_details, 'abc123commit')
    mock_mpaei.return_value = 'quay.io/konflux/built-image@sha256:xyz789'
    mock_ritd.return_value = ['quay.io/iib/iib-build:10']
    mock_pida.return_value = 'sha256:original123'

    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=deprecation_list,
        request_id=request_id,
        binary_image='registry.io/binary:latest',
        target_index=target_index,
        overwrite_target_index=True,
        overwrite_target_index_token='user:token',
    )
    return localized_git_catalog_path


@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_deduplicates_deprecation_bundles(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
    mock_merge_mr,
    mock_remove_deprecated_operators_from_git_catalog,
):
    """Duplicate bundles from deprecation_list and invalid_bundles are deduplicated."""
    duplicate_bundle = 'bundle1@sha256:111'
    mock_gbfdl.return_value = [duplicate_bundle]
    invalid_bundles = [
        {'bundlePath': duplicate_bundle, 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'},
    ]

    _run_minimal_merge_handler(
        mock_tempdir,
        mock_get_request,
        mock_prfb,
        mock_opm,
        mock_pgrfb,
        mock_favida,
        mock_gpb,
        mock_gmbfts,
        mock_gbfdl,
        mock_gblv,
        mock_om,
        mock_glb,
        mock_exists,
        mock_gccmop,
        mock_mpaei,
        mock_ritd,
        mock_pida,
        temp_dir='/tmp/iib-10-dedup',
        deprecation_list=['bundle1:1.0'],
        invalid_bundles=invalid_bundles,
    )

    mock_gblv.assert_called_once()
    assert mock_gblv.call_args[0][0] == [duplicate_bundle]
    mock_dbd.assert_called_once()
    assert mock_dbd.call_args[1]['bundles'] == [duplicate_bundle]


@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_skips_git_cleanup_without_deprecation_bundles(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
    mock_merge_mr,
    mock_remove_deprecated_operators_from_git_catalog,
):
    """Git catalog cleanup is skipped when no bundles were deprecated in index.db."""
    mock_gbfdl.return_value = []

    _run_minimal_merge_handler(
        mock_tempdir,
        mock_get_request,
        mock_prfb,
        mock_opm,
        mock_pgrfb,
        mock_favida,
        mock_gpb,
        mock_gmbfts,
        mock_gbfdl,
        mock_gblv,
        mock_om,
        mock_glb,
        mock_exists,
        mock_gccmop,
        mock_mpaei,
        mock_ritd,
        mock_pida,
        temp_dir='/tmp/iib-10-no-deprecation',
        deprecation_list=[],
    )

    mock_remove_deprecated_operators_from_git_catalog.assert_not_called()
    mock_dbd.assert_not_called()
    mock_gblv.assert_not_called()


@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_git_cleanup_without_db_deprecation_match(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
    mock_merge_mr,
    mock_remove_deprecated_operators_from_git_catalog,
):
    """Git cleanup is skipped when deprecation_list matches no bundles in the index."""
    mock_gbfdl.return_value = []

    _run_minimal_merge_handler(
        mock_tempdir,
        mock_get_request,
        mock_prfb,
        mock_opm,
        mock_pgrfb,
        mock_favida,
        mock_gpb,
        mock_gmbfts,
        mock_gbfdl,
        mock_gblv,
        mock_om,
        mock_glb,
        mock_exists,
        mock_gccmop,
        mock_mpaei,
        mock_ritd,
        mock_pida,
        temp_dir='/tmp/iib-10-git-only',
        deprecation_list=['bundle1:1.0'],
    )

    mock_dbd.assert_not_called()
    mock_gblv.assert_not_called()
    mock_remove_deprecated_operators_from_git_catalog.assert_not_called()


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_with_mr(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
):
    """Test merge request that creates and closes MR."""
    request_id = 2
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'

    temp_dir = '/tmp/iib-2-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'}
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111']
    target_bundles = [
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'}
    ]
    target_bundles_pull_spec = ['bundle2@sha256:222']
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    missing_bundles = [
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'}
    ]
    mock_gmbfts.return_value = (missing_bundles, [])

    mock_gbfdl.return_value = []
    bundles_in_db = [{'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'}]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    # Mock MR creation
    mr_details = {'mr_url': 'https://gitlab.com/repo/-/merge_requests/1', 'mr_id': 1}
    last_commit_sha = 'commit_sha_123'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    image_url = 'quay.io/konflux/image@sha256:built'
    mock_mpaei.return_value = image_url

    output_pull_specs = ['quay.io/iib/iib-build:2']
    mock_ritd.return_value = output_pull_specs

    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test without overwrite_target_index_token (creates MR)
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=[],
        request_id=request_id,
        target_index=target_index,
        overwrite_target_index=False,
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify MR was created
    commit_msg = mock_gccmop.call_args[1]['commit_message']
    assert f'IIB: Merge operators for request {request_id}' in commit_msg

    # Verify completion
    final_call = mock_srs.call_args_list[-1]
    assert final_call[0][1] == 'complete'


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_no_missing_bundles(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
):
    """Test merge request when no bundles are missing."""
    request_id = 3
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'

    temp_dir = '/tmp/iib-3-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'}
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111']
    target_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'}
    ]
    target_bundles_pull_spec = ['bundle1@sha256:111']
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    # No missing bundles
    mock_gmbfts.return_value = ([], [])

    mock_gbfdl.return_value = []
    bundles_in_db = [{'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'}]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    mr_details = None
    last_commit_sha = 'commit_sha'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    image_url = 'quay.io/konflux/image@sha256:built'
    mock_mpaei.return_value = image_url

    output_pull_specs = ['quay.io/iib/iib-build:3']
    mock_ritd.return_value = output_pull_specs

    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=[],
        request_id=request_id,
        target_index=target_index,
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify _opm_registry_add was called with empty list
    mock_ora.assert_called_once()
    assert mock_ora.call_args[0][2] == []


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_with_deprecation(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
):
    """Test merge request with deprecation list."""
    request_id = 4
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'
    deprecation_list = ['bundle1:1.0', 'bundle2:2.0']

    temp_dir = '/tmp/iib-4-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'},
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111', 'bundle2@sha256:222']
    target_bundles = []
    target_bundles_pull_spec = []
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    mock_gmbfts.return_value = ([], [])

    # Mock deprecation bundles
    mock_gbfdl.return_value = ['bundle1@sha256:111', 'bundle2@sha256:222']
    mock_gblv.return_value = ['bundle1@sha256:111', 'bundle2@sha256:222']

    bundles_in_db = [
        {'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'packageName': 'bundle2'},
    ]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    mr_details = None
    last_commit_sha = 'commit_sha'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    image_url = 'quay.io/konflux/image@sha256:built'
    mock_mpaei.return_value = image_url

    output_pull_specs = ['quay.io/iib/iib-build:4']
    mock_ritd.return_value = output_pull_specs

    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=deprecation_list,
        request_id=request_id,
        target_index=target_index,
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify deprecation was processed
    mock_gbfdl.assert_called_once()
    mock_gblv.assert_called_once()
    mock_dbd.assert_called_once()


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_pipeline_failure(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_cof,
    mock_rdc,
):
    """Test that pipeline failure triggers cleanup."""
    request_id = 5
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'

    temp_dir = '/tmp/iib-5-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'}
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111']
    target_bundles = []
    target_bundles_pull_spec = []
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    mock_gmbfts.return_value = ([], [])

    mock_gbfdl.return_value = []
    bundles_in_db = [{'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'}]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    mr_details = None
    last_commit_sha = 'commit_sha'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    # Mock pipeline to raise error
    mock_mpaei.side_effect = IIBError('Pipeline not found')

    # Test
    with pytest.raises(IIBError, match='Failed to merge operators'):
        build_containerized_merge.handle_containerized_merge_request(
            source_from_index=source_from_index,
            deprecation_list=[],
            request_id=request_id,
            target_index=target_index,
            index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
        )

    # Verify cleanup was called
    mock_cof.assert_called_once()
    cleanup_call = mock_cof.call_args
    assert cleanup_call[1]['request_id'] == request_id
    assert 'Pipeline not found' in cleanup_call[1]['reason']


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_missing_output_pull_spec(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_cof,
    mock_rdc,
):
    """Test error when output_pull_spec is not set."""
    request_id = 6
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'

    temp_dir = '/tmp/iib-6-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'}
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111']
    target_bundles = []
    target_bundles_pull_spec = []
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    mock_gmbfts.return_value = ([], [])

    mock_gbfdl.return_value = []
    bundles_in_db = [{'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'}]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    mr_details = None
    last_commit_sha = 'commit_sha'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    image_url = 'quay.io/konflux/image@sha256:built'
    mock_mpaei.return_value = image_url

    # Mock replicate_image_to_tagged_destinations to return empty list
    mock_ritd.return_value = []

    # Test
    with pytest.raises(IIBError, match='list index out of range'):
        build_containerized_merge.handle_containerized_merge_request(
            source_from_index=source_from_index,
            deprecation_list=[],
            request_id=request_id,
            target_index=target_index,
            index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
        )

    # Verify cleanup was called
    mock_cof.assert_called_once()


@pytest.mark.parametrize(
    'build_tags, expected_tag_count',
    [
        (None, 1),  # Only request_id
        (['latest'], 2),  # request_id + latest
        (['latest', 'v4.14'], 3),  # request_id + latest + v4.14
    ],
)
@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_with_build_tags(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
    build_tags,
    expected_tag_count,
):
    """Test that build_tags parameter results in correct number of image replications."""
    request_id = 7
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'

    temp_dir = '/tmp/iib-7-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'}
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111']
    target_bundles = []
    target_bundles_pull_spec = []
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    mock_gmbfts.return_value = ([], [])

    mock_gbfdl.return_value = []
    bundles_in_db = [{'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'}]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    mr_details = None
    last_commit_sha = 'commit_sha'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    image_url = 'quay.io/konflux/image@sha256:built'
    mock_mpaei.return_value = image_url

    # Mock replicate_image_to_tagged_destinations to return list with expected count
    output_pull_specs = ['quay.io/iib/iib-build:7']
    mock_ritd.return_value = output_pull_specs

    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=[],
        request_id=request_id,
        target_index=target_index,
        build_tags=build_tags,
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify replicate_image_to_tagged_destinations was called with build_tags
    mock_ritd.assert_called_once()
    assert mock_ritd.call_args[1]['build_tags'] == build_tags


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_with_invalid_bundles(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
):
    """Test merge request with invalid bundles (OCP version mismatch)."""
    request_id = 8
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = 'quay.io/namespace/target-index:v4.15'

    temp_dir = '/tmp/iib-8-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': 'quay.io/namespace/target-index@sha256:ghi',
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    target_index_db_path = os.path.join(temp_dir, 'target_index.db')
    mock_favida.side_effect = [source_index_db_path, target_index_db_path]

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'}
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111']
    target_bundles = [
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'},
    ]
    target_bundles_pull_spec = ['bundle2@sha256:222']
    mock_gpb.side_effect = [
        (source_bundles, source_bundles_pull_spec),
        (target_bundles, target_bundles_pull_spec),
    ]

    # Mock invalid bundles (OCP version mismatch)
    invalid_bundles = [
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'},
    ]
    mock_gmbfts.return_value = ([], invalid_bundles)

    # Invalid bundles should be added to deprecation list
    mock_gbfdl.return_value = ['bundle2@sha256:222']
    mock_gblv.return_value = ['bundle2@sha256:222']

    bundles_in_db = [
        {'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'packageName': 'bundle2'},
    ]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    mr_details = None
    last_commit_sha = 'commit_sha'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    image_url = 'quay.io/konflux/image@sha256:built'
    mock_mpaei.return_value = image_url

    output_pull_specs = ['quay.io/iib/iib-build:8']
    mock_ritd.return_value = output_pull_specs

    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=[],
        request_id=request_id,
        target_index=target_index,
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify invalid bundles were added to deprecation list
    mock_gbfdl.assert_called_once()
    # Verify deprecation was called with invalid bundles
    mock_dbd.assert_called_once()
    deprecation_bundles = mock_dbd.call_args[1]['bundles']
    assert 'bundle2@sha256:222' in deprecation_bundles


@mock.patch('iib.workers.tasks.build_merge_index_image.get_worker_config')
@mock.patch('iib.workers.tasks.build_merge_index_image.get_request')
@mock.patch('iib.workers.tasks.build_merge_index_image.get_image_label')
@mock.patch('iib.workers.tasks.build_merge_index_image.is_image_fbc')
def test_get_missing_bundles_user_in_allow_list(
    mock_iifbc,
    mock_gil,
    mock_gr,
    mock_gwc,
):
    """Test get_missing_bundles_from_target_to_source with user in allow list.

    When ignore_bundle_ocp_version=True and user is in iib_no_ocp_label_allow_list,
    bundles without OCP version label should NOT be reported as invalid.
    """
    source_bundles = [
        {
            'bundlePath': 'quay.io/bundle1@sha256:111',
            'csvName': 'bundle1-1.0',
            'packageName': 'bundle1',
        },
    ]
    target_bundles = [
        {
            'bundlePath': 'quay.io/bundle1@sha256:111',
            'csvName': 'bundle1-1.0',
            'packageName': 'bundle1',
        },
        {
            'bundlePath': 'quay.io/bundle2@sha256:222',
            'csvName': 'bundle2-2.0',
            'packageName': 'bundle2',
        },
    ]

    mock_gwc.return_value = {'iib_no_ocp_label_allow_list': ['random_user', 'allowed_user']}
    mock_gr.return_value = {'user': 'allowed_user'}
    # bundle2 (missing) has empty label, bundle1 (source) has valid label
    mock_gil.side_effect = ['', '=v4.6']
    mock_iifbc.return_value = False

    from iib.workers.tasks.build_merge_index_image import get_missing_bundles_from_target_to_source

    missing_bundles, invalid_bundles = get_missing_bundles_from_target_to_source(
        source_index_bundles=source_bundles,
        target_index_bundles=target_bundles,
        source_from_index='quay.io/source-index:v4.6',
        ocp_version='4.6',
        request_id=1,
        target_index='quay.io/target-index:v4.6',
        ignore_bundle_ocp_version=True,
    )

    assert missing_bundles == [
        {
            'bundlePath': 'quay.io/bundle2@sha256:222',
            'csvName': 'bundle2-2.0',
            'packageName': 'bundle2',
        },
    ]
    assert invalid_bundles == []
    mock_gr.assert_called_once_with(1)


@mock.patch('iib.workers.tasks.build_merge_index_image.get_worker_config')
@mock.patch('iib.workers.tasks.build_merge_index_image.get_request')
@mock.patch('iib.workers.tasks.build_merge_index_image.get_image_label')
@mock.patch('iib.workers.tasks.build_merge_index_image.is_image_fbc')
def test_get_missing_bundles_user_not_in_allow_list(
    mock_iifbc,
    mock_gil,
    mock_gr,
    mock_gwc,
):
    """Test get_missing_bundles_from_target_to_source with user NOT in allow list.

    When ignore_bundle_ocp_version=True but user is not in iib_no_ocp_label_allow_list,
    bundles without OCP version label should be reported as invalid.
    """
    source_bundles = [
        {
            'bundlePath': 'quay.io/bundle1@sha256:111',
            'csvName': 'bundle1-1.0',
            'packageName': 'bundle1',
        },
    ]
    target_bundles = [
        {
            'bundlePath': 'quay.io/bundle1@sha256:111',
            'csvName': 'bundle1-1.0',
            'packageName': 'bundle1',
        },
        {
            'bundlePath': 'quay.io/bundle2@sha256:222',
            'csvName': 'bundle2-2.0',
            'packageName': 'bundle2',
        },
    ]

    mock_gwc.return_value = {'iib_no_ocp_label_allow_list': ['allowed_user']}
    mock_gr.return_value = {'user': 'unauthorized_user'}
    # bundle2 (missing) has empty label, bundle1 (source) has valid label
    mock_gil.side_effect = ['', '=v4.6']
    mock_iifbc.return_value = False

    from iib.workers.tasks.build_merge_index_image import get_missing_bundles_from_target_to_source

    missing_bundles, invalid_bundles = get_missing_bundles_from_target_to_source(
        source_index_bundles=source_bundles,
        target_index_bundles=target_bundles,
        source_from_index='quay.io/source-index:v4.6',
        ocp_version='4.6',
        request_id=1,
        target_index='quay.io/target-index:v4.6',
        ignore_bundle_ocp_version=True,
    )

    assert missing_bundles == [
        {
            'bundlePath': 'quay.io/bundle2@sha256:222',
            'csvName': 'bundle2-2.0',
            'packageName': 'bundle2',
        },
    ]
    assert invalid_bundles == [
        {
            'bundlePath': 'quay.io/bundle2@sha256:222',
            'csvName': 'bundle2-2.0',
            'packageName': 'bundle2',
        },
    ]
    mock_gr.assert_called_once_with(1)


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_without_target_index(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
):
    """Test merge request when target_index is None."""
    request_id = 10
    source_from_index = 'quay.io/namespace/source-index:v4.14'
    target_index = None  # No target index provided

    temp_dir = '/tmp/iib-10-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {
        'user': 'test-user',
    }

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': None,  # Should be None when target_index is None
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'source_ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info

    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    # Only source index.db should be fetched when target_index is None
    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    mock_favida.return_value = source_index_db_path

    # Only source bundles should be retrieved
    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'csvName': 'bundle2-2.0', 'packageName': 'bundle2'},
    ]
    source_bundles_pull_spec = ['bundle1@sha256:111', 'bundle2@sha256:222']
    mock_gpb.return_value = (source_bundles, source_bundles_pull_spec)

    # No missing bundles since there's no target index
    mock_gmbfts.return_value = ([], [])

    # Mock deprecation bundles
    mock_gbfdl.return_value = ['bundle1@sha256:111']
    mock_gblv.return_value = ['bundle1@sha256:111']

    bundles_in_db = [
        {'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'},
        {'bundlePath': 'bundle2@sha256:222', 'packageName': 'bundle2'},
    ]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)

    mock_exists.return_value = True

    mr_details = None
    last_commit_sha = 'commit_sha'
    mock_gccmop.return_value = (mr_details, last_commit_sha)

    image_url = 'quay.io/konflux/image@sha256:built'
    mock_mpaei.return_value = image_url

    output_pull_specs = ['quay.io/iib/iib-build:10']
    mock_ritd.return_value = output_pull_specs

    original_index_db_digest = 'sha256:original123'
    mock_pida.return_value = original_index_db_digest

    # Test with target_index=None
    build_containerized_merge.handle_containerized_merge_request(
        source_from_index=source_from_index,
        deprecation_list=['bundle1:1.0'],
        request_id=request_id,
        target_index=target_index,  # None
        index_to_gitlab_push_map={'quay.io/namespace/source-index': index_git_repo},
    )

    # Verify OPM version was set with source_from_index_resolved (fallback when no target)
    mock_opm.set_opm_version.assert_called_once_with(prebuild_info['source_from_index_resolved'])

    # Verify git repository was prepared with source_from_index and source_ocp_version
    mock_pgrfb.assert_called_once()
    pgrfb_kwargs = mock_pgrfb.call_args[1]
    assert pgrfb_kwargs['from_index'] == source_from_index
    assert pgrfb_kwargs['branch'] == prebuild_info['source_ocp_version']

    # Verify only source index.db was fetched (not target)
    assert mock_favida.call_count == 1
    mock_favida.assert_called_once_with('quay.io/namespace/source-index@sha256:def', temp_dir)

    # Verify only source bundles were retrieved (not target)
    assert mock_gpb.call_count == 1
    mock_gpb.assert_called_once_with(source_index_db_path, temp_dir)

    # Verify bundles were validated (only source bundles)
    mock_vbip.assert_called_once()
    call_args = mock_vbip.call_args
    bundles_arg = call_args[0][0] if call_args[0] else call_args[1]['bundles']
    assert isinstance(bundles_arg, list)
    assert all(isinstance(b, str) for b in bundles_arg)
    # Should only contain source bundles
    assert set(bundles_arg) == set(source_bundles_pull_spec)

    # Verify get_missing_bundles_from_target_to_source was called with
    # empty target bundles and source ocp_version
    mock_gmbfts.assert_called_once()
    gmbfts_call_args = mock_gmbfts.call_args
    assert gmbfts_call_args[1]['target_index_bundles'] == []
    assert gmbfts_call_args[1]['ocp_version'] == prebuild_info['source_ocp_version']

    # Verify _opm_registry_add was not called (no missing bundles, no target_index_db_path)
    mock_ora.assert_not_called()

    # Verify deprecation was processed
    mock_gbfdl.assert_called_once()
    mock_gblv.assert_called_once()
    mock_dbd.assert_called_once()

    # Verify build metadata was written with source_ocp_version
    mock_wbm.assert_called_once()
    wbm_args = mock_wbm.call_args[0]
    assert wbm_args[2] == prebuild_info['source_ocp_version']

    # Verify _update_index_image_pull_spec was called with source values
    mock_uiips.assert_called_once()
    uiips_kwargs = mock_uiips.call_args[1]
    assert uiips_kwargs['from_index'] == source_from_index

    # Verify index.db push was called with source_from_index
    mock_pida.assert_called_once()
    pida_kwargs = mock_pida.call_args[1]
    assert pida_kwargs['from_index'] == source_from_index

    # Verify final state
    final_call = mock_srs.call_args_list[-1]
    assert final_call[0][0] == request_id
    assert final_call[0][1] == 'complete'
    assert 'successfully merged' in final_call[0][2]


@pytest.mark.parametrize(
    'overwrite_target_index, overwrite_target_index_token',
    [
        (True, None),
        (False, 'user:token'),
        (True, 'user:token'),
    ],
)
@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
def test_handle_containerized_merge_request_overwrite_without_target_index(
    mock_srs,
    mock_get_request,
    mock_srs_api,
    mock_rdc,
    overwrite_target_index,
    overwrite_target_index_token,
):
    """Test that overwrite_target_index or token without target_index raises IIBError."""
    mock_get_request.return_value = {'user': 'test-user'}

    with pytest.raises(
        IIBError,
        match="Parameter 'target_index' must be set when 'overwrite_target_index' "
        "or 'overwrite_target_index_token' is provided",
    ):
        build_containerized_merge.handle_containerized_merge_request(
            source_from_index='quay.io/namespace/source-index:v4.14',
            deprecation_list=[],
            request_id=1,
            target_index=None,
            overwrite_target_index=overwrite_target_index,
            overwrite_target_index_token=overwrite_target_index_token,
        )


@mock.patch('iib.workers.tasks.build_containerized_merge.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_merge.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_merge.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_merge.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_merge.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_merge.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_merge.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_merge.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_list_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_latest_version')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_merge._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_merge.get_missing_bundles_from_target_to_source')
@mock.patch('iib.workers.tasks.build_containerized_merge.validate_bundles_in_parallel')
@mock.patch('iib.workers.tasks.build_containerized_merge._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_merge.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_git_repository_for_build')
@mock.patch('iib.workers.tasks.build_containerized_merge._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.Opm')
@mock.patch('iib.workers.tasks.build_containerized_merge.prepare_request_for_build')
@mock.patch('iib.workers.api_utils.set_request_state')
@mock.patch('iib.workers.api_utils.get_request')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_merge.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_merge.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_merge.shutil.move')
@mock.patch('iib.workers.tasks.build_containerized_merge.os.path.exists')
@mock.patch('builtins.set', side_effect=_mock_set_for_bundles)
def test_handle_containerized_merge_request_without_target_index_failure_uses_source(
    mock_set,
    mock_exists,
    mock_move,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_set_registry_token,
    mock_srs,
    mock_srs_api,
    mock_get_request,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_pgrfb,
    mock_favida,
    mock_gpb,
    mock_vbip,
    mock_gmbfts,
    mock_ora,
    mock_gbfdl,
    mock_gblv,
    mock_dbd,
    mock_glb,
    mock_om,
    mock_mcd,
    mock_copytree,
    mock_ov,
    mock_wbm,
    mock_gccmop,
    mock_mpaei,
    mock_ritd,
    mock_uiips,
    mock_pida,
    mock_cmrif,
    mock_cof,
    mock_rdc,
):
    """Test that cleanup_on_failure uses source_from_index when target_index is None."""
    request_id = 11
    source_from_index = 'quay.io/namespace/source-index:v4.14'

    temp_dir = '/tmp/iib-11-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir
    mock_get_request.return_value = {'user': 'test-user'}

    prebuild_info = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'source_from_index_resolved': 'quay.io/namespace/source-index@sha256:def',
        'target_index_resolved': None,
        'ocp_version': 'v4.14',
        'target_ocp_version': 'v4.15',
        'source_ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }
    mock_prfb.return_value = prebuild_info
    mock_opm.opm_version = 'v1.28.0'

    index_git_repo = 'https://gitlab.com/repo'
    local_git_repo_path = os.path.join(temp_dir, 'git_repo')
    localized_git_catalog_path = os.path.join(local_git_repo_path, 'catalogs')
    mock_pgrfb.return_value = (index_git_repo, local_git_repo_path, localized_git_catalog_path)

    source_index_db_path = os.path.join(temp_dir, 'source_index.db')
    mock_favida.return_value = source_index_db_path

    source_bundles = [
        {'bundlePath': 'bundle1@sha256:111', 'csvName': 'bundle1-1.0', 'packageName': 'bundle1'},
    ]
    mock_gpb.return_value = (source_bundles, ['bundle1@sha256:111'])
    mock_gmbfts.return_value = ([], [])
    mock_gbfdl.return_value = []

    bundles_in_db = [{'bundlePath': 'bundle1@sha256:111', 'packageName': 'bundle1'}]
    mock_glb.return_value = bundles_in_db

    fbc_dir = os.path.join(temp_dir, 'fbc_catalog')
    mock_om.return_value = (fbc_dir, None)
    mock_exists.return_value = True

    mock_gccmop.return_value = (None, 'commit_sha')

    # Pipeline fails
    mock_mpaei.side_effect = IIBError('Pipeline failed')

    with pytest.raises(IIBError, match='Failed to merge operators'):
        build_containerized_merge.handle_containerized_merge_request(
            source_from_index=source_from_index,
            deprecation_list=[],
            request_id=request_id,
            target_index=None,
        )

    # Verify cleanup_on_failure was called with source_from_index
    mock_cof.assert_called_once()
    cof_kwargs = mock_cof.call_args[1]
    assert cof_kwargs['from_index'] == source_from_index
    assert 'Pipeline failed' in cof_kwargs['reason']
