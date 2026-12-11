# SPDX-License-Identifier: GPL-3.0-or-later
import os
from pathlib import Path
from unittest import mock
import pytest

from iib.exceptions import IIBError
from iib.workers.tasks import build_containerized_add, containerized_utils

pytestmark = pytest.mark.usefixtures('mock_overwrite_registry')


@pytest.fixture(autouse=True)
def _mock_catalog_binding():
    """Isolate handler orchestration from the shared Git binding checks."""

    class AnyProducer:
        def __ne__(self, other):
            return False

    with (
        mock.patch.object(containerized_utils, 'catalog_tree', return_value='b' * 40),
        mock.patch.object(containerized_utils, 'catalog_producer', return_value=AnyProducer()),
        mock.patch.object(containerized_utils, 'retain_catalog_revision'),
        mock.patch.object(containerized_utils, 'run_git_read'),
        mock.patch.object(containerized_utils, 'read_published_index_db_artifact'),
        mock.patch.object(containerized_utils, 'verify_existing_index_db_artifact'),
    ):
        yield


@pytest.mark.parametrize('check_related_images', (True, False))
@pytest.mark.parametrize('with_deprecations', (True, False))
@pytest.mark.parametrize(
    'present_bundles_return',
    (
        ([], []),
        (
            [
                {
                    'bundlePath': 'some-operator/some-bundle/1.0.0',
                    'packageName': 'some-operator',
                    'version': '1.0.0',
                }
            ],
            ['registry.example.com/some-operator@sha256:present'],
        ),
    ),
    ids=('present_empty', 'present_non_empty'),
)
@mock.patch('iib.workers.tasks.build_containerized_add.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_add.Path.mkdir')
@mock.patch('iib.workers.tasks.build_containerized_add.cleanup_on_failure')
@mock.patch('iib.workers.tasks.build_containerized_add.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_add.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_add.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_add.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_add.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_add.chmod_recursively')
@mock.patch('iib.workers.tasks.build_containerized_add.merge_catalogs_dirs')
@mock.patch(
    'iib.workers.tasks.build_containerized_add.remove_deprecated_operators_from_git_catalog'
)
@mock.patch('iib.workers.tasks.build_containerized_add.Path.is_dir')
@mock.patch('iib.workers.tasks.build_containerized_add.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_add.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_add.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_add._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_add._get_missing_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_build_sources')
@mock.patch('iib.workers.tasks.build_containerized_add.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_add._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_add.Opm')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_add.inspect_related_images')
@mock.patch('iib.workers.tasks.build_containerized_add.verify_labels')
@mock.patch('iib.workers.tasks.build_containerized_add.get_resolved_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_add.reset_docker_config')
def test_handle_containerized_add_request(
    mock_reset_docker,
    mock_set_token,
    mock_get_resolved,
    mock_verify_labels,
    mock_inspect,
    mock_prepare_req,
    mock_opm,
    mock_update_build_state,
    mock_td,
    mock_prepare_sources,
    mock_fetch_index_db,
    mock_get_present,
    mock_get_missing,
    mock_opm_add,
    mock_get_deprecations,
    mock_deprecate,
    mock_opm_migrate,
    mock_path_isdir,
    mock_remove_deprecated,
    mock_merge,
    mock_chmod,
    mock_write_meta,
    mock_git_commit,
    mock_monitor,
    mock_replicate,
    mock_update_pull_spec,
    mock_push_index_db,
    mock_cleanup_mr,
    mock_set_state,
    mock_cleanup_failure,
    mock_makedirs,
    mock_copytree,
    with_deprecations,
    check_related_images,
    present_bundles_return,
    tmpdir,
):
    # Mock input data
    bundles = ['some-bundle:latest']
    request_id = 123
    binary_image = 'binary-image:latest'
    resolved_bundles = ['some-bundle@sha256:123456']
    index_db_path = '/tmp/index.db'
    temp_dir_path = '/tmp/iib-123-temp'
    from_index = 'index:latest'
    overwrite_from_index_token = "user:pass"

    mock_get_resolved.return_value = resolved_bundles
    mock_td.return_value.__enter__.return_value = temp_dir_path

    # Mock prebuild info
    prebuild_info = {
        'from_index_resolved': 'from-index@sha256:abcdef',
        'binary_image_resolved': 'binary-image@sha256:fedcba',
        'arches': {'amd64'},
        'bundle_mapping': {'some-operator': resolved_bundles},
        'ocp_version': 'v4.12',
        'distribution_scope': 'prod',
        'binary_image': binary_image,
    }
    mock_prepare_req.return_value = prebuild_info

    # Mock git preparation
    index_git_repo = mock.Mock()
    local_git_repo_path = Path(tmpdir) / 'git_repo'
    localized_git_catalog_path = Path(local_git_repo_path) / "configs"
    local_git_repo_path.mkdir(parents=True)
    mock_prepare_sources.return_value = containerized_utils.BuildSources(
        index_git_repo=index_git_repo,
        local_git_repo_path=local_git_repo_path,
        localized_git_catalog_path=localized_git_catalog_path,
        index_db_path=None,
        target_branch='v4.12',
        source_kind=containerized_utils.BuildSourceKind.STANDARD,
    )

    mock_fetch_index_db.return_value = index_db_path

    # Ensure path checks pass for the copytree loop
    mock_path_isdir.return_value = True

    # Set return value from parameter
    mock_get_present.return_value = present_bundles_return
    _, present_bundles_pull_specs = present_bundles_return

    mock_get_missing.return_value = resolved_bundles

    # Mock deprecation handling
    deprecation_list = ['deprecated-bundle:1.0'] if with_deprecations else None
    if with_deprecations:
        mock_get_deprecations.return_value = ['deprecated-bundle@sha256:old']
    else:
        mock_get_deprecations.return_value = []

    # Mock OPM migration
    catalog_from_db = '/tmp/from_db'
    mock_opm_migrate.return_value = (catalog_from_db, None)

    # Mock commit and push
    mr_details = {'mr_id': 1}
    mock_git_commit.return_value = (mr_details, 'commit_sha_123')

    # Mock pipeline monitoring
    image_url = 'registry.example.com/output-image:tag'
    mock_monitor.return_value = image_url

    # Mock replication
    output_pull_specs = ['registry.example.com/final-image:123']
    mock_replicate.return_value = output_pull_specs
    candidate = 'registry.example.com/final-image@sha256:' + 'd' * 64
    mock_update_pull_spec.return_value = candidate

    # Mock final artifact push
    mock_push_index_db.return_value = None

    # Call the function
    if with_deprecations:
        with mock.patch('pathlib.Path.is_dir', return_value=True):
            build_containerized_add.handle_containerized_add_request(
                bundles=bundles,
                request_id=request_id,
                binary_image=binary_image,
                from_index=from_index,
                check_related_images=check_related_images,
                deprecation_list=deprecation_list,
                overwrite_from_index_token=overwrite_from_index_token,
            )
    else:
        build_containerized_add.handle_containerized_add_request(
            bundles=bundles,
            request_id=request_id,
            binary_image=binary_image,
            from_index=from_index,
            check_related_images=check_related_images,
            deprecation_list=deprecation_list,
            overwrite_from_index_token=overwrite_from_index_token,
        )

    # Verifications
    mock_reset_docker.assert_called_once()
    mock_set_state.assert_called()
    mock_get_resolved.assert_called_once_with(bundles)
    mock_verify_labels.assert_called_once_with(resolved_bundles)

    if check_related_images:
        mock_inspect.assert_called_once()
    else:
        mock_inspect.assert_not_called()

    mock_prepare_req.assert_called_once()

    # Verify git preparation
    mock_prepare_sources.assert_called_once_with(
        request_id=request_id,
        from_index=str(from_index),
        from_index_resolved='from-index@sha256:abcdef',
        temp_dir=temp_dir_path,
        ocp_version='v4.12',
        index_to_gitlab_push_map={},
        overwrite_from_index=False,
        overwrite_from_index_token=overwrite_from_index_token,
    )
    assert mock_prepare_sources.call_args.kwargs['overwrite_from_index_token'] == (
        overwrite_from_index_token
    )

    # Verify bundle checks
    mock_get_present.assert_called_once()
    mock_get_missing.assert_called_once()

    # Verify that present bundles pull specs are correctly used for deprecations
    mock_get_deprecations.assert_called_once_with(
        present_bundles_pull_specs + resolved_bundles,
        deprecation_list or [],
    )

    # Verify copytree call for extraction
    expected_src = Path(localized_git_catalog_path) / 'some-operator'
    expected_dst = Path(temp_dir_path) / 'extracted_packages' / 'some-operator'
    mock_copytree.assert_any_call(expected_src, expected_dst)

    # Verify OPM operations
    mock_opm_add.assert_called_once_with(
        base_dir=temp_dir_path,
        index_db=index_db_path,
        bundles=resolved_bundles,
        overwrite_csv=False,
        graph_update_mode=None,
    )

    # Verify deprecation handling
    if with_deprecations:
        mock_get_deprecations.assert_called_once()
        mock_deprecate.assert_called_once()
        mock_remove_deprecated.assert_called_once_with(
            localized_git_catalog_path, mock_get_deprecations.return_value
        )
    else:
        mock_deprecate.assert_not_called()
        mock_remove_deprecated.assert_not_called()

    # Verify makedirs and migrate
    assert mock_makedirs.call_count >= 2
    mock_opm_migrate.assert_called_once_with(
        index_db=index_db_path,
        base_dir=os.path.join(temp_dir_path, 'from_db'),
        generate_cache=False,
    )

    mock_merge.assert_called_once_with(catalog_from_db, localized_git_catalog_path)
    mock_chmod.assert_called_once()
    mock_write_meta.assert_called_once()
    mock_git_commit.assert_called_once()
    mock_monitor.assert_called_once_with(request_id=request_id, last_commit_sha='commit_sha_123')
    mock_replicate.assert_called_once()

    mock_update_pull_spec.assert_called_once_with(
        output_pull_spec=output_pull_specs[0],
        request_id=request_id,
        arches={'amd64'},
        from_index=from_index,
        overwrite_from_index_token="user:pass",
        add_or_rm=True,
    )

    mock_push_index_db.assert_called_once()
    assert mock_push_index_db.call_args.kwargs['output_image'] == candidate
    mock_cleanup_mr.assert_called_once_with(mr_details, index_git_repo, raise_on_error=True)
    mock_cleanup_failure.assert_not_called()


@mock.patch('iib.workers.tasks.build_containerized_add.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_add.Path.mkdir')
@mock.patch('iib.workers.tasks.build_containerized_add.cleanup_on_failure')
@mock.patch('iib.workers.tasks.build_containerized_add.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_add.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_add.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_add.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_add.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_add.chmod_recursively')
@mock.patch('iib.workers.tasks.build_containerized_add.merge_catalogs_dirs')
@mock.patch(
    'iib.workers.tasks.build_containerized_add.remove_deprecated_operators_from_git_catalog'
)
@mock.patch('iib.workers.tasks.build_containerized_add.Path.is_dir')
@mock.patch('iib.workers.tasks.build_containerized_add.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_add.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_add.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_add._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_add._get_missing_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_build_sources')
@mock.patch('iib.workers.tasks.build_containerized_add.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_add._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_add.Opm')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_add.inspect_related_images')
@mock.patch('iib.workers.tasks.build_containerized_add.verify_labels')
@mock.patch('iib.workers.tasks.build_containerized_add.get_resolved_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_add.reset_docker_config')
def test_handle_containerized_add_request_failure(
    mock_reset_docker,
    mock_set_token,
    mock_get_resolved,
    mock_verify_labels,
    mock_inspect,
    mock_prepare_req,
    mock_opm,
    mock_update_build_state,
    mock_td,
    mock_prepare_sources,
    mock_fetch_index_db,
    mock_get_present,
    mock_get_missing,
    mock_opm_add,
    mock_get_deprecations,
    mock_deprecate,
    mock_opm_migrate,
    mock_path_isdir,
    mock_remove_deprecated,
    mock_merge,
    mock_chmod,
    mock_write_meta,
    mock_git_commit,
    mock_monitor,
    mock_replicate,
    mock_update_pull_spec,
    mock_push_index_db,
    mock_cleanup_mr,
    mock_set_state,
    mock_cleanup_failure,
    mock_makedirs,
    mock_copytree,
):
    # Mock input
    bundles = ['some-bundle:latest']
    request_id = 123
    resolved_bundles = ['some-bundle@sha256:123456']
    binary_image = 'binary-image:latest'

    # Mock successful pre-build steps
    mock_get_resolved.return_value = resolved_bundles
    prebuild_info = {
        'from_index_resolved': 'from-index@sha256:abcdef',
        'binary_image_resolved': 'binary-image@sha256:fedcba',
        'arches': {'amd64'},
        'bundle_mapping': {'some-operator': resolved_bundles},
        'ocp_version': 'v4.12',
        'distribution_scope': 'prod',
        'binary_image': binary_image,
    }
    mock_prepare_req.return_value = prebuild_info

    # Mock git repo preparation
    mock_prepare_sources.return_value = containerized_utils.BuildSources(
        index_git_repo=mock.Mock(),
        local_git_repo_path='/tmp/repo',
        localized_git_catalog_path='/tmp/repo/catalog',
        index_db_path=None,
        target_branch='v4.12',
        source_kind=containerized_utils.BuildSourceKind.STANDARD,
    )

    # Mock TD
    mock_td.return_value.__enter__.return_value = '/tmp/iib-test'

    # Mock path existence for the copytree loop (prevents real FS access)
    mock_path_isdir.return_value = True

    # Mock present bundles check
    mock_get_present.return_value = ([], [])
    mock_get_missing.return_value = resolved_bundles

    # Mock OPM migrate to return valid paths
    mock_opm_migrate.return_value = ('/tmp/from_db', None)

    # Setup a failure deeper in the process
    mock_git_commit.side_effect = Exception("Git error")

    with pytest.raises(IIBError, match="Failed to add bundles: Git error"):
        build_containerized_add.handle_containerized_add_request(
            bundles=bundles, request_id=request_id, from_index="index:latest"
        )

    # Verify cleanup was called
    mock_cleanup_failure.assert_called_once()
    args, kwargs = mock_cleanup_failure.call_args
    assert kwargs['request_id'] == request_id
    assert "Git error" in kwargs['reason']

    # Verify successful path wasn't completed
    mock_push_index_db.assert_not_called()


@mock.patch('iib.workers.tasks.build_containerized_add.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_add.Path.mkdir')
@mock.patch('iib.workers.tasks.build_containerized_add.cleanup_on_failure')
@mock.patch('iib.workers.tasks.build_containerized_add.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_add.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_add.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_add.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_add.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_add.chmod_recursively')
@mock.patch('iib.workers.tasks.build_containerized_add.merge_catalogs_dirs')
@mock.patch(
    'iib.workers.tasks.build_containerized_add.remove_deprecated_operators_from_git_catalog'
)
@mock.patch('iib.workers.tasks.build_containerized_add.Path.is_dir')
@mock.patch('iib.workers.tasks.build_containerized_add.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_add.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_add.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_add._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_add._get_missing_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_build_sources')
@mock.patch('iib.workers.tasks.build_containerized_add.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_add._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_add.Opm')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_add.inspect_related_images')
@mock.patch('iib.workers.tasks.build_containerized_add.verify_labels')
@mock.patch('iib.workers.tasks.build_containerized_add.get_resolved_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_add.reset_docker_config')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
def test_handle_containerized_add_request_overwrite(
    mock_merge_mr,
    mock_reset_docker,
    mock_set_token,
    mock_get_resolved,
    mock_verify_labels,
    mock_inspect,
    mock_prepare_req,
    mock_opm,
    mock_update_build_state,
    mock_td,
    mock_prepare_sources,
    mock_fetch_index_db,
    mock_get_present,
    mock_get_missing,
    mock_opm_add,
    mock_get_deprecations,
    mock_deprecate,
    mock_opm_migrate,
    mock_path_isdir,
    mock_remove_deprecated,
    mock_merge,
    mock_chmod,
    mock_write_meta,
    mock_git_commit,
    mock_monitor,
    mock_replicate,
    mock_update_pull_spec,
    mock_push_index_db,
    mock_cleanup_mr,
    mock_set_state,
    mock_cleanup_failure,
    mock_makedirs,
    mock_copytree,
    tmpdir,
    mock_overwrite_registry,
):
    """Test overwrite flow: merge_mr_after_build IS called, cleanup IS NOT."""
    bundles = ['some-bundle:latest']
    request_id = 456
    binary_image = 'binary-image:latest'
    resolved_bundles = ['some-bundle@sha256:123456']
    index_db_path = '/tmp/index.db'
    temp_dir_path = '/tmp/iib-456-temp'
    from_index = 'index:latest'

    mock_get_resolved.return_value = resolved_bundles
    mock_td.return_value.__enter__.return_value = temp_dir_path

    prebuild_info = {
        'from_index_resolved': 'from-index@sha256:abcdef',
        'binary_image_resolved': 'binary-image@sha256:fedcba',
        'arches': {'amd64'},
        'bundle_mapping': {'some-operator': resolved_bundles},
        'ocp_version': 'v4.12',
        'distribution_scope': 'prod',
        'binary_image': binary_image,
    }
    mock_prepare_req.return_value = prebuild_info

    index_git_repo = mock.Mock()
    local_git_repo_path = Path(tmpdir) / 'git_repo'
    localized_git_catalog_path = Path(local_git_repo_path) / "configs"
    local_git_repo_path.mkdir(parents=True)
    mock_prepare_sources.return_value = containerized_utils.BuildSources(
        index_git_repo=index_git_repo,
        local_git_repo_path=local_git_repo_path,
        localized_git_catalog_path=localized_git_catalog_path,
        index_db_path=None,
        target_branch='v4.12',
        source_kind=containerized_utils.BuildSourceKind.STANDARD,
    )

    mock_fetch_index_db.return_value = index_db_path
    mock_path_isdir.return_value = True
    mock_get_present.return_value = ([], [])
    mock_get_missing.return_value = resolved_bundles
    mock_get_deprecations.return_value = []

    catalog_from_db = '/tmp/from_db'
    mock_opm_migrate.return_value = (catalog_from_db, None)

    # Mock commit returns mr_details (always creates MR now)
    mr_details = {'mr_id': 1, 'mr_url': 'https://gitlab.com/mr/1', 'source_branch': 'iib-456-v4.12'}
    mock_git_commit.return_value = (mr_details, 'commit_sha_456')

    image_url = 'registry.example.com/output-image:tag'
    mock_monitor.return_value = image_url

    output_pull_specs = ['registry.example.com/final-image:456']
    mock_replicate.return_value = output_pull_specs
    mock_update_pull_spec.return_value = 'index@sha256:destination'

    mock_push_index_db.return_value = None
    workflow_events = []
    mock_push_index_db.side_effect = lambda **kwargs: workflow_events.append('artifact')
    mock_merge_mr.side_effect = lambda *args: workflow_events.append('merge')
    mock_overwrite_registry.side_effect = lambda *args: (
        workflow_events.append('publish') or 'index@sha256:candidate'
    )

    build_containerized_add.handle_containerized_add_request(
        bundles=bundles,
        request_id=request_id,
        binary_image=binary_image,
        from_index=from_index,
        overwrite_from_index=True,
        overwrite_from_index_token="user:pass",
    )

    # Overwrite flow: merge_mr_after_build IS called
    mock_merge_mr.assert_called_once_with(mr_details, index_git_repo)

    # Overwrite flow: cleanup IS NOT called (MR was already merged)
    mock_cleanup_mr.assert_not_called()

    # Verify the handler completed successfully
    mock_push_index_db.assert_called_once()
    assert mock_push_index_db.call_args.kwargs['output_image'] == 'index@sha256:candidate'
    assert workflow_events == ['artifact', 'merge', 'publish']
    mock_cleanup_failure.assert_not_called()


@mock.patch('iib.workers.tasks.build_containerized_add.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_add.Path.mkdir')
@mock.patch('iib.workers.tasks.build_containerized_add.cleanup_on_failure')
@mock.patch('iib.workers.tasks.build_containerized_add.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_add.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_add.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_add.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_add.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_add.chmod_recursively')
@mock.patch('iib.workers.tasks.build_containerized_add.merge_catalogs_dirs')
@mock.patch(
    'iib.workers.tasks.build_containerized_add.remove_deprecated_operators_from_git_catalog'
)
@mock.patch('iib.workers.tasks.build_containerized_add.Path.is_dir')
@mock.patch('iib.workers.tasks.build_containerized_add.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_add.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_add.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_add._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_add._get_missing_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_build_sources')
@mock.patch('iib.workers.tasks.build_containerized_add.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_add._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_add.Opm')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_add.inspect_related_images')
@mock.patch('iib.workers.tasks.build_containerized_add.verify_labels')
@mock.patch('iib.workers.tasks.build_containerized_add.get_resolved_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_add.reset_docker_config')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@pytest.mark.parametrize(
    'source_kind',
    (
        containerized_utils.BuildSourceKind.DIVERGENT,
        containerized_utils.BuildSourceKind.CHAINED,
    ),
)
def test_add_nonmergeable_source_never_merges(
    mock_merge_mr,
    mock_reset_docker,
    mock_set_token,
    mock_get_resolved,
    mock_verify_labels,
    mock_inspect,
    mock_prepare_req,
    mock_opm,
    mock_update_build_state,
    mock_td,
    mock_prepare_sources,
    mock_fetch_index_db,
    mock_get_present,
    mock_get_missing,
    mock_opm_add,
    mock_get_deprecations,
    mock_deprecate,
    mock_opm_migrate,
    mock_path_isdir,
    mock_remove_deprecated,
    mock_merge,
    mock_chmod,
    mock_write_meta,
    mock_git_commit,
    mock_monitor,
    mock_replicate,
    mock_update_pull_spec,
    mock_push_index_db,
    mock_cleanup_mr,
    mock_set_state,
    mock_cleanup_failure,
    mock_makedirs,
    mock_copytree,
    source_kind,
    tmpdir,
):
    """Nonmergeable sources use their extracted index.db and never merge the MR."""
    bundles = ['some-bundle:latest']
    request_id = 789
    binary_image = 'binary-image:latest'
    resolved_bundles = ['some-bundle@sha256:123456']
    index_db_path = '/tmp/divergent/index.db'
    temp_dir_path = '/tmp/iib-789-temp'
    from_index = 'index:latest'

    mock_get_resolved.return_value = resolved_bundles
    mock_td.return_value.__enter__.return_value = temp_dir_path

    prebuild_info = {
        'from_index_resolved': 'from-index@sha256:abcdef',
        'binary_image_resolved': 'binary-image@sha256:fedcba',
        'arches': {'amd64'},
        'bundle_mapping': {'some-operator': resolved_bundles},
        'ocp_version': 'v4.12',
        'distribution_scope': 'prod',
        'binary_image': binary_image,
    }
    mock_prepare_req.return_value = prebuild_info

    index_git_repo = mock.Mock()
    local_git_repo_path = Path(tmpdir) / 'git_repo'
    localized_git_catalog_path = Path(local_git_repo_path) / "configs"
    local_git_repo_path.mkdir(parents=True)
    mock_prepare_sources.return_value = containerized_utils.BuildSources(
        index_git_repo=index_git_repo,
        local_git_repo_path=local_git_repo_path,
        localized_git_catalog_path=localized_git_catalog_path,
        index_db_path=index_db_path,
        target_branch='v4.14',
        source_kind=source_kind,
    )

    mock_path_isdir.return_value = True
    mock_get_present.return_value = ([], [])
    mock_get_missing.return_value = resolved_bundles
    mock_get_deprecations.return_value = []

    catalog_from_db = '/tmp/from_db'
    mock_opm_migrate.return_value = (catalog_from_db, None)

    mr_details = {'mr_id': 1, 'mr_url': 'https://gitlab.com/mr/1', 'source_branch': 'iib-789-v4.14'}
    mock_git_commit.return_value = (mr_details, 'commit_sha_789')

    image_url = 'registry.example.com/output-image@sha256:' + 'a' * 64
    mock_monitor.return_value = image_url

    output_pull_specs = ['registry.example.com/final-image:789']
    mock_replicate.return_value = output_pull_specs
    resolved_output = 'registry.example.com/final-image@sha256:' + 'b' * 64
    mock_update_pull_spec.return_value = resolved_output

    mock_push_index_db.return_value = None
    publication = mock.Mock()
    publication.attach_mock(mock_update_pull_spec, 'metadata')
    publication.attach_mock(mock_push_index_db, 'artifact')
    publication.attach_mock(mock_cleanup_mr, 'close')

    build_containerized_add.handle_containerized_add_request(
        bundles=bundles,
        request_id=request_id,
        binary_image=binary_image,
        from_index=from_index,
        overwrite_from_index=True,
        overwrite_from_index_token="user:pass",
    )

    # Divergent path uses the extracted index.db, never ORAS.
    mock_fetch_index_db.assert_not_called()
    assert mock_push_index_db.call_args.kwargs['output_image'] == resolved_output
    assert [call[0] for call in publication.mock_calls] == ['metadata', 'artifact', 'close']

    # overwrite_from_index=True here: the divergent BuildSources bypasses Task 4's
    # entry-point overwrite rejection (mocked directly), so the ONLY thing that can
    # prevent a merge is the handler-level `sources.merge_allowed` guard. If
    # that guard were removed, this MR would be merged and this assertion would fail.
    mock_merge_mr.assert_not_called()
    mock_cleanup_mr.assert_called_once_with(mr_details, index_git_repo, raise_on_error=True)

    mock_opm_add.assert_called_once_with(
        base_dir=temp_dir_path,
        index_db=index_db_path,
        bundles=resolved_bundles,
        overwrite_csv=False,
        graph_update_mode=None,
    )
    mock_cleanup_failure.assert_not_called()


@mock.patch('iib.workers.tasks.utils._load_docker_config_auths')
@mock.patch('iib.workers.tasks.build_containerized_add.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_add.Path.mkdir')
@mock.patch('iib.workers.tasks.build_containerized_add.cleanup_on_failure')
@mock.patch('iib.workers.tasks.build_containerized_add.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.build_containerized_add.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_add.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_add.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_add.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_add.chmod_recursively')
@mock.patch('iib.workers.tasks.build_containerized_add.merge_catalogs_dirs')
@mock.patch(
    'iib.workers.tasks.build_containerized_add.remove_deprecated_operators_from_git_catalog'
)
@mock.patch('iib.workers.tasks.build_containerized_add.Path.is_dir')
@mock.patch('iib.workers.tasks.build_containerized_add.opm_migrate')
@mock.patch('iib.workers.tasks.build_containerized_add.deprecate_bundles_db')
@mock.patch('iib.workers.tasks.build_containerized_add.get_bundles_from_deprecation_list')
@mock.patch('iib.workers.tasks.build_containerized_add._opm_registry_add')
@mock.patch('iib.workers.tasks.build_containerized_add._get_missing_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add._get_present_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_build_sources')
@mock.patch('iib.workers.tasks.build_containerized_add.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_add._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_add.Opm')
@mock.patch('iib.workers.tasks.build_containerized_add.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_add.inspect_related_images')
@mock.patch('iib.workers.tasks.build_containerized_add.verify_labels')
@mock.patch('iib.workers.tasks.build_containerized_add.get_resolved_bundles')
@mock.patch('iib.workers.tasks.build_containerized_add.set_registry_token')
@mock.patch('iib.workers.tasks.build_containerized_add.reset_docker_config')
def test_handle_containerized_add_request_scopes_overwrite_token_to_bundles(
    mock_reset_docker,
    mock_set_token,
    mock_get_resolved,
    mock_verify_labels,
    mock_inspect,
    mock_prepare_req,
    mock_opm,
    mock_update_build_state,
    mock_td,
    mock_prepare_sources,
    mock_fetch_index_db,
    mock_get_present,
    mock_get_missing,
    mock_opm_add,
    mock_get_deprecations,
    mock_deprecate,
    mock_opm_migrate,
    mock_path_isdir,
    mock_remove_deprecated,
    mock_merge,
    mock_chmod,
    mock_write_meta,
    mock_git_commit,
    mock_monitor,
    mock_replicate,
    mock_update_pull_spec,
    mock_push_index_db,
    mock_cleanup_mr,
    mock_set_state,
    mock_cleanup_failure,
    mock_makedirs,
    mock_copytree,
    mock_load_auths,
    tmpdir,
):
    """The overwrite token is applied to same-namespace bundles, not to from_index or others."""
    request_id = 321
    from_index = 'quay.io/iib-ns/index:v4.15'
    from_index_resolved = 'quay.io/iib-ns/index@sha256:abcdef'
    # same_ns is private and in from_index's namespace -> needs the token.
    # other_ns is on the same registry but a different namespace -> must keep template auth.
    same_ns = 'quay.io/iib-ns/bundle:v1'
    other_ns = 'quay.io/other-ns/bundle:v1'
    bundles = [same_ns, other_ns]
    resolved_same_ns = 'quay.io/iib-ns/bundle@sha256:111'
    resolved_other_ns = 'quay.io/other-ns/bundle@sha256:222'
    resolved_bundles = [resolved_same_ns, resolved_other_ns]

    # Worker docker config carries only a registry-level key, which does not count as
    # path-scoped coverage.
    mock_load_auths.return_value = {'quay.io': {'auth': 'dGVtcGxhdGU='}}

    mock_get_resolved.return_value = resolved_bundles
    mock_td.return_value.__enter__.return_value = '/tmp/iib-321-temp'
    mock_prepare_req.return_value = {
        'from_index_resolved': from_index_resolved,
        'binary_image_resolved': 'binary-image@sha256:fedcba',
        'arches': {'amd64'},
        'bundle_mapping': {'some-operator': resolved_bundles},
        'ocp_version': 'v4.15',
        'distribution_scope': 'prod',
        'binary_image': 'binary-image:latest',
    }

    local_git_repo_path = Path(tmpdir) / 'git_repo'
    local_git_repo_path.mkdir(parents=True)
    mock_prepare_sources.return_value = containerized_utils.BuildSources(
        index_git_repo=mock.Mock(),
        local_git_repo_path=local_git_repo_path,
        localized_git_catalog_path=Path(local_git_repo_path) / 'configs',
        index_db_path=None,
        target_branch='v4.15',
        source_kind=containerized_utils.BuildSourceKind.STANDARD,
    )
    mock_fetch_index_db.return_value = '/tmp/index.db'
    mock_path_isdir.return_value = False
    mock_get_present.return_value = ([], [])
    mock_get_missing.return_value = resolved_bundles
    mock_get_deprecations.return_value = []
    mock_opm_migrate.return_value = ('/tmp/from_db', None)
    mock_git_commit.return_value = ({'mr_id': 1}, 'commit_sha_123')
    mock_monitor.return_value = 'registry.example.com/output-image:tag'
    mock_replicate.return_value = ['registry.example.com/final-image:321']
    mock_update_pull_spec.return_value = 'registry.example.com/final-image@sha256:' + 'd' * 64

    build_containerized_add.handle_containerized_add_request(
        bundles=bundles,
        request_id=request_id,
        binary_image='binary-image:latest',
        from_index=from_index,
        overwrite_from_index_token='user:pass',
    )

    scoped_images = [call.args[1] for call in mock_set_token.call_args_list]

    # Bundle resolve is scoped to the same-namespace bundle only -- not from_index, and not
    # the bundle in an unrelated namespace whose template credentials must survive.
    assert [same_ns] in scoped_images
    # 'opm registry add' pulls the bundles too, so the digest-resolved form is scoped as well.
    assert [resolved_same_ns] in scoped_images
    # from_index itself is still authenticated for the label read driving the opm version.
    assert from_index_resolved in scoped_images

    for scoped in scoped_images:
        assert other_ns not in scoped
        assert resolved_other_ns not in scoped
