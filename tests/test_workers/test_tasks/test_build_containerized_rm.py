# SPDX-License-Identifier: GPL-3.0-or-later
import os
from types import SimpleNamespace
import pytest
from unittest import mock

from iib.exceptions import IIBError
from iib.workers.tasks import build_containerized_rm, containerized_utils
from iib.workers.tasks.utils import RequestConfigAddRm

pytestmark = pytest.mark.usefixtures('mock_overwrite_registry')


@pytest.fixture(autouse=True)
def _mock_registry_token():
    with mock.patch('iib.workers.tasks.build_containerized_rm.set_registry_token'):
        yield


@pytest.fixture(autouse=True)
def _mock_published_catalog():
    """Keep handler tests focused on orchestration; binding checks have utility tests."""

    class AnyProducer:
        def __ne__(self, other):
            return False

    with (
        mock.patch.object(
            containerized_utils,
            'read_published_index_db_artifact',
            side_effect=lambda image, base: SimpleNamespace(
                git_commit='a' * 40,
                configs_tree='b' * 40,
                request_id=1,
                index_db_path=os.path.join(base, 'artifact', 'index.db'),
            ),
        ),
        mock.patch.object(containerized_utils, 'verify_or_repair_catalog'),
        mock.patch.object(containerized_utils, 'catalog_tree', return_value='b' * 40),
        mock.patch.object(containerized_utils, 'catalog_producer', return_value=AnyProducer()),
        mock.patch.object(containerized_utils, 'retain_catalog_revision'),
        mock.patch.object(
            containerized_utils, 'find_existing_index_db_artifact', return_value=None
        ),
        mock.patch.object(containerized_utils, 'index_db_sha256', return_value='d' * 64),
        mock.patch.object(containerized_utils, 'run_git_read'),
        mock.patch.object(containerized_utils, 'verify_existing_index_db_artifact'),
    ):
        yield


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.containerized_utils._skopeo_copy')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.oras_utils._get_index_digest')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_registry_token')
@mock.patch(
    'iib.workers.tasks.build_containerized_rm.prepare_build_sources',
    wraps=containerized_utils.prepare_build_sources,
)
def test_handle_containerized_rm_request_success_with_overwrite(
    mock_prepare_sources,
    mock_srt,
    mock_merge_mr,
    mock_makedirs,
    mock_path_exists,
    mock_os_exists,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_giap,
    mock_gid,
    mock_poa,
    mock_gwc,
    mock_srs_utils,
    mock_sc,
    mock_uiips,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test successful operator removal with overwrite_from_index."""
    # Setup
    request_id = 1
    operators = ['operator1', 'operator2']
    from_index = 'quay.io/namespace/index-image:v4.14'
    binary_image = 'registry.io/binary:latest'
    overwrite_from_index_token = 'user:token'

    # Mock temp directory
    temp_dir = '/tmp/iib-1-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    # Mock prepare_request_for_build
    mock_prfb.return_value = {
        'arches': {'amd64', 's390x'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc123',
        'from_index_resolved': 'quay.io/namespace/index-image@sha256:def456',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    # Mock OPM
    mock_opm.opm_version = 'v1.28.0'

    # Mock git operations
    mock_ggt.return_value = ('token_name', 'git_token')

    # Mock file system operations
    mock_path_exists.return_value = True  # For Path.exists() in containerized_utils
    mock_os_exists.return_value = True  # For os.path.exists() in build_containerized_rm

    # Mock pull_index_db_artifact
    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir

    # Mock verify_operators_exists
    mock_voe.return_value = ({'operator1', 'operator2'}, os.path.join(artifact_dir, 'index.db'))

    # Mock opm_registry_rm_fbc
    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    # Mock MR creation and git commit
    mock_cmr.return_value = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-1-v4.14',
    }
    mock_glcs.return_value = 'abc123commit'

    # Mock Konflux pipeline
    mock_fpr.return_value = [{'metadata': {'name': 'pipelinerun-123'}}]
    mock_wfpc.return_value = {'status': 'success'}
    mock_gpiu.return_value = 'quay.io/konflux/built-image@sha256:xyz789'

    # Mock ORAS push related functions
    mock_uiips.return_value = 'quay.io/namespace/index-image@sha256:destination'
    mock_giap.return_value = 'registry.io/index-db:v4.14'
    mock_gid.return_value = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abc0'

    # Mock worker config
    mock_gwc.return_value = {
        'iib_registry': 'registry.io',
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
        'iib_index_db_artifact_registry': 'artifact-registry.io',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }

    # Test
    build_containerized_rm.handle_containerized_rm_request(
        operators=operators,
        request_id=request_id,
        from_index=from_index,
        binary_image=binary_image,
        overwrite_from_index=True,
        overwrite_from_index_token=overwrite_from_index_token,
        index_to_gitlab_push_map={'quay.io/namespace/index-image': 'https://gitlab.com/repo'},
    )

    # Verify prepare_request_for_build was called
    mock_prfb.assert_called_once_with(
        request_id,
        RequestConfigAddRm(
            _binary_image=binary_image,
            from_index=from_index,
            overwrite_from_index_token=overwrite_from_index_token,
            add_arches=None,
            distribution_scope=None,
            binary_image_config=None,
        ),
    )
    assert mock_prepare_sources.call_args.kwargs['overwrite_from_index_token'] == (
        overwrite_from_index_token
    )

    # Verify OPM version was set. It reads a label off from_index, so the overwrite token
    # must be stamped for the resolved index -- otherwise a private from_index fails here.
    mock_opm.set_opm_version.assert_called_once_with('quay.io/namespace/index-image@sha256:def456')
    mock_srt.assert_called_once_with(
        overwrite_from_index_token,
        'quay.io/namespace/index-image@sha256:def456',
        append=True,
    )

    # Verify git operations
    mock_cgr.assert_called_once()

    # Verify operators were removed from catalog and index.db
    assert mock_rmtree.call_count >= 1  # At least for operator removal
    mock_orrf.assert_called_once()

    # Verify catalog merge and validation
    mock_mcd.assert_called_once()
    mock_ov.assert_called_once()

    # Verify MR was created
    mock_cmr.assert_called_once()
    commit_msg = mock_cmr.call_args[1]['commit_message']
    assert f'IIB: Remove operators for request {request_id}' in commit_msg
    assert 'Operators: operator1, operator2' in commit_msg

    # Verify Konflux pipeline was triggered and waited on
    mock_fpr.assert_called_once_with('abc123commit')
    mock_wfpc.assert_called_once_with('pipelinerun-123')

    # Verify MR was merged after build (overwrite flow)
    mock_merge_mr.assert_called_once()

    # Verify image was copied
    assert mock_sc.call_count >= 1

    # Verify index.db was pushed (2 times: request_id tag + current-artifact tag)
    assert mock_poa.call_count == 2

    # The artifact is keyed on the pinned output digest before final publication.
    mock_gid.assert_called_once_with('index@sha256:candidate')

    # Verify final state
    final_call = mock_srs.call_args_list[-1]
    assert final_call[0][0] == request_id
    assert final_call[0][1] == 'complete'
    assert 'successfully removed' in final_call[0][2]

    # Verify reset_docker_config was called
    assert mock_rdc.call_count >= 1


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.containerized_utils._skopeo_copy')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.oras_utils._get_index_digest')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.close_mr')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
def test_handle_containerized_rm_request_with_mr(
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_close_mr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_gid,
    mock_giap,
    mock_poa,
    mock_gwc,
    mock_srs_utils,
    mock_sc,
    mock_uiips,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test operator removal without overwrite creates and closes MR."""
    # Setup
    request_id = 2
    operators = ['test-operator']
    from_index = 'quay.io/namespace/index-image:v4.14'

    # Mock temp directory
    temp_dir = '/tmp/iib-2-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    # Mock prepare_request_for_build
    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc123',
        'from_index_resolved': 'quay.io/namespace/index-image@sha256:def456',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    # Mock OPM
    mock_opm.opm_version = 'v1.28.0'

    # Mock git operations
    mock_ggt.return_value = ('token_name', 'git_token')

    # Mock file system
    mock_exists.return_value = True

    # Mock artifact pull
    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir

    # Mock operators exist
    mock_voe.return_value = ({'test-operator'}, os.path.join(artifact_dir, 'index.db'))

    # Mock opm operation
    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    # Mock MR creation
    mock_cmr.return_value = {'mr_url': 'https://gitlab.com/repo/-/merge_requests/1', 'mr_id': 1}
    mock_glcs.return_value = 'commit_sha_123'

    # Mock Konflux
    mock_fpr.return_value = [{'metadata': {'name': 'pr-456'}}]
    mock_wfpc.return_value = {'status': 'success'}
    mock_gpiu.return_value = 'quay.io/konflux/image@sha256:built'
    mock_uiips.return_value = 'registry.io/iib-build@sha256:' + 'd' * 64

    # Mock ORAS push related functions (only request_id tag, no overwrite)
    mock_giap.return_value = 'registry.io/index-db:v4.14'
    mock_gid.return_value = 'abcdef0123456789abcdef0123456789abcdef0123456789abcdef01234567'

    # Mock config
    mock_gwc.return_value = {
        'iib_registry': 'registry.io',
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
        'iib_index_db_artifact_registry': 'artifact-registry.io',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }

    # Test - without overwrite_from_index_token
    build_containerized_rm.handle_containerized_rm_request(
        operators=operators,
        request_id=request_id,
        from_index=from_index,
        index_to_gitlab_push_map={'quay.io/namespace/index-image': 'https://gitlab.com/repo'},
    )

    # Verify MR was created
    mock_cmr.assert_called_once()
    commit_msg = mock_cmr.call_args[1]['commit_message']
    assert f'IIB: Remove operators for request {request_id}' in commit_msg
    assert 'Operators: test-operator' in commit_msg

    # Verify MR was closed
    mock_close_mr.assert_called_once()

    # Verify completion
    final_call = mock_srs.call_args_list[-1]
    assert final_call[0][1] == 'complete'


@pytest.mark.parametrize(
    'operators_in_db, should_call_opm_rm',
    [
        (set(), False),  # No operators in DB
        ({'operator1'}, True),  # Operators in DB
        ({'op1', 'op2'}, True),  # Multiple operators in DB
    ],
)
@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.containerized_utils._skopeo_copy')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.oras_utils._get_index_digest')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
def test_handle_containerized_rm_conditional_opm_rm(
    mock_merge_mr,
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_giap,
    mock_gid,
    mock_poa,
    mock_gwc,
    mock_srs_utils,
    mock_sc,
    mock_uiips,
    mock_cof,
    mock_rdc,
    mock_rbe,
    operators_in_db,
    should_call_opm_rm,
):
    """Test that opm_registry_rm_fbc is only called when operators exist in DB."""
    # Setup
    request_id = 3
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    # Mock temp directory
    temp_dir = '/tmp/iib-3-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    # Mock prepare_request_for_build
    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'token_value')
    mock_exists.return_value = True

    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir

    # Mock verify_operators_exists to return the parameterized operators_in_db
    mock_voe.return_value = (operators_in_db, os.path.join(artifact_dir, 'index.db'))

    # Mock opm_registry_rm_fbc
    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    # Mock MR creation and pipeline
    mock_cmr.return_value = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-3-v4.14',
    }
    mock_glcs.return_value = 'commit'
    mock_fpr.return_value = [{'metadata': {'name': 'pr'}}]
    mock_wfpc.return_value = {}
    mock_gpiu.return_value = 'image@sha'

    # Mock ORAS push related functions (conditionally used based on operators_in_db)
    mock_giap.return_value = 'reg/index-db:v4.14'
    mock_gid.return_value = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abc0'

    mock_gwc.return_value = {
        'iib_registry': 'reg',
        'iib_image_push_template': '{registry}/iib:{request_id}',
        'iib_index_db_artifact_registry': 'artifact-registry.io',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }

    # Test
    build_containerized_rm.handle_containerized_rm_request(
        operators=operators,
        request_id=request_id,
        from_index=from_index,
        overwrite_from_index=True,
        overwrite_from_index_token='user:token',
        index_to_gitlab_push_map={'quay.io/namespace/index': 'https://gitlab.com/repo'},
    )

    # Verify opm_registry_rm_fbc called only when operators exist in DB
    if should_call_opm_rm:
        mock_orrf.assert_called_once()
        mock_mcd.assert_called_once()
        mock_rename.assert_called_once()
    else:
        mock_orrf.assert_not_called()
        mock_mcd.assert_not_called()
        mock_rename.assert_not_called()


@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
def test_handle_containerized_rm_missing_git_mapping(
    mock_prfb,
    mock_uiibs,
    mock_opm,
    mock_tempdir,
    mock_srs,
    mock_rdc,
):
    """Test that missing git mapping raises error."""
    request_id = 4
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    temp_dir = '/tmp/iib-4-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    # Mock OPM to avoid version check
    mock_opm.opm_version = 'v1.28.0'

    # Test with empty git mapping
    with pytest.raises(IIBError, match='Git repository mapping not found'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            index_to_gitlab_push_map={},  # Empty mapping
        )

    # Test with None git mapping
    with pytest.raises(IIBError, match='Git repository mapping not found'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            index_to_gitlab_push_map=None,  # None mapping
        )


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
def test_handle_containerized_rm_missing_configs_dir(
    mock_srs_utils,
    mock_makedirs,
    mock_exists,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test that missing configs directory raises error."""
    request_id = 5
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    temp_dir = '/tmp/iib-5-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'value')

    # Mock exists to return False for configs directory
    mock_exists.return_value = False

    # Test
    with pytest.raises(IIBError, match='Catalogs directory not found'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            index_to_gitlab_push_map={'quay.io/namespace/index': 'https://gitlab.com/repo'},
        )

    # Verify cleanup was NOT called (error happens before try block)
    mock_cof.assert_not_called()


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
def test_handle_containerized_rm_missing_index_db(
    mock_srs_utils,
    mock_makedirs,
    mock_exists,
    mock_rmtree,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test that missing index.db file raises error."""
    request_id = 6
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    temp_dir = '/tmp/iib-6-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'value')

    # Mock pull_index_db_artifact to raise error about missing index.db
    mock_pida.side_effect = IIBError('Index.db file not found')

    # Test
    with pytest.raises(IIBError, match='Index.db file not found'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            index_to_gitlab_push_map={'quay.io/namespace/index': 'https://gitlab.com/repo'},
        )

    # Verify cleanup was NOT called (error happens before try block)
    mock_cof.assert_not_called()


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
def test_handle_containerized_rm_pipeline_failure(
    mock_srs_utils,
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test that pipeline failure triggers cleanup."""
    request_id = 7
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    temp_dir = '/tmp/iib-7-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'value')
    mock_exists.return_value = True

    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir
    mock_voe.return_value = ({'operator1'}, os.path.join(artifact_dir, 'index.db'))

    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    mock_cmr.return_value = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-7-v4.14',
    }
    mock_glcs.return_value = 'commit_sha'

    # Mock pipeline to raise error
    mock_fpr.side_effect = IIBError('Pipeline not found')

    # Test
    with pytest.raises(IIBError, match='Failed to remove operators'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            overwrite_from_index=True,
            overwrite_from_index_token='user:token',
            index_to_gitlab_push_map={'quay.io/namespace/index': 'https://gitlab.com/repo'},
        )

    # Verify cleanup was called
    mock_cof.assert_called_once()
    cleanup_call = mock_cof.call_args
    assert cleanup_call[1]['request_id'] == request_id
    assert 'Pipeline not found' in cleanup_call[1]['reason']


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.containerized_utils._skopeo_copy')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.oras_utils._get_index_digest')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
def test_handle_containerized_rm_with_index_db_push(
    mock_merge_mr,
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_giap,
    mock_gid,
    mock_poa,
    mock_gwc,
    mock_srs_utils,
    mock_sc,
    mock_uiips,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test that index.db is pushed when operators exist in DB and overwrite token is provided."""
    request_id = 8
    operators = ['operator1', 'operator2']
    from_index = 'quay.io/namespace/index-image:v4.14'
    overwrite_token = 'user:token'

    temp_dir = '/tmp/iib-8-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index-image@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'value')
    mock_exists.return_value = True

    artifact_dir = os.path.join(temp_dir, 'artifact')
    index_db_path = os.path.join(artifact_dir, 'index.db')
    mock_pida.return_value = artifact_dir

    # Operators exist in DB
    mock_voe.return_value = ({'operator1', 'operator2'}, index_db_path)

    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    mock_cmr.return_value = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-8-v4.14',
    }
    mock_glcs.return_value = 'commit'
    mock_fpr.return_value = [{'metadata': {'name': 'pr'}}]
    mock_wfpc.return_value = {}
    mock_gpiu.return_value = 'image@sha'

    # Mock ORAS push related functions
    mock_giap.return_value = 'registry.io/index-db:v4.14'
    mock_gid.return_value = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab00'

    mock_gwc.return_value = {
        'iib_registry': 'registry.io',
        'iib_image_push_template': '{registry}/iib:{request_id}',
        'iib_index_db_artifact_registry': 'artifact-registry.io',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }

    # Test
    build_containerized_rm.handle_containerized_rm_request(
        operators=operators,
        request_id=request_id,
        from_index=from_index,
        overwrite_from_index=True,
        overwrite_from_index_token=overwrite_token,
        index_to_gitlab_push_map={'quay.io/namespace/index-image': 'https://gitlab.com/repo'},
    )

    # Verify MR was merged after build (overwrite flow)
    mock_merge_mr.assert_called_once()

    # Verify index.db was pushed (2 times: request_id tag + current-artifact tag)
    assert mock_poa.call_count == 2

    # Verify the content key was resolved from the built output image
    mock_gid.assert_called_once()

    # Verify annotations were added
    first_push_call = mock_poa.call_args_list[0]
    assert 'annotations' in first_push_call[1]
    assert first_push_call[1]['annotations']['request_id'] == str(request_id)
    assert first_push_call[1]['annotations']['request_type'] == 'rm'


@pytest.mark.parametrize(
    'build_tags, expected_tag_count',
    [
        (None, 1),  # Only request_id
        (['latest'], 2),  # request_id + latest
        (['latest', 'v4.14'], 3),  # request_id + latest + v4.14
    ],
)
@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.containerized_utils._skopeo_copy')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.oras_utils._get_index_digest')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
def test_handle_containerized_rm_with_build_tags(
    mock_merge_mr,
    mock_srs_utils,
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_giap,
    mock_gid,
    mock_poa,
    mock_gwc,
    mock_sc,
    mock_uiips,
    mock_cof,
    mock_rdc,
    mock_rbe,
    build_tags,
    expected_tag_count,
):
    """Test that build_tags parameter results in correct number of skopeo copies."""
    request_id = 9
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    temp_dir = '/tmp/iib-9-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'value')
    mock_exists.return_value = True

    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir
    mock_voe.return_value = (set(), os.path.join(artifact_dir, 'index.db'))

    mock_cmr.return_value = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-9-v4.14',
    }
    mock_glcs.return_value = 'commit'
    mock_fpr.return_value = [{'metadata': {'name': 'pr'}}]
    mock_wfpc.return_value = {}
    mock_gpiu.return_value = 'image@sha'

    # Mock ORAS-related functions
    # (needed because push_index_db_artifact now called even with empty operators)
    mock_giap.return_value = 'registry.io/index-db:v4.14'
    mock_gid.return_value = 'abcdef0123456789abcdef0123456789abcdef0123456789abcdef01234567'

    mock_gwc.return_value = {
        'iib_registry': 'registry.io',
        'iib_image_push_template': '{registry}/iib:{request_id}',
        'iib_index_db_artifact_registry': 'artifact-registry.io',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }

    # Test
    build_containerized_rm.handle_containerized_rm_request(
        operators=operators,
        request_id=request_id,
        from_index=from_index,
        overwrite_from_index=True,
        overwrite_from_index_token='user:token',
        build_tags=build_tags,
        index_to_gitlab_push_map={'quay.io/namespace/index': 'https://gitlab.com/repo'},
    )

    # Verify skopeo_copy was called correct number of times
    assert mock_sc.call_count == expected_tag_count

    # Verify index.db was pushed
    # (now called even with empty operators since we removed operators_in_db check)
    assert mock_poa.call_count == 2  # request_id tag + v4.x tag (overwrite_from_index=True)


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.containerized_utils._skopeo_copy')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.push_oras_artifact')
@mock.patch('iib.workers.tasks.oras_utils._get_index_digest')
@mock.patch('iib.workers.tasks.containerized_utils.get_indexdb_artifact_pullspec')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.close_mr')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
def test_handle_containerized_rm_close_mr_failure_fails_request(
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_close_mr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_gid,
    mock_giap,
    mock_poa,
    mock_gwc,
    mock_srs_utils,
    mock_sc,
    mock_uiips,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """A successful build is not completed while its throw-away MR remains open."""
    request_id = 10
    operators = ['test-operator']
    from_index = 'quay.io/namespace/index-image:v4.14'

    temp_dir = '/tmp/iib-10-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc123',
        'from_index_resolved': 'quay.io/namespace/index-image@sha256:def456',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token_name', 'git_token')
    mock_exists.return_value = True

    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir
    mock_voe.return_value = ({'test-operator'}, os.path.join(artifact_dir, 'index.db'))

    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    mock_cmr.return_value = {'mr_url': 'https://gitlab.com/repo/-/merge_requests/1', 'mr_id': 1}
    mock_glcs.return_value = 'commit_sha_123'

    mock_fpr.return_value = [{'metadata': {'name': 'pr-456'}}]
    mock_wfpc.return_value = {'status': 'success'}
    mock_gpiu.return_value = 'quay.io/konflux/image@sha256:built'

    # Mock ORAS push related functions
    mock_giap.return_value = 'registry.io/index-db:v4.14'
    mock_gid.return_value = 'abcdef0123456789abcdef0123456789abcdef0123456789abcdef01234568'

    mock_gwc.return_value = {
        'iib_registry': 'registry.io',
        'iib_image_push_template': '{registry}/iib-build:{request_id}',
        'iib_index_db_artifact_registry': 'artifact-registry.io',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }

    # Mock close_mr to raise error
    mock_uiips.return_value = 'registry.io/iib-build@sha256:' + 'd' * 64
    mock_close_mr.side_effect = IIBError('Failed to close MR')

    with pytest.raises(IIBError, match='Failed to close MR'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            index_to_gitlab_push_map={'quay.io/namespace/index-image': 'https://gitlab.com/repo'},
        )

    mock_close_mr.assert_called_once()
    mock_cof.assert_not_called()
    assert all(call.args[1] != 'complete' for call in mock_srs.call_args_list)


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
def test_handle_containerized_rm_pipelinerun_missing_name(
    mock_srs_utils,
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_glcs,
    mock_fpr,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test error when pipelinerun metadata doesn't contain name."""
    request_id = 11
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    temp_dir = '/tmp/iib-11-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'value')
    mock_exists.return_value = True

    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir
    mock_voe.return_value = ({'operator1'}, os.path.join(artifact_dir, 'index.db'))

    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    mock_cmr.return_value = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-11-v4.14',
    }
    mock_glcs.return_value = 'commit'

    # Mock pipelinerun without 'name' in metadata
    mock_fpr.return_value = [{'metadata': {}}]  # Missing 'name' key

    # Test
    with pytest.raises(IIBError, match='Pipelinerun name not found'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            overwrite_from_index=True,
            overwrite_from_index_token='user:token',
            index_to_gitlab_push_map={'quay.io/namespace/index': 'https://gitlab.com/repo'},
        )

    # Verify cleanup was called
    mock_cof.assert_called_once()


@mock.patch('iib.workers.tasks.containerized_utils.remote_branch_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._skopeo_copy')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.get_worker_config')
@mock.patch('iib.workers.tasks.containerized_utils.get_pipelinerun_image_url')
@mock.patch('iib.workers.tasks.containerized_utils.wait_for_pipeline_completion')
@mock.patch('iib.workers.tasks.containerized_utils.find_pipelinerun')
@mock.patch('iib.workers.tasks.containerized_utils.get_last_commit_sha')
@mock.patch('iib.workers.tasks.containerized_utils.create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.containerized_utils.pull_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.containerized_utils.clone_git_repo')
@mock.patch('iib.workers.tasks.containerized_utils.get_git_token')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.containerized_utils.Path.exists')
@mock.patch('iib.workers.tasks.containerized_utils.Path.mkdir')
@mock.patch('iib.workers.tasks.containerized_utils.set_request_state')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
def test_handle_containerized_rm_missing_output_pull_spec(
    mock_merge_mr,
    mock_srs_utils,
    mock_makedirs,
    mock_exists,
    mock_copytree,
    mock_rmtree,
    mock_tempdir,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_ggt,
    mock_cgr,
    mock_rod,
    mock_pida,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_cmr,
    mock_glcs,
    mock_fpr,
    mock_wfpc,
    mock_gpiu,
    mock_gwc_utils,
    mock_gwc,
    mock_sc,
    mock_cof,
    mock_rdc,
    mock_rbe,
):
    """Test error when output_pull_spec is not set (defensive check)."""
    request_id = 12
    operators = ['operator1']
    from_index = 'quay.io/namespace/index:v4.14'

    temp_dir = '/tmp/iib-12-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }

    mock_opm.opm_version = 'v1.28.0'
    mock_ggt.return_value = ('token', 'value')
    mock_exists.return_value = True

    artifact_dir = os.path.join(temp_dir, 'artifact')
    mock_pida.return_value = artifact_dir
    mock_voe.return_value = (set(), os.path.join(artifact_dir, 'index.db'))

    mock_cmr.return_value = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-12-v4.14',
    }
    mock_glcs.return_value = 'commit'
    mock_fpr.return_value = [{'metadata': {'name': 'pr'}}]
    mock_wfpc.return_value = {}
    mock_gpiu.return_value = 'image@sha'

    # Mock worker config to return empty string for template (defensive edge case)
    # Need to mock both: one for containerized_utils and one for build_containerized_rm
    config_with_empty_template = {
        'iib_registry': 'registry.io',
        'iib_image_push_template': '',  # Empty template results in empty output_pull_spec
    }
    mock_gwc_utils.return_value = config_with_empty_template
    mock_gwc.return_value = config_with_empty_template

    # Test
    with pytest.raises(IIBError, match='output_pull_spec was not set'):
        build_containerized_rm.handle_containerized_rm_request(
            operators=operators,
            request_id=request_id,
            from_index=from_index,
            overwrite_from_index=True,
            overwrite_from_index_token='user:token',
            index_to_gitlab_push_map={'quay.io/namespace/index': 'https://gitlab.com/repo'},
        )

    # Verify cleanup was called
    mock_cof.assert_called_once()


@mock.patch('iib.workers.tasks.build_containerized_rm.reset_docker_config')
@mock.patch('iib.workers.tasks.build_containerized_rm.cleanup_on_failure')
@mock.patch('iib.workers.tasks.containerized_utils._update_index_image_pull_spec')
@mock.patch('iib.workers.tasks.containerized_utils.cleanup_merge_request_if_exists')
@mock.patch('iib.workers.tasks.containerized_utils.merge_mr_after_build')
@mock.patch('iib.workers.tasks.containerized_utils.push_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.replicate_image_to_tagged_destinations')
@mock.patch('iib.workers.tasks.build_containerized_rm.monitor_pipeline_and_extract_image')
@mock.patch('iib.workers.tasks.build_containerized_rm.git_commit_and_create_mr')
@mock.patch('iib.workers.tasks.build_containerized_rm.write_build_metadata')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_validate')
@mock.patch('iib.workers.tasks.build_containerized_rm.merge_catalogs_dirs')
@mock.patch('iib.workers.tasks.build_containerized_rm.opm_registry_rm_fbc')
@mock.patch('iib.workers.tasks.build_containerized_rm.verify_operators_exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.fetch_and_verify_index_db_artifact')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_build_sources')
@mock.patch('iib.workers.tasks.build_containerized_rm.remove_operator_deprecations')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.path.exists')
@mock.patch('iib.workers.tasks.build_containerized_rm.os.rename')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.rmtree')
@mock.patch('iib.workers.tasks.build_containerized_rm.shutil.copytree')
@mock.patch('iib.workers.tasks.build_containerized_rm.tempfile.TemporaryDirectory')
@mock.patch('iib.workers.tasks.build_containerized_rm._update_index_image_build_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.Opm')
@mock.patch('iib.workers.tasks.build_containerized_rm.prepare_request_for_build')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_request_state')
@mock.patch('iib.workers.tasks.build_containerized_rm.set_registry_token')
@pytest.mark.parametrize(
    'source_kind',
    (
        containerized_utils.BuildSourceKind.DIVERGENT,
        containerized_utils.BuildSourceKind.CHAINED,
    ),
)
def test_rm_nonmergeable_source_never_merges(
    mock_srt,
    mock_srs,
    mock_prfb,
    mock_opm,
    mock_uiibs,
    mock_tempdir,
    mock_copytree,
    mock_rmtree,
    mock_rename,
    mock_os_exists,
    mock_remove_deprecations,
    mock_prepare_sources,
    mock_fetch_index_db,
    mock_voe,
    mock_orrf,
    mock_mcd,
    mock_ov,
    mock_wbm,
    mock_git_commit,
    mock_monitor,
    mock_replicate,
    mock_push_index_db,
    mock_merge_mr,
    mock_cleanup_mr,
    mock_update_pull_spec,
    mock_cof,
    mock_rdc,
    source_kind,
    tmp_path,
):
    """Nonmergeable sources use their extracted index.db and never merge the MR."""
    request_id = 789
    operators = ['operator1']
    from_index = 'quay.io/namespace/index-image:v4.99'
    binary_image = 'registry.io/binary:latest'

    temp_dir = '/tmp/iib-789-test'
    mock_tempdir.return_value.__enter__.return_value = temp_dir

    mock_prfb.return_value = {
        'arches': {'amd64'},
        'binary_image_resolved': 'registry.io/binary@sha256:abc',
        'from_index_resolved': 'quay.io/namespace/index-image@sha256:def',
        'ocp_version': 'v4.14',
        'distribution_scope': 'prod',
    }
    mock_opm.opm_version = 'v1.28.0'
    mock_os_exists.return_value = True

    index_db_path = str(tmp_path / 'index.db')
    index_git_repo = 'https://gitlab.com/repo/x.git'
    local_git_repo_path = str(tmp_path / 'git_repo')
    localized_git_catalog_path = str(tmp_path / 'git_repo' / 'configs')
    mock_prepare_sources.return_value = containerized_utils.BuildSources(
        index_git_repo=index_git_repo,
        local_git_repo_path=local_git_repo_path,
        localized_git_catalog_path=localized_git_catalog_path,
        index_db_path=index_db_path,
        target_branch='v4.14',
        source_kind=source_kind,
    )

    mock_voe.return_value = ({'operator1'}, index_db_path)
    fbc_dir = os.path.join(temp_dir, 'fbc')
    mock_orrf.return_value = (fbc_dir, None)

    mr_details = {
        'mr_id': '1',
        'mr_url': 'https://gitlab.com/mr/1',
        'source_branch': 'iib-request-789-v4.14',
    }
    mock_git_commit.return_value = (mr_details, 'commit_sha_789')
    mock_monitor.return_value = 'quay.io/konflux/built-image@sha256:' + 'a' * 64
    mock_replicate.return_value = ['registry.example.com/final-image:789']
    resolved_output = 'registry.example.com/final-image@sha256:' + 'b' * 64
    mock_update_pull_spec.return_value = resolved_output
    mock_push_index_db.return_value = None
    publication = mock.Mock()
    publication.attach_mock(mock_update_pull_spec, 'metadata')
    publication.attach_mock(mock_push_index_db, 'artifact')
    publication.attach_mock(mock_cleanup_mr, 'close')

    build_containerized_rm.handle_containerized_rm_request(
        operators=operators,
        request_id=request_id,
        from_index=from_index,
        binary_image=binary_image,
        overwrite_from_index=True,
        overwrite_from_index_token='user:token',
        index_to_gitlab_push_map={'quay.io/namespace/index-image': index_git_repo},
    )

    # Divergent path uses the extracted index.db, never ORAS.
    mock_fetch_index_db.assert_not_called()

    # overwrite_from_index=True here: the divergent BuildSources bypasses Task 4's
    # entry-point overwrite rejection (mocked directly), so the ONLY thing that can
    # prevent a merge is the handler-level `sources.merge_allowed` guard. If
    # that guard were removed, this MR would be merged and this assertion would fail.
    mock_merge_mr.assert_not_called()
    mock_cleanup_mr.assert_called_once_with(mr_details, index_git_repo, raise_on_error=True)

    mock_orrf.assert_called_once()
    assert mock_orrf.call_args.kwargs['index_db_path'] == index_db_path
    mock_cof.assert_not_called()

    assert mock_push_index_db.call_args.kwargs['output_image'] == resolved_output
    assert [call[0] for call in publication.mock_calls] == ['metadata', 'artifact', 'close']
