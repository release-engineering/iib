# SPDX-License-Identifier: GPL-3.0-or-later
import hashlib
import json
import logging
import os
import stat
import subprocess
import textwrap
from pathlib import Path
from unittest import mock

import pytest

from iib.exceptions import ArtifactNotFoundError
from iib.exceptions import ExternalServiceError
from iib.exceptions import IIBError
from iib.workers.config import get_worker_config
from iib.workers.tasks import utils
from iib.workers.tasks.oras_utils import get_imagestream_artifact_pullspec


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_labels(mock_si):
    skopeo_rv = {'config': {'Labels': {'some_label': 'value'}}}
    mock_si.return_value = skopeo_rv
    assert utils.get_image_labels('some-image:latest') == skopeo_rv['config']['Labels']


@pytest.mark.parametrize('config_exists', (True, False))
@pytest.mark.parametrize('template_exists', (True, False))
@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists')
@mock.patch('os.symlink')
def test_reset_docker_config(
    mock_symlink, mock_exists, mock_remove, mock_expanduser, config_exists, template_exists
):
    mock_expanduser.return_value = '/home/iib-worker'
    if not config_exists:
        mock_remove.side_effect = FileNotFoundError()
    mock_exists.return_value = template_exists

    utils.reset_docker_config()

    mock_remove.assert_called_once_with('/home/iib-worker/.docker/config.json')
    if template_exists:
        mock_symlink.assert_called_once_with(
            '/home/iib-worker/.docker/config.json.template', '/home/iib-worker/.docker/config.json'
        )
    else:
        mock_symlink.assert_not_called()


@pytest.mark.parametrize('config_exists', (True, False))
@pytest.mark.parametrize('template_exists', (True, False))
@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_token(
    mock_rdc,
    mock_json_dump,
    mock_open,
    mock_exists,
    mock_remove,
    mock_expanduser,
    config_exists,
    template_exists,
):
    mock_expanduser.return_value = '/home/iib-worker'
    if not config_exists:
        mock_remove.side_effect = FileNotFoundError()
    mock_exists.return_value = template_exists
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"quay.io": {"auth": "IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIg'
            r'Zm9yIDkxMSEiIC0gSG9tZXIgSi4gU2ltcHNvbgo="}}}'
        )
    )

    with utils.set_registry_token('user:pass', 'registry.redhat.io/ns/repo:latest'):
        pass

    mock_remove.assert_called_once_with('/home/iib-worker/.docker/config.json')
    if template_exists:
        mock_open.assert_has_calls(
            (
                # _load_docker_config_auths reads the existing config to decide token scope
                mock.call('/home/iib-worker/.docker/config.json', 'r'),
                mock.call('/home/iib-worker/.docker/config.json.template', 'r'),
                mock.call('/home/iib-worker/.docker/config.json', 'w'),
            )
        )
        assert mock_open.call_count == 3
        assert mock_json_dump.call_args[0][0] == {
            'auths': {
                'quay.io': {
                    'auth': (
                        'IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIgZm9yIDkxMSEiIC0gSG9tZXIgSi'
                        '4gU2ltcHNvbgo='
                    )
                },
                'registry.redhat.io/ns': {'auth': 'dXNlcjpwYXNz'},
                'registry.redhat.io/ns/repo': {'auth': 'dXNlcjpwYXNz'},
            }
        }
    else:
        mock_open.assert_called_once_with('/home/iib-worker/.docker/config.json', 'w')
        assert mock_open.call_count == 1
        assert mock_json_dump.call_args[0][0] == {
            'auths': {
                'registry.redhat.io/ns': {'auth': 'dXNlcjpwYXNz'},
                'registry.redhat.io/ns/repo': {'auth': 'dXNlcjpwYXNz'},
            }
        }

    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists', return_value=True)
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_token_registry_only_auth_key(
    mock_rdc,
    mock_json_dump,
    mock_open,
    mock_exists,
    mock_remove,
    mock_expanduser,
):
    mock_expanduser.return_value = '/home/iib-worker'
    mock_open.side_effect = mock.mock_open(
        read_data=r'{"auths": {"quay.io": {"auth": "cXVheV90b2tlbg=="}}}'
    )

    with utils.set_registry_token('user:pass', 'localhost:5000/myimage:tag'):
        pass

    assert mock_json_dump.call_args[0][0]['auths'] == {
        'quay.io': {'auth': 'cXVheV90b2tlbg=='},
        'localhost:5000': {'auth': 'dXNlcjpwYXNz'},
    }
    mock_rdc.assert_called_once_with()


@pytest.mark.parametrize(
    'container_image, expected_auth_key',
    (
        pytest.param(
            'registry.redhat.io/ns/repo:latest',
            'registry.redhat.io/ns/repo',
            id='namespaced-with-tag',
        ),
        pytest.param(
            'registry.redhat.io/ns/repo@sha256:abc123deadbeef',
            'registry.redhat.io/ns/repo',
            id='namespaced-with-digest',
        ),
        pytest.param(
            'quay.io/org/index@sha256:deadbeef',
            'quay.io/org/index',
            id='namespaced-digest-only',
        ),
        pytest.param(
            'localhost:5000/myimage:tag',
            'localhost:5000',
            id='registry-without-namespace-tag',
        ),
        pytest.param(
            'localhost:5000/myimage@sha256:abc123',
            'localhost:5000',
            id='registry-without-namespace-digest',
        ),
        pytest.param(
            'myregistry.io:5000/',
            'myregistry.io:5000',
            id='registry-only',
        ),
    ),
)
def test_docker_auth_key_for_image(container_image, expected_auth_key):
    assert utils._docker_auth_key_for_image(container_image) == expected_auth_key


@pytest.mark.parametrize(
    'container_image',
    (
        pytest.param('ubuntu:latest', id='short-name-with-tag'),
        pytest.param('ubuntu', id='short-name-no-tag'),
        pytest.param('registry.redhat.io', id='bare-registry-host'),
        pytest.param('from-index:latest', id='test-short-name-with-tag'),
        pytest.param('from-index@sha256:bcdefg', id='test-short-name-with-digest'),
    ),
)
def test_docker_auth_key_for_image_unresolvable_registry(container_image):
    with pytest.raises(IIBError, match='Unable to determine the registry'):
        utils._docker_auth_key_for_image(container_image)


@mock.patch('iib.workers.tasks.utils.ImageName.parse')
def test_docker_auth_key_for_image_namespace_without_registry(mock_parse):
    mock_parse.return_value = mock.Mock(registry=None, namespace='ns', repo='repo')

    with pytest.raises(IIBError, match='Unable to determine the registry'):
        utils._docker_auth_key_for_image('ns/repo:latest')


@pytest.mark.parametrize('config_exists', (True, False))
@pytest.mark.parametrize('template_exists', (True, False))
@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_auths(
    mock_rdc,
    mock_json_dump,
    mock_open,
    mock_exists,
    mock_remove,
    mock_expanduser,
    config_exists,
    template_exists,
):
    mock_expanduser.return_value = '/home/iib-worker'
    if not config_exists:
        mock_remove.side_effect = FileNotFoundError()
    mock_exists.return_value = template_exists
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"quay.io": {"auth": "IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIg'
            r'Zm9yIDkxMSEiIC0gSG9tZXIgSi4gU2ltcHNvbgo="}, "quay.overwrite.io": '
            r'{"auth": "foo_bar"}}}'
        )
    )

    registry_auths = {
        'auths': {
            'registry.redhat.io': {'auth': 'YOLO'},
            'registry.redhat.stage.io': {'auth': 'YOLO_FOO'},
            'quay.overwrite.io': {'auth': 'YOLO_QUAY'},
        }
    }
    with utils.set_registry_auths(registry_auths):
        pass

    mock_remove.assert_called_once_with('/home/iib-worker/.docker/config.json')
    if template_exists:
        mock_open.assert_has_calls(
            (
                mock.call('/home/iib-worker/.docker/config.json.template', 'r'),
                mock.call('/home/iib-worker/.docker/config.json', 'w'),
            )
        )
        assert mock_open.call_count == 2
        assert mock_json_dump.call_args[0][0] == {
            'auths': {
                'quay.io': {
                    'auth': (
                        'IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIgZm9yIDkxMSEiIC0gSG9tZXIgSi'
                        '4gU2ltcHNvbgo='
                    )
                },
                'quay.overwrite.io': {'auth': 'YOLO_QUAY'},
                'registry.redhat.io': {'auth': 'YOLO'},
                'registry.redhat.stage.io': {'auth': 'YOLO_FOO'},
            }
        }
    else:
        mock_open.assert_called_once_with('/home/iib-worker/.docker/config.json', 'w')
        assert mock_open.call_count == 1
        assert mock_json_dump.call_args[0][0] == registry_auths

    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.path.exists', return_value=True)
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_token_append_overwrites_repo_auth(
    mock_rdc,
    mock_json_dump,
    mock_open,
    mock_exists,
    mock_expanduser,
):
    mock_expanduser.return_value = '/home/iib-worker'
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"registry.redhat.io": {"auth": "cmVnaXN0cnlfdG9rZW4="}, '
            r'"registry.redhat.io/ns": {"auth": "bmFtZXNwYWNlX3Rva2Vu"}, '
            r'"registry.redhat.io/ns/repo": {"auth": "b2xkX3Rva2Vu"}, '
            r'"quay.io": {"auth": "cXVheV90b2tlbg=="}}}'
        )
    )

    with utils.set_registry_token('user:pass', 'registry.redhat.io/ns/repo:latest', append=True):
        pass

    assert mock_json_dump.call_args[0][0]['auths'] == {
        'quay.io': {'auth': 'cXVheV90b2tlbg=='},
        'registry.redhat.io': {'auth': 'cmVnaXN0cnlfdG9rZW4='},
        'registry.redhat.io/ns': {'auth': 'bmFtZXNwYWNlX3Rva2Vu'},
        'registry.redhat.io/ns/repo': {'auth': 'dXNlcjpwYXNz'},
    }
    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.path.exists', return_value=True)
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_token_namespace_fallback_when_no_path_auth(
    mock_rdc,
    mock_json_dump,
    mock_open,
    mock_exists,
    mock_expanduser,
):
    """When from_index has no namespace/repo auth, also set namespace key (case 4)."""
    mock_expanduser.return_value = '/home/iib-worker'
    # Registry-only quay.io must not suppress namespace fallback — it often cannot pull a
    # private from_index that is only reachable via overwrite_from_index_token.
    mock_open.side_effect = mock.mock_open(
        read_data=r'{"auths": {"quay.io": {"auth": "cXVheabcdef"}}}'
    )

    with utils.set_registry_token(
        'user:pass',
        'quay.io/ns/certified-index:v4.14',
        append=True,
    ):
        pass

    assert mock_json_dump.call_args[0][0]['auths'] == {
        'quay.io': {'auth': 'cXVheabcdef'},
        'quay.io/ns': {'auth': 'dXNlcjpwYXNz'},
        'quay.io/ns/certified-index': {'auth': 'dXNlcjpwYXNz'},
    }
    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.path.exists', return_value=True)
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_token_no_namespace_fallback_when_namespace_auth_exists(
    mock_rdc,
    mock_json_dump,
    mock_open,
    mock_exists,
    mock_expanduser,
):
    """Namespace template auth must be preserved (case 3) — do not overwrite it."""
    mock_expanduser.return_value = '/home/iib-worker'
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"quay.io/ns": {"auth": "bmFtZXNqwertyui"}, '
            r'"quay.io": {"auth": "cXVheabcdef"}}}'
        )
    )

    with utils.set_registry_token(
        'user:pass',
        'quay.io/ns/community-index:v4.13',
        append=True,
    ):
        pass

    assert mock_json_dump.call_args[0][0]['auths'] == {
        'quay.io': {'auth': 'cXVheabcdef'},
        'quay.io/ns': {'auth': 'bmFtZXNqwertyui'},
        'quay.io/ns/community-index': {'auth': 'dXNlcjpwYXNz'},
    }
    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.path.exists', return_value=True)
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_token_multiple_images(
    mock_rdc,
    mock_json_dump,
    mock_open,
    mock_exists,
    mock_expanduser,
):
    mock_expanduser.return_value = '/home/iib-worker'
    mock_open.side_effect = mock.mock_open(
        read_data=r'{"auths": {"quay.io": {"auth": "cXVheabcdef"}}}'
    )

    with utils.set_registry_token(
        'user:pass',
        [
            'quay.io/ns/bundle-a:1.0',
            'quay.io/ns/bundle-b:2.0',
        ],
        append=True,
    ):
        pass

    # Registry-only covering does not suppress namespace fallback for either image.
    assert mock_json_dump.call_args[0][0]['auths'] == {
        'quay.io': {'auth': 'cXVheabcdef'},
        'quay.io/ns': {'auth': 'dXNlcjpwYXNz'},
        'quay.io/ns/bundle-a': {'auth': 'dXNlcjpwYXNz'},
        'quay.io/ns/bundle-b': {'auth': 'dXNlcjpwYXNz'},
    }
    mock_rdc.assert_called_once_with()


@pytest.mark.parametrize(
    'container_image, expected_keys',
    (
        pytest.param(
            'quay.io/ns/ack-controller:1.10.2',
            [
                'quay.io/ns/ack-controller',
                'quay.io/ns',
                'quay.io',
            ],
            id='namespaced-repo',
        ),
        pytest.param(
            'localhost:5000/myimage:tag',
            ['localhost:5000'],
            id='registry-without-namespace',
        ),
    ),
)
def test_docker_auth_keys_covering_image(container_image, expected_keys):
    assert utils._docker_auth_keys_covering_image(container_image) == expected_keys


@mock.patch('iib.workers.tasks.utils.os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
def test_load_docker_config_auths(mock_open, mock_exists):
    mock_exists.return_value = True
    mock_open.side_effect = mock.mock_open(
        read_data=json.dumps({'auths': {'quay.io/ns': {'auth': 'token'}}})
    )

    assert utils._load_docker_config_auths() == {'quay.io/ns': {'auth': 'token'}}


@mock.patch('iib.workers.tasks.utils.os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
def test_load_docker_config_auths_raises_on_unreadable_config(mock_open, mock_exists):
    # A config that exists but cannot be parsed must fail loudly rather than be treated as
    # "no auths", which would broaden overwrite-token stamping.
    mock_exists.return_value = True
    mock_open.side_effect = mock.mock_open(read_data='not valid json')

    with pytest.raises(IIBError, match='Failed to read Docker config auths'):
        utils._load_docker_config_auths()


@mock.patch('iib.workers.tasks.utils._load_docker_config_auths')
def test_get_images_needing_overwrite_token(mock_load_auths):
    from_index = 'quay.io/ns/comm-pending413:v4.13'
    covered_image = 'quay.io/ns/ack-controller:1.10.2'
    uncovered_image = 'quay.io/ns/other-bundle:1.0'
    other_namespace_image = 'quay.io/public/bundle:1.0'
    other_registry_image = 'registry.redhat.io/org/bundle:1.0'

    # Repo-level auth covers only one image
    mock_load_auths.return_value = {
        'quay.io/ns/ack-controller': {'auth': 'repo_token'},
    }

    assert utils.get_images_needing_overwrite_token(
        from_index,
        [covered_image, uncovered_image, other_namespace_image, other_registry_image],
    ) == [uncovered_image]

    # Namespace-level auth covers all images under quay.io/ns
    mock_load_auths.return_value = {
        'quay.io/ns': {'auth': 'namespace_token'},
    }
    assert (
        utils.get_images_needing_overwrite_token(
            from_index,
            [covered_image, uncovered_image, other_namespace_image, other_registry_image],
        )
        == []
    )

    # Registry-only auth does not cover namespaced images (case 3 / overwrite token path)
    mock_load_auths.return_value = {
        'quay.io': {'auth': 'registry_token'},
    }
    assert utils.get_images_needing_overwrite_token(
        from_index,
        [covered_image, uncovered_image, other_namespace_image, other_registry_image],
    ) == [covered_image, uncovered_image]

    # No covering auth: only same-namespace images need the overwrite token
    # (not other namespaces on the same registry — avoids breaking public pulls)
    mock_load_auths.return_value = {}
    assert utils.get_images_needing_overwrite_token(
        from_index,
        [covered_image, uncovered_image, other_namespace_image, other_registry_image],
    ) == [covered_image, uncovered_image]

    assert utils.get_images_needing_overwrite_token(None, [covered_image]) == []
    assert utils.get_images_needing_overwrite_token(from_index, []) == []


@mock.patch('os.remove')
def test_set_registry_token_null_token(mock_remove):
    with utils.set_registry_token(None, 'quay.io/ns/repo:latest'):
        pass

    mock_remove.assert_not_called()


@mock.patch('os.remove')
def test_set_container_image_null(mock_remove):
    with utils.set_registry_token('token_username:token_pass', None):
        pass

    mock_remove.assert_not_called()


@mock.patch('os.remove')
def test_set_registry_token_empty_image_list(mock_remove):
    with utils.set_registry_token('token_username:token_pass', []):
        pass

    mock_remove.assert_not_called()


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd(mock_sub_run):
    mock_rv = mock.Mock()
    mock_rv.returncode = 0
    mock_sub_run.return_value = mock_rv

    utils.run_cmd(['echo', 'hello world'], {'cwd': '/some/path'})

    mock_sub_run.assert_called_once()


@pytest.mark.parametrize('exc_msg', (None, 'Houston, we have a problem!'))
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed(mock_sub_run, exc_msg):
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = 'some failure'
    mock_sub_run.return_value = mock_rv

    expected_exc = exc_msg or 'An unexpected error occurred'
    with pytest.raises(IIBError, match=expected_exc):
        utils.run_cmd(['echo', 'hello'], exc_msg=exc_msg)

    mock_sub_run.assert_called_once()


@mock.patch('iib.workers.tasks.utils.subprocess.run')
@pytest.mark.parametrize('protocol', ('https', 'ftp', 'custom+proto'))
def test_run_cmd_failed_sanitizes_url_credentials(mock_sub_run, caplog, protocol):
    git_logger = logging.getLogger('iib.workers.tasks.utils')
    git_logger.disabled = False
    git_logger.setLevel(logging.DEBUG)

    secret = 'gitlab-secret-token'
    remote_url = f'{protocol}://token-name:{secret}@gitlab.example.com/group/repo.git'
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = f"fatal: unable to access '{remote_url}': early EOF"
    mock_sub_run.return_value = mock_rv

    with pytest.raises(IIBError):
        utils.run_cmd(['git', 'clone', remote_url, '/tmp/repo'])

    assert secret not in caplog.text
    assert f'{protocol}://*****:*******@gitlab.example.com/group/repo.git' in caplog.text


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_sanitizes_url_credentials_with_at_in_token(mock_sub_run, caplog):
    git_logger = logging.getLogger('iib.workers.tasks.utils')
    git_logger.disabled = False
    git_logger.setLevel(logging.DEBUG)

    secret = 'gitlab-token-part1@part2'
    remote_url = f'https://token-name:{secret}@gitlab.example.com/group/repo.git'
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = f"fatal: unable to access '{remote_url}': early EOF"
    mock_sub_run.return_value = mock_rv

    with pytest.raises(IIBError):
        utils.run_cmd(['git', 'clone', remote_url, '/tmp/repo'])

    assert secret not in caplog.text
    assert 'part2@gitlab.example.com' not in caplog.text
    assert 'https://*****:*******@gitlab.example.com/group/repo.git' in caplog.text


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_opm_error_sanitizes_credentials(mock_sub_run, caplog):
    secret = 'registry-secret-token'
    remote_url = f'https://registry-user:{secret}@registry.example.com/catalog/image'
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = f'Error: failed to pull {remote_url}'
    mock_sub_run.return_value = mock_rv

    with pytest.raises(IIBError) as exc_info:
        utils.run_cmd(['opm-v1.26.4', 'render', '/tmp/configs'])

    assert secret not in str(exc_info.value)
    assert secret not in caplog.text
    assert 'https://*****:*******@registry.example.com/catalog/image' in str(exc_info.value)


def test_sanitize_log_text_preserves_container_image_digest():
    image = 'docker://registry.example.com/group/image@sha256:deadbeef'

    assert utils.sanitize_log_text(image) == image


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_opm(mock_sub_run):
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = textwrap.dedent(
        '''
        time="2020-05-12T15:42:19Z" level=info msg="loading bundle file" dir=bundle_tmp775962984/manifests file=serverstatusrequest.crd.yaml load=bundle
        time="2020-05-12T15:42:19Z" level=info msg="loading bundle file" dir=bundle_tmp775962984/manifests file=volumesnapshotlocation.crd.yaml load=bundle
        time="2020-05-12T15:42:19Z" level=error msg="permissive mode disabled" bundles="[registry/namespace/bundle:v1.0-14]" error="error loading bundle from image: Error adding package error loading bundle into db: cam-operator.v1.0.1 specifies replacement that couldn't be found"
        Error: error loading bundle from image: Error adding package error loading bundle into db: cam-operator.v1.0.1 specifies replacement that couldn't be found
        Usage:
          opm index add [flags]

        Examples:
          # Create an index image from scratch with a single bundle image
          opm index add --bundles quay.io/operator-framework/operator-bundle-prometheus@sha256:a3ee653ffa8a0d2bbb2fabb150a94da6e878b6e9eb07defd40dc884effde11a0 --tag quay.io/operator-framework/monitoring:1.0.0

          # Add a single bundle image to an index image
          opm index add --bundles quay.io/operator-framework/operator-bundle-prometheus:0.15.0 --from-index quay.io/operator-framework/monitoring:1.0.0 --tag quay.io/operator-framework/monitoring:1.0.1

          # Add multiple bundles to an index and generate a Dockerfile instead of an image
          opm index add --bundles quay.io/operator-framework/operator-bundle-prometheus:0.15.0,quay.io/operator-framework/operator-bundle-prometheus:0.22.2 --generate

        Flags:
          -i, --binary-image opm        container image for on-image opm command
          -b, --bundles strings         comma separated list of bundles to add
          -c, --container-tool string   tool to interact with container images (save, build, etc.). One of: [docker, podman] (default "podman")
          -f, --from-index string       previous index to add to
              --generate                if enabled, just creates the dockerfile and saves it to local disk
          -h, --help                    help for add
              --mode string             graph update mode that defines how channel graphs are updated. One of: [replaces, semver, semver-skippatch] (default "replaces")
          -d, --out-dockerfile string   if generating the dockerfile, this flag is used to (optionally) specify a dockerfile name
              --permissive              allow registry load errors
              --skip-tls                skip TLS certificate verification for container image registries while pulling bundles
          -t, --tag string              custom tag for container image being built
        '''  # noqa: E501
    )
    mock_sub_run.return_value = mock_rv

    expected_exc = (
        'Failed to add the bundles to the index image: error loading bundle from image: Error '
        'adding package error loading bundle into db: cam-operator.v1.0.1 specifies replacement '
        'that couldn\'t be found'
    )
    with pytest.raises(IIBError, match=expected_exc):
        utils.run_cmd(
            ['opm', 'index', 'add', '--generate', '--bundles', 'quay.io/ns/some_bundle:v1.0'],
            exc_msg='Failed to add the bundles to the index image',
        )

    mock_sub_run.assert_called_once()


@pytest.mark.parametrize(
    'expected_exc, subprocess_stderr',
    [
        (
            r'Failed build the index image:.*error creating build container: 503 \(Service Unavailable\)',  # noqa: E501
            textwrap.dedent(
                '''
                2021-12-14 08:52:39,144 iib.workers.tasks.utils DEBUG utils.run_cmd Running the command "buildah bud --no-cache --override-arch s390x --arch s390x -t iib-build:56056-s390x -f /tmp/iib-ozo81z6o/index.Dockerfile"
                2021-12-14 08:55:10,212 iib.workers.tasks.utils ERROR utils.run_cmd The command "buildah bud --no-cache --override-arch s390x --arch s390x -t iib-build:56056-s390x -f /tmp/iib-ozo81z6o/index.Dockerfile" failed with: Trying to pull registry.redhat.io/openshift4/ose-operator-registry@sha256:72498731bbea4307178f9d0d237bf2a8439bfa8f580f87c35e5a73cb1c854bd6...
                Copying blob sha256:27cb39a08c6eb46426e92622c4edea9b9b8495b2401d02c773e239dd40d99a22
                error creating build container: reading blob sha256:3224b0f72681ebcfaec3c51b3d7efe187a5cab0355b4bbe6cffadde0d17d2292: Error fetching blob: invalid status code from registry 503 (Service Unavailable)
                time="2021-12-14T08:55:10-05:00" level=error msg="exit status 125"
                '''  # noqa: E501
            ),
        ),
        (
            r'Failed build the index image:.*Error: creating build container: 403*',  # noqa: E501
            textwrap.dedent(
                '''
                2024-06-11 19:04:08,138 iib.workers.tasks.utils ForkPoolWorker-1 request-747062 ERROR utils.run_cmd The command "buildah bud --no-cache --format docker --override-arch s390x --arch s390x -t iib-build:747062-s390x -f /tmp/iib-747062-07egql8m/index.Dockerfile" failed with: Trying to pull registry.redhat.io/openshift4/ose-operator-registry-rhel9@sha256:aac890c29ef6edaa1d6638317092dc2d5d1a9fc5df46b6062ce8bcc0ea989c4c...
                Getting image source signatures
                Checking if image destination supports signatures
                Copying blob sha256:f52cfa00cc82020101ac00f306023fe78eda99085d22340609a9d50150e6edcc
                Copying blob sha256:91099ff70275e18e655c106c5d32457324ec2034d469034f6854ed87a606112b
                Copying blob sha256:0345bfccf591ab7a2142b477d22724da32fe1b6603f21c55d0e506ae002b30f0
                Copying blob sha256:027a9318e57ac4ed3664dd281f53fd1ec3973bc22932cc639267a1df1c93c773
                Error: creating build container: copying system image from manifest list: reading blob sha256:f52cfa00cc82020101ac00f306023fe78eda99085d22340609a9d50150e6edcc: fetching blob: StatusCode: 403, ""
                '''  # noqa: E501
            ),
        ),
        (
            r'Failed build the index image:.*read/write on closed pipe',
            textwrap.dedent(
                '''
                2024-04-25 15:46:56,754 iib.workers.tasks.utils ForkPoolWorker-1 request-715681 ERROR utils.run_cmd The command "buildah bud --no-cache --format docker --override-arch arm64 --arch arm64 -t iib-build:715681-arm64 -f /tmp/iib-715681-h8oqqbe6/index.Dockerfile" failed with: Trying to pull registry.redhat.io/openshift4/ose-operator-registry@sha256:26ebec42ba8d632ac9e2b7af92eba447c90f1d864d93481ac44d092e003600db...
                time="2024-04-25T15:46:56Z" level=error msg="Can't add file /home/iib-worker-cvp-parallel-2/.local/share/containers/storage/overlay/5a5a673222a5bde8d43d28bcab6665b4921a62ec34de97a2f170a1a46774169e/diff/tmp/cache/cache/advanced-cluster-management_release-2.7_advanced-cluster-management.v2.7.2.json to tar: io: read/write on closed pipe"
                time="2024-04-25T15:46:56Z" level=error msg="io: read/write on closed pipe"
                time="2024-04-25T15:46:56Z" level=error msg="Can't close tar writer: io: read/write on closed pipe"
                Error: committing container for step to file: io: read/write on closed pipe
                '''  # noqa: E501
            ),
        ),
    ],
)
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_buildah(mock_sub_run, expected_exc, subprocess_stderr):
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = subprocess_stderr
    mock_sub_run.return_value = mock_rv

    with pytest.raises(ExternalServiceError, match=expected_exc):
        utils.run_cmd(
            [
                'buildah',
                'bud',
                '--no-cache',
                '--format',
                'docker',
                '--override-arch',
                's390x',
                '--arch',
                's390x',
                '-t',
                'iib-build:56056-s390x',
                '-f',
                '/tmp/iib-ozo81z6o/index.Dockerfile',
            ],
            exc_msg='Failed build the index image',
        )

    mock_sub_run.assert_called_once()


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_buildah_manifest_rm(mock_sub_run):
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = textwrap.dedent(
        '''
        1 error occurred:
            * something: image not known
        '''  # noqa: E501
    )
    mock_sub_run.return_value = mock_rv

    expected_exc = 'Manifest list not found locally.'
    with pytest.raises(IIBError, match=expected_exc):
        utils.run_cmd(
            ['buildah', 'manifest', 'rm', 'something'],
            exc_msg='Failed to remove local manifest list. something does not exist',
        )

    mock_sub_run.assert_called_once()


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_buildah_registry_unavailable(mock_sub_run: mock.MagicMock) -> None:
    mock_rv: mock.Mock = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = textwrap.dedent(
        '''
        error creating build container: 
        Error determining manifest MIME type for docker://registry.redhat.io/openshift4/ose-operator-registry@sha256:8f3d471eccaad18e61fe6326c544cfcfaff35c012c6d5c4da01cbe887e03b904: 
        Error reading manifest sha256:db6fd9f033865da55ab2e4647ae283a51556cd11ef4241361ac04cb05b5ef795 in registry.redhat.io/openshift4/ose-operator-registry: 
        received unexpected HTTP status: 503 Service Unavailable
        '''  # noqa: E501 W291
    ).replace('\n', '')
    mock_sub_run.return_value = mock_rv

    expected_exc: str = 'error creating build container: 503 Service Unavailable'
    with pytest.raises(ExternalServiceError, match=expected_exc):
        utils.run_cmd(
            [
                'buildah',
                'bud',
                '--no-cache',
                '--format',
                'docker',
                '--override-arch',
                'amd64',
                '--arch',
                'amd64',
                '-t',
                'foo',
                '-f',
                'bar',
            ],
            exc_msg='Failed to build the container image on the arch amd64',
        )

    mock_sub_run.assert_called_once()


@pytest.mark.parametrize(
    'subprocess_stderr',
    (
        'Error: quay.io/iib/index-db:idb-abc123: not found',
        'Error: failed to resolve quay.io/iib/index-db:idb-abc123: not found',
        'Error response from registry: quay.io/iib/index-db:idb-abc123: not found',
        (
            'Error: unexpected status code 404: MANIFEST_UNKNOWN: manifest unknown; '
            'map[Tag:idb-abc123]'
        ),
        'Error: NAME_UNKNOWN: repository name not known to registry',
    ),
)
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_oras_pull_artifact_missing(mock_sub_run, subprocess_stderr):
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = subprocess_stderr
    mock_sub_run.return_value = mock_rv

    with pytest.raises(ArtifactNotFoundError, match='Failed to pull OCI artifact'):
        utils.run_cmd(
            ['oras', 'pull', 'quay.io/iib/index-db:idb-abc123', '-o', '/tmp/somewhere'],
            exc_msg='Failed to pull OCI artifact quay.io/iib/index-db:idb-abc123',
        )

    mock_sub_run.assert_called_once()


@pytest.mark.parametrize(
    'subprocess_stderr',
    (
        'Error: unexpected status code 401: UNAUTHORIZED: authentication required',
        'Error: unexpected status code 403: DENIED: access forbidden',
        'Error: unexpected status code 503: Service Unavailable',
        'Error: BLOB_UNKNOWN: blob unknown to registry',
        'Error: unexpected status code 404: BLOB_UNKNOWN: blob unknown to registry',
        f'Error response from registry: sha256:{"a" * 64}: not found',
        'Error: recv failure: unexpected status: 404 Not Found',
        'Error: dial tcp: lookup quay.io: no such host',
        'Error: context deadline exceeded (Client.Timeout exceeded while awaiting headers)',
    ),
)
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_oras_pull_registry_error_is_not_artifact_missing(
    mock_sub_run, subprocess_stderr
):
    """A registry that cannot answer must not be reported as a missing artifact."""
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = subprocess_stderr
    mock_sub_run.return_value = mock_rv

    with pytest.raises(IIBError, match='Failed to pull OCI artifact') as exc_info:
        utils.run_cmd(
            ['oras', 'pull', 'quay.io/iib/index-db:idb-abc123', '-o', '/tmp/somewhere'],
            exc_msg='Failed to pull OCI artifact quay.io/iib/index-db:idb-abc123',
        )

    assert not isinstance(exc_info.value, ArtifactNotFoundError)
    mock_sub_run.assert_called_once()


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_failed_oras_push_is_never_artifact_missing(mock_sub_run):
    """'not found' on a push says nothing about whether the artifact was already there."""
    mock_rv = mock.Mock()
    mock_rv.returncode = 1
    mock_rv.stderr = 'Error: quay.io/iib/index-db:idb-abc123: not found'
    mock_sub_run.return_value = mock_rv

    with pytest.raises(IIBError, match='Failed to push') as exc_info:
        utils.run_cmd(
            ['oras', 'push', 'quay.io/iib/index-db:idb-abc123', 'index.db'],
            exc_msg='Failed to push OCI artifact quay.io/iib/index-db:idb-abc123',
        )

    assert not isinstance(exc_info.value, ArtifactNotFoundError)
    mock_sub_run.assert_called_once()


@pytest.mark.parametrize("protocol", ["https", "ssh", "git"])
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_run_cmd_git_clone_sanitized_success(mock_sub_run, protocol, caplog) -> None:
    # Setting the logging level via caplog.set_level is not sufficient. The flask
    # related settings from previous tests interfere with this.
    git_logger = logging.getLogger('iib.workers.tasks.utils')
    git_logger.disabled = False
    git_logger.setLevel(logging.DEBUG)

    # Setup subprocess mock
    mock_rv = mock.Mock()
    mock_rv.returncode = 0
    mock_sub_run.return_value = mock_rv
    default_args = {
        "universal_newlines": True,
        "encoding": 'utf-8',
        "stderr": subprocess.PIPE,
        "stdout": subprocess.PIPE,
    }

    # Setup run_cmd args
    secret_token = "super-secret-token"
    clone_uri = f"{protocol}://test-account:{secret_token}@fakerepo"
    full_cmd = ["git", "clone", clone_uri, "."]
    sanitized_cmd = f"git clone {protocol}://*****:*******@fakerepo ."
    expected_log_output = f'Running the command "{sanitized_cmd}"'

    # Test
    utils.run_cmd(full_cmd)

    mock_sub_run.assert_called_once_with(full_cmd, **default_args)
    assert expected_log_output in caplog.messages


@mock.patch('iib.workers.tasks.utils.get_worker_config')
@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_skopeo_inspect(mock_run_cmd, mock_get_worker_config):
    mock_get_worker_config.return_value.iib_skopeo_timeout = '30s'
    mock_get_worker_config.return_value.iib_skopeo_copy_timeout = '5m'
    mock_run_cmd.return_value = '{"Name": "some-image"}'
    image = 'docker://some-image:latest'
    rv = utils.skopeo_inspect(image)
    assert rv == {"Name": "some-image"}
    skopeo_args = mock_run_cmd.call_args[0][0]
    expected = ['skopeo', '--command-timeout', '30s', 'inspect', image]
    assert skopeo_args == expected


@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_podman_pull(mock_run_cmd):
    image = 'some-image:latest'
    utils.podman_pull(image)
    mock_run_cmd.assert_called_once_with(['podman', 'pull', image], exc_msg=mock.ANY)


@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_podman_pull_wait_retry(mock_run_cmd):
    image = 'some-image:latest'
    mock_run_cmd.side_effect = [IIBError("Foo"), None]
    utils.podman_pull(image)
    assert hasattr(utils.podman_pull.retry, "wait")
    assert mock_run_cmd.call_count == 2


@mock.patch('iib.workers.tasks.utils.run_cmd')
@mock.patch('iib.workers.tasks.utils.upload_file_to_s3_bucket')
def test_request_logger(mock_ufts3b, mock_runcmd, tmpdir):
    # Setting the logging level via caplog.set_level is not sufficient. The flask
    # related settings from previous tests interfere with this.
    utils_logger = logging.getLogger('iib.workers.tasks.utils')
    utils_logger.disabled = False
    utils_logger.setLevel(logging.DEBUG)

    logs_dir = tmpdir.join('logs')
    logs_dir.mkdir()
    config = get_worker_config()
    config.iib_request_logs_dir = str(logs_dir)
    config.iib_aws_s3_bucket_name = 's3-bucket'

    mock_runcmd.side_effects = [
        'Version: version.Version{OpmVersion:"v1.21.0", GitCommit:"9999f796", '
        'BuildDate:"2022-03-03T21:23:12Z", GoOs:"linux", GoArch:"amd64"}',
        'podman version 4.0.2',
        'buildah version 1.24.2 (image-spec 1.0.2-dev, runtime-spec 1.0.2-dev)',
    ]

    original_handlers_count = len(logging.getLogger().handlers)

    @utils.request_logger
    def mock_handler(spam, eggs, request_id, bacon):
        logging.getLogger('iib.workers.tasks.utils').info('this is a test')

    expected_message = (
        ' iib.workers.tasks.utils MainProcess request-{rid} '
        'INFO test_utils.mock_handler this is a test\n'
    )

    mock_handler('spam', 'eggs', 123, 'bacon')
    assert logs_dir.join('123.log').read().endswith(expected_message.format(rid=123))
    assert original_handlers_count == len(logging.getLogger().handlers)
    mock_ufts3b.assert_called_with(f'{logs_dir}/123.log', 'request_logs', '123.log')

    mock_handler('spam', 'eggs', bacon='bacon', request_id=321)
    assert logs_dir.join('321.log').read().endswith(expected_message.format(rid=321))
    assert original_handlers_count == len(logging.getLogger().handlers)
    mock_ufts3b.assert_called_with(f'{logs_dir}/321.log', 'request_logs', '321.log')

    assert mock_ufts3b.call_count == 2


def test_request_logger_no_request_id(tmpdir):
    logs_dir = tmpdir.join('logs')
    logs_dir.mkdir()
    get_worker_config().iib_request_logs_dir = str(logs_dir)

    @utils.request_logger
    def mock_handler(spam, eggs, request_id, bacon):
        raise ValueError('Handler executed unexpectedly')

    with pytest.raises(IIBError, match='Unable to get "request_id" from'):
        mock_handler('spam', 'eggs', None, 'bacon')

    assert not logs_dir.listdir()


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_digest_schema_2(mock_skopeo_inspect):
    """
    Tests the get_image_digest function for an image with schemaVersion 2.

    Verifies that the function correctly calculates the SHA256 digest from the raw JSON output.
    """
    # Simulate raw JSON output from skopeo inspect for schema v2
    raw_output = textwrap.dedent(
        """
        {
           "schemaVersion": 2,
           "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
           "config": {
              "mediaType": "application/vnd.docker.container.image.v1+json",
              "size": 5545,
              "digest": "sha256:720713e1a4410985aacd7008719efd13d8a32e76d08d34fca202a60ff43e516d"
           }
        }
        """
    ).strip()

    # Configure the mock object to return the raw output
    mock_skopeo_inspect.return_value = raw_output

    # Expected digest (SHA256 hash of the raw_output)
    expected_digest = f"sha256:{hashlib.sha256(raw_output.encode('utf-8')).hexdigest()}"

    # Run the function under test
    actual_digest = utils.get_image_digest("some-image:latest")

    # Verify that skopeo_inspect was called with the correct parameters
    mock_skopeo_inspect.assert_called_once_with(
        "docker://some-image:latest", "--raw", return_json=False
    )

    # Verify the result
    assert actual_digest == expected_digest


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_digest_schema_1(mock_skopeo_inspect):
    """
    Tests the get_image_digest function for an image with schemaVersion 1.

    Verifies that the function correctly returns the digest from the parsed JSON output
    (the second skopeo_inspect call).
    """
    # Simulate two different skopeo_inspect calls with different return values
    mock_skopeo_inspect.side_effect = [
        # First call (with --raw) to check the schema
        '{"schemaVersion": 1, "name": "repository/name"}',
        # Second call (without --raw) to get the digest
        {
            "Name": "registry.example.com/repository/name",
            "Digest": "sha256:expected-digest-from-skopeo-output",
        },
    ]

    # Expected digest from the second mock call
    expected_digest = "sha256:expected-digest-from-skopeo-output"

    # Run the function under test
    actual_digest = utils.get_image_digest("registry.example.com/repository/name:1.0.0")

    # Verify that the skopeo_inspect function was called twice with the correct parameters
    mock_skopeo_inspect.assert_has_calls(
        [
            mock.call(
                "docker://registry.example.com/repository/name:1.0.0", "--raw", return_json=False
            ),
            mock.call("docker://registry.example.com/repository/name:1.0.0"),
        ]
    )

    # Verify the result
    assert actual_digest == expected_digest


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_digest_invalid_json(mock_skopeo_inspect):
    """
    Tests get_image_digest for invalid JSON output.

    Verifies that the function correctly raises an error if the skopeo output is invalid.
    """
    # Simulate invalid JSON output
    mock_skopeo_inspect.return_value = "This is not valid JSON"

    # We expect the function to raise a ValueError (from json.loads)
    with pytest.raises(json.JSONDecodeError):
        utils.get_image_digest("invalid-image:latest")

    # Verify that skopeo_inspect was called
    mock_skopeo_inspect.assert_called_once()


@pytest.mark.parametrize(
    'pull_spec, expected',
    (
        (
            'quay.io/ns/image:8',
            (
                'quay.io/ns/image@sha256:3182d6cb9a6b9e31112cbe8c7b994d870bf0c8d7bed1b827af1f1c7e82'
                '8c568e'
            ),
        ),
        (
            'quay.io:443/ns/image:8',
            (
                'quay.io:443/ns/image@sha256:3182d6cb9a6b9e31112cbe8c7b994d870bf0c8d7bed1b827af1f1'
                'c7e828c568e'
            ),
        ),
        (
            (
                'quay.io/ns/image@sha256:3182d6cb9a6b9e31112cbe8c7b994d870bf0c8d7bed1b827af1f1c7e8'
                '28c568e'
            ),
            (
                'quay.io/ns/image@sha256:3182d6cb9a6b9e31112cbe8c7b994d870bf0c8d7bed1b827af1f1c7e82'
                '8c568e'
            ),
        ),
    ),
)
@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_resolved_image(mock_si, pull_spec, expected):
    mock_si.return_value = textwrap.dedent(
        '''
        {
           "schemaVersion": 2,
           "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
           "config": {
              "mediaType": "application/vnd.docker.container.image.v1+json",
              "size": 5545,
              "digest": "sha256:720713e1a4410985aacd7008719efd13d8a32e76d08d34fca202a60ff43e516d"
           },
           "layers": [
              {
                 "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                 "size": 76275160,
                 "digest": "sha256:a3ac36470b00df382448e79f7a749aa6833e4ac9cc90e3391f778820db9fa407"
              },
              {
                 "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                 "size": 1598,
                 "digest": "sha256:82a8f4ea76cb6f833c5f179b3e6eda9f2267ed8ac7d1bf652f88ac3e9cc453d1"
              },
              {
                 "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                 "size": 3500790,
                 "digest": "sha256:e1a6856f83e7ab214d6a8200d5fd22f2311e794c91c59eae3fd49699cbc4a14e"
              },
              {
                 "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                 "size": 8236572,
                 "digest": "sha256:c82b363416dcd84a2f1c292c3a85b21cbf01f5f2ee7f8b88f4dcfffe53ce549d"
              },
              {
                 "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                 "size": 92298818,
                 "digest": "sha256:8befc59eb9f1a3f40d3de0eccca8762c95800322c3a83fe40bbc0273df394ac1"
              }
           ]
        }
        '''  # noqa: E501
    ).strip('\n')
    rv = utils.get_resolved_image(pull_spec)
    assert rv == expected


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_resolved_image_manifest_list(mock_si):
    mock_si.return_value = (
        r'{"manifests":[{"digest":"sha256:9e0c275e0bcb495773b10a18e499985d782810e47b4fce076422acb4b'
        r'c3da3dd","mediaType":"application\/vnd.docker.distribution.manifest.v2+json","platform":'
        r'{"architecture":"amd64","os":"linux"},"size":529},{"digest":"sha256:85313b812ad747dd19cf1'
        r'8078795b576cc4ae9cd2ca2ccccd7b5c12722b2effd","mediaType":"application\/vnd.docker.distrib'
        r'ution.manifest.v2+json","platform":{"architecture":"arm64","os":"linux","variant":"v8"},"'
        r'size":529},{"digest":"sha256:567785922b920b35aee6a217f70433fd437b335ad45054743c960d1aaa14'
        r'3dcd","mediaType":"application\/vnd.docker.distribution.manifest.v2+json","platform":{"ar'
        r'chitecture":"ppc64le","os":"linux"},"size":529}],"mediaType":"application\/vnd.docker.dis'
        r'tribution.manifest.list.v2+json","schemaVersion":2}'
    )
    rv = utils.get_resolved_image('docker.io/library/centos:8')
    assert rv == (
        'docker.io/library/centos@sha256:fe8d824220415eed5477b63addf40fb06c3b049404242b31982106ac'
        '204f6700'
    )
    mock_si.assert_called_once_with(
        'docker://docker.io/library/centos:8', '--raw', return_json=False
    )


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_resolved_image_schema_1(mock_si):
    image_manifest_schema_1 = textwrap.dedent(
        """\
        {
           "schemaVersion": 1,
           "name": "repository/name",
           "tag": "1.0.0",
           "architecture": "amd64",
           "fsLayers": [],
           "history": [],
           "signatures": [
              {
                 "header": {},
                 "signature": "text-that-changes-per-request",
                 "protected": "spam"
              }
           ]
        }
        """
    )

    skopeo_output = {
        "Name": "registry.example.com/repository/name",
        "Tag": "1.0.0",
        "Digest": "sha256:aa6680b35f45cf0fd6fb5f417159257ba410a47b8fa20d37b4c7fcd4a564b3fb",
        "RepoTags": ["1.0.0", "latest"],
        "Created": "2019-12-04T06:41:46.3149046Z",
        "DockerVersion": "19.03.2",
        "Labels": {},
        "Architecture": "amd64",
        "Os": "linux",
        "Layers": [],
        "Env": [],
    }

    mock_si.side_effect = [image_manifest_schema_1, skopeo_output]
    rv = utils.get_resolved_image('registry.example.com/repository/name:1.0.0')
    assert rv == (
        'registry.example.com/repository/name@sha256:aa6680b35f45cf0fd6fb5f417159257ba410a47b8fa2'
        '0d37b4c7fcd4a564b3fb'
    )

    mock_si.assert_has_calls(
        [
            mock.call(
                'docker://registry.example.com/repository/name:1.0.0', '--raw', return_json=False
            ),
            mock.call('docker://registry.example.com/repository/name:1.0.0'),
        ]
    )


@pytest.mark.parametrize(
    'skopeo_inspect_rv, expected_response',
    (
        (
            {
                'mediaType': 'application/vnd.docker.distribution.manifest.list.v2+json',
                'manifests': [
                    {'platform': {'architecture': 'amd64'}, 'digest': 'arch_digest'},
                    {'platform': {'architecture': 's390x'}, 'digest': 'different_arch_digest'},
                ],
            },
            ['some_bundle@arch_digest'],
        ),
        (
            {
                'mediaType': 'application/vnd.docker.distribution.manifest.v2+json',
                'schemaVersion': 2,
            },
            ['some_bundle@manifest_digest'],
        ),
    ),
)
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_resolved_bundles_success(mock_si, mock_gri, skopeo_inspect_rv, expected_response):
    mock_si.return_value = skopeo_inspect_rv
    mock_gri.return_value = 'some_bundle@manifest_digest'
    response = utils.get_resolved_bundles(['some_bundle:1.2'])
    if skopeo_inspect_rv['mediaType'] == 'application/vnd.docker.distribution.manifest.v2+json':
        mock_gri.assert_called_once()
    else:
        mock_gri.assert_not_called()
    assert response == expected_response


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_resolved_bundles_failure(mock_si):
    skopeo_inspect_rv = {
        'mediaType': 'application/vnd.docker.distribution.notmanifest.v2+json',
        'schemaVersion': 1,
    }
    mock_si.return_value = skopeo_inspect_rv
    with pytest.raises(IIBError, match='.+ and schema version 1 is not supported by IIB.'):
        utils.get_resolved_bundles(['some_bundle@some_sha'])


@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_rasise_exception_on_none_mediatype_skopeo_inspect(mock_run_cmd):
    mock_run_cmd.return_value = '{"Name": "some-image"}'
    image = 'docker://some-image:latest'
    with pytest.raises(IIBError, match='mediaType not found'):
        utils.skopeo_inspect(image, '--raw', require_media_type=True)


@pytest.mark.parametrize(
    'pull_spec, expected',
    (
        ('quay.io/ns/repo:latest', 'quay.io/ns/repo'),
        ('quay.io/ns/repo@sha256:123456', 'quay.io/ns/repo'),
    ),
)
def test_get_container_image_name(pull_spec, expected):
    assert utils._get_container_image_name(pull_spec) == expected


@mock.patch('iib.workers.tasks.utils.get_resolved_bundles')
def testget_bundles_from_deprecation_list(mock_grb):
    present_bundles = [
        'quay.io/bundle1@sha256:123456',
        'quay.io/bundle2@sha256:987654',
        'quay.io/bundle3@sha256:not555',
    ]
    deprecation_list = [
        'quay.io/bundle1@sha256:123456',
        'quay.io/bundle2@sha256:987654',
        'quay.io/bundle4@sha256:1a2bcd',
    ]
    mock_grb.return_value = [
        'quay.io/bundle1@sha256:123456',
        'quay.io/bundle2@sha256:987654',
        'quay.io/bundle3@sha256:abcdef',
    ]
    deprecate_bundles = utils.get_bundles_from_deprecation_list(present_bundles, deprecation_list)
    assert deprecate_bundles == ['quay.io/bundle1@sha256:123456', 'quay.io/bundle2@sha256:987654']
    mock_grb.assert_called_once_with(deprecation_list)


@mock.patch('iib.workers.tasks.utils.get_image_label')
def test_get_operator_packages_from_deprecation_list(mock_get_image_label):
    mock_get_image_label.side_effect = ['lgallett-bundle', 'serverless-operator']
    deprecation_list = [
        'registry.example.com/lgallett-bundle@sha256:abc',
        'registry.example.com/serverless-operator@sha256:def',
    ]

    packages = utils.get_operator_packages_from_deprecation_list(deprecation_list)

    assert packages == ['lgallett-bundle', 'serverless-operator']


@mock.patch('iib.workers.tasks.utils.log')
@mock.patch('iib.workers.tasks.utils.get_image_label', return_value='')
def test_get_operator_packages_from_deprecation_list_missing_label(mock_get_image_label, mock_log):
    pull_spec = 'registry.example.com/unknown-bundle@sha256:abc'

    packages = utils.get_operator_packages_from_deprecation_list([pull_spec])

    assert packages == []
    mock_log.warning.assert_called_once()
    assert pull_spec in mock_log.warning.call_args[0][1]


@mock.patch('iib.workers.tasks.utils.get_operator_packages_from_deprecation_list')
@mock.patch('iib.workers.tasks.utils.shutil.rmtree')
def test_remove_deprecated_operators_from_git_catalog(mock_rmtree, mock_get_packages, tmpdir):
    catalog_path = tmpdir.mkdir('configs')
    package_dir = catalog_path.join('lgallett-bundle')
    package_dir.mkdir()
    mock_get_packages.return_value = ['lgallett-bundle']

    utils.remove_deprecated_operators_from_git_catalog(str(catalog_path), ['bundle@sha256:abc'])

    mock_rmtree.assert_called_once_with((Path(str(catalog_path)).resolve() / 'lgallett-bundle'))


@mock.patch('iib.workers.tasks.utils.shutil.rmtree')
@mock.patch('iib.workers.tasks.utils.get_image_label')
def test_remove_deprecated_operators_from_git_catalog_missing_package_dir(
    mock_get_image_label, mock_rmtree, tmpdir
):
    catalog_path = tmpdir.mkdir('configs')
    mock_get_image_label.return_value = 'lgallett-bundle'

    utils.remove_deprecated_operators_from_git_catalog(str(catalog_path), ['bundle@sha256:abc'])

    mock_rmtree.assert_not_called()


@mock.patch('iib.workers.tasks.utils.shutil.rmtree')
@mock.patch('iib.workers.tasks.utils.get_image_label')
def test_remove_deprecated_operators_from_git_catalog_rejects_path_traversal(
    mock_get_image_label, mock_rmtree, tmpdir
):
    catalog_path = tmpdir.mkdir('configs')
    outside_dir = tmpdir.mkdir('outside')
    mock_get_image_label.return_value = '../outside'

    utils.remove_deprecated_operators_from_git_catalog(str(catalog_path), ['bundle@sha256:abc'])

    mock_rmtree.assert_not_called()
    assert outside_dir.check(dir=True)


@pytest.mark.parametrize(
    'operator_package, expected',
    (
        ('lgallett-bundle', True),
        ('serverless-operator', True),
        ('amq7-amq-streams', True),
        ('a', True),
        ('', False),
        ('.', False),
        ('..', False),
        ('../outside', False),
        ('foo/bar', False),
        ('foo\\bar', False),
        ('foo..bar', False),
        ('UPPERCASE', False),
        ('foo_bar', False),
    ),
)
def test_is_safe_operator_package_name(operator_package, expected):
    assert utils._is_safe_operator_package_name(operator_package) is expected


@mock.patch('iib.workers.tasks.utils.log')
@mock.patch('iib.workers.tasks.utils.get_image_label')
def test_get_operator_packages_from_deprecation_list_rejects_unsafe_name(
    mock_get_image_label, mock_log
):
    mock_get_image_label.return_value = '../outside'

    packages = utils.get_operator_packages_from_deprecation_list(['bundle@sha256:abc'])

    assert packages == []
    mock_log.warning.assert_called_once()


def test_chmod_recursiverly(tmpdir):
    # Create a directory structure like this:
    # spam-dir/
    # └── eggs-dir
    #     ├── eggs-file
    #     ├── eggs-symlink -> spam-dir/eggs-dir/missing-file
    #     └── bacon-dir

    spam_dir = tmpdir.mkdir('spam-dir')
    eggs_dir = spam_dir.mkdir('eggs-dir')
    bacon_dir = eggs_dir.mkdir('bacon-dir')

    eggs_file = eggs_dir.join('eggs_file')
    eggs_file.write('')

    eggs_symlink = eggs_dir.join('eggs-symlink')
    missing_file = eggs_dir.join('missing-file')
    os.symlink(str(missing_file), str(eggs_symlink))
    assert not missing_file.exists()

    # Set the current file mode to some initial known values so we can verify
    # they're modified properly
    eggs_file.chmod(stat.S_IRWXU | stat.S_IRWXG | stat.S_IRWXO)
    bacon_dir.chmod(stat.S_IRUSR | stat.S_IRWXG)
    eggs_dir.chmod(stat.S_IRWXU)
    spam_dir.chmod(stat.S_IRUSR)

    expected_dir_mode = stat.S_IRUSR | stat.S_IXUSR | stat.S_IRGRP | stat.S_IXGRP
    expected_file_mode = stat.S_IRUSR | stat.S_IRGRP
    utils.chmod_recursively(spam_dir, dir_mode=expected_dir_mode, file_mode=expected_file_mode)

    def assert_mode(file_path, expected_mode):
        # The last three digits specify the file mode for user-group-others
        assert oct(os.stat(file_path).st_mode)[-3:] == oct(expected_mode)[-3:]

    assert_mode(eggs_file, expected_file_mode)
    assert_mode(bacon_dir, expected_dir_mode)
    assert_mode(eggs_dir, expected_dir_mode)
    assert_mode(bacon_dir, expected_dir_mode)


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_arches(mock_si):
    mock_si.return_value = {
        'mediaType': 'application/vnd.docker.distribution.manifest.list.v2+json',
        'manifests': [
            {'platform': {'architecture': 'amd64'}},
            {'platform': {'architecture': 's390x'}},
        ],
    }
    rv = utils.get_image_arches('image:latest')
    assert rv == {'amd64', 's390x'}


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_arches_manifest(mock_si):
    mock_si.side_effect = [
        {'mediaType': 'application/vnd.docker.distribution.manifest.v2+json'},
        {'architecture': 'amd64'},
    ]
    rv = utils.get_image_arches('image:latest')
    assert rv == {'amd64'}


@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_arches_not_manifest_list(mock_si):
    mock_si.return_value = {'mediaType': 'application/vnd.docker.distribution.notmanifest.v2+json'}
    with pytest.raises(IIBError, match='.+is neither a v2 manifest list nor a v2 manifest'):
        utils.get_image_arches('image:latest')


@pytest.mark.parametrize('label, expected', (('some_label', 'value'), ('not_there', '')))
@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_get_image_label(mock_si, label, expected):
    mock_si.return_value = {'config': {'Labels': {'some_label': 'value'}}}
    assert utils.get_image_label('some-image:latest', label) == expected


@pytest.mark.parametrize(
    'iib_required_labels', ({'com.redhat.delivery.operator.bundle': 'true'}, {})
)
@mock.patch('iib.workers.tasks.utils.get_worker_config')
@mock.patch('iib.workers.tasks.utils.get_image_labels')
def test_verify_labels(mock_gil, mock_gwc, iib_required_labels):
    mock_gwc.return_value = {'iib_required_labels': iib_required_labels}
    mock_gil.return_value = {'com.redhat.delivery.operator.bundle': 'true'}
    utils.verify_labels(['some-bundle:v1.0'])

    if iib_required_labels:
        mock_gil.assert_called_once()
    else:
        mock_gil.assert_not_called()


@mock.patch('iib.workers.tasks.utils.get_worker_config')
@mock.patch('iib.workers.tasks.utils.get_image_labels')
def test_verify_labels_fails(mock_gil, mock_gwc):
    mock_gwc.return_value = {'iib_required_labels': {'com.redhat.delivery.operator.bundle': 'true'}}
    mock_gil.return_value = {'lunch': 'pizza'}
    with pytest.raises(IIBError, match='som'):
        utils.verify_labels(['some-bundle:v1.0'])


@pytest.mark.parametrize(
    'add_arches, from_index, from_index_arches, bundles, binary_image,'
    'expected_bundle_mapping, distribution_scope, resolved_distribution_scope, binary_image_config',
    (
        ([], 'some-index:latest', {'amd64'}, None, 'binary-image:latest', {}, None, 'prod', {}),
        (['amd64', 's390x'], None, set(), None, 'binary-image:latest', {}, None, 'prod', {}),
        (
            ['amd64'],
            'some-index:latest',
            {'amd64'},
            None,
            'binary-image:latest',
            {},
            None,
            'prod',
            {},
        ),
        (
            ['amd64'],
            None,
            set(),
            ['quay.io/some-bundle:v1', 'quay.io/some-bundle2:v1'],
            None,
            {
                'some-bundle': ['quay.io/some-bundle:v1'],
                'some-bundle2': ['quay.io/some-bundle2:v1'],
            },
            None,
            'prod',
            {'prod': {'v4.5': 'binary-image:prod'}},
        ),
        (
            ['amd64'],
            'some-index:latest',
            set(),
            ['quay.io/some-bundle:v1', 'quay.io/some-bundle2:v1'],
            'binary-image:latest',
            {
                'some-bundle': ['quay.io/some-bundle:v1'],
                'some-bundle2': ['quay.io/some-bundle2:v1'],
            },
            None,
            'prod',
            {},
        ),
        (
            ['amd64'],
            'some-index:latest',
            set(),
            ['quay.io/some-bundle:v1', 'quay.io/some-bundle2:v1'],
            'binary-image:latest',
            {
                'some-bundle': ['quay.io/some-bundle:v1'],
                'some-bundle2': ['quay.io/some-bundle2:v1'],
            },
            None,
            'prod',
            {},
        ),
    ),
)
@mock.patch('iib.workers.tasks.build.set_request_state')
@mock.patch('iib.workers.tasks.utils.set_request_state')
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.get_image_arches')
@mock.patch('iib.workers.tasks.utils.get_image_label')
@mock.patch('iib.workers.tasks.build.update_request')
def test_prepare_request_for_build(
    mock_ur,
    mock_gil,
    mock_gia,
    mock_gri,
    mock_srs,
    mock_srs2,
    add_arches,
    from_index,
    from_index_arches,
    bundles,
    binary_image,
    expected_bundle_mapping,
    distribution_scope,
    resolved_distribution_scope,
    binary_image_config,
):
    binary_image_resolved = 'binary-image@sha256:abcdef'
    from_index_resolved = None
    expected_arches = set(add_arches) | from_index_arches
    expected_payload_keys = {'binary_image_resolved', 'state', 'state_reason'}
    gil_side_effect = []
    ocp_version = 'v4.5'
    if expected_bundle_mapping:
        expected_payload_keys.add('bundle_mapping')
    if from_index:
        from_index_name = from_index.split(':', 1)[0]
        from_index_resolved = f'{from_index_name}@sha256:bcdefg'
        index_resolved = f'{from_index_name}@sha256:abcdef1234'
        mock_gri.side_effect = [from_index_resolved, binary_image_resolved, index_resolved]
        mock_gia.side_effect = [from_index_arches, expected_arches]
        expected_payload_keys.add('from_index_resolved')
        gil_side_effect = ['v4.6', resolved_distribution_scope]
        ocp_version = 'v4.6'
    else:
        index_resolved = 'index-image@sha256:abcdef1234'
        mock_gri.side_effect = [binary_image_resolved, index_resolved]
        mock_gia.side_effect = [expected_arches]
        gil_side_effect = []

    if bundles:
        bundle_side_effects = [bundle.rsplit('/', 1)[1].split(':', 1)[0] for bundle in bundles]
        gil_side_effect.extend(bundle_side_effects)

    mock_gil.side_effect = gil_side_effect

    rv = utils.prepare_request_for_build(
        1,
        utils.RequestConfigAddRm(
            _binary_image=binary_image,
            from_index=from_index,
            overwrite_from_index_token=None,
            add_arches=add_arches,
            bundles=bundles,
            distribution_scope=distribution_scope,
            binary_image_config=binary_image_config,
        ),
    )

    if not binary_image:
        binary_image = 'binary-image:prod'

    assert rv == {
        'arches': expected_arches,
        'binary_image': binary_image,
        'binary_image_resolved': binary_image_resolved,
        'bundle_mapping': expected_bundle_mapping,
        'from_index_resolved': from_index_resolved,
        'ocp_version': ocp_version,
        # want to verify that the output is always lower cased.
        'distribution_scope': resolved_distribution_scope.lower(),
        'source_from_index_resolved': None,
        'source_ocp_version': 'v4.5',
        'target_index_resolved': None,
        'target_ocp_version': 'v4.6',
    }


@mock.patch('iib.workers.tasks.utils.set_request_state')
@mock.patch('iib.workers.tasks.utils.get_index_image_info')
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.get_image_arches')
def test_prepare_request_for_build_merge_index_img(mock_gia, mock_gri, mock_giii, mock_srs):
    from_index_image_info = {
        'resolved_from_index': None,
        'ocp_version': 'v4.5',
        'arches': set(),
        'resolved_distribution_scope': 'prod',
    }
    source_index_image_info = {
        'resolved_from_index': 'some_resolved_image@sha256',
        'ocp_version': 'v4.5',
        'arches': {'amd64'},
        'resolved_distribution_scope': 'stage',
    }

    target_index_info = {
        'resolved_from_index': 'some_other_image@sha256',
        'ocp_version': 'v4.9',
        'arches': {'amd64'},
        'resolved_distribution_scope': 'prod',
    }
    mock_giii.side_effect = [from_index_image_info, source_index_image_info, target_index_info]
    mock_gri.return_value = 'binary-image@sha256:12345'
    mock_gia.return_value = {'amd64'}
    rv = utils.prepare_request_for_build(
        1,
        utils.RequestConfigMerge(
            _binary_image='binary-image:tag',
            overwrite_target_index_token=None,
            source_from_index='some_source_index:tag',
            target_index='some_target_index:tag',
        ),
    )

    assert rv == {
        'arches': {'amd64'},
        'binary_image': 'binary-image:tag',
        'binary_image_resolved': 'binary-image@sha256:12345',
        'bundle_mapping': {},
        'from_index_resolved': None,
        'ocp_version': 'v4.5',
        'distribution_scope': 'prod',
        'source_ocp_version': 'v4.5',
        'source_from_index_resolved': 'some_resolved_image@sha256',
        'target_index_resolved': 'some_other_image@sha256',
        'target_ocp_version': 'v4.9',
    }


@pytest.mark.parametrize(
    'from_index, from_index_arches, bundles, binary_image,'
    'expected_bundle_mapping, distribution_scope, resolved_distribution_scope, binary_image_config',
    (
        (
            'some-index:latest',
            {'amd64'},
            None,
            'scratch',
            {},
            None,
            'prod',
            {'prod': {'v4.6': 'scratch'}},
        ),
        (None, set(), None, 'scratch', {}, None, 'prod', {'prod': {'v4.5': 'scratch'}}),
        (
            'some-index:latest',
            {'amd64'},
            None,
            '',
            {},
            None,
            'prod',
            {'prod': {'v4.6': 'scratch'}},
        ),
        (
            None,
            set(),
            ['quay.io/some-bundle:v1', 'quay.io/some-bundle2:v1'],
            None,
            {
                'some-bundle': ['quay.io/some-bundle:v1'],
                'some-bundle2': ['quay.io/some-bundle2:v1'],
            },
            None,
            'prod',
            {'prod': {'v4.5': 'scratch'}},
        ),
        (
            'some-index:latest',
            set(),
            ['quay.io/some-bundle:v1', 'quay.io/some-bundle2:v1'],
            '',
            {
                'some-bundle': ['quay.io/some-bundle:v1'],
                'some-bundle2': ['quay.io/some-bundle2:v1'],
            },
            None,
            'prod',
            {'prod': {'v4.6': 'scratch'}},
        ),
    ),
)
@mock.patch('iib.workers.tasks.build.set_request_state')
@mock.patch('iib.workers.tasks.utils.set_request_state')
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.get_image_arches')
@mock.patch('iib.workers.tasks.utils.get_image_label')
@mock.patch('iib.workers.tasks.build.update_request')
def test_prepare_request_for_build_binaryless(
    mock_ur,
    mock_gil,
    mock_gia,
    mock_gri,
    mock_srs,
    mock_srs2,
    from_index,
    from_index_arches,
    bundles,
    binary_image,
    expected_bundle_mapping,
    distribution_scope,
    resolved_distribution_scope,
    binary_image_config,
) -> None:
    binary_image_resolved = "scratch"
    from_index_resolved = None
    expected_payload_keys = {'binary_image_resolved', 'state', 'state_reason'}
    gil_side_effect = []
    ocp_version = 'v4.5'
    if expected_bundle_mapping:
        expected_payload_keys.add('bundle_mapping')
    if from_index:
        from_index_name = from_index.split(':', 1)[0]
        from_index_resolved = f'{from_index_name}@sha256:bcdefg'
        index_resolved = f'{from_index_name}@sha256:abcdef1234'
        mock_gri.side_effect = [from_index_resolved, binary_image_resolved, index_resolved]
        mock_gia.return_value = from_index_arches
        expected_payload_keys.add('from_index_resolved')
        gil_side_effect = ['v4.6', resolved_distribution_scope]
        ocp_version = 'v4.6'
    else:
        index_resolved = 'index-image@sha256:abcdef1234'
        mock_gri.side_effect = [binary_image_resolved, index_resolved]
        mock_gia.return_value = from_index_arches
        gil_side_effect = []

    if bundles:
        bundle_side_effects = [bundle.rsplit('/', 1)[1].split(':', 1)[0] for bundle in bundles]
        gil_side_effect.extend(bundle_side_effects)

    mock_gil.side_effect = gil_side_effect

    rv = utils.prepare_request_for_build(
        1,
        utils.RequestConfigAddRm(
            _binary_image=binary_image,
            from_index=from_index,
            overwrite_from_index_token=None,
            add_arches=["s390x"],
            bundles=bundles,
            distribution_scope="prod",
            binary_image_config=binary_image_config,
        ),
    )

    assert rv == {
        'arches': {'amd64'},
        'binary_image': "scratch",
        'binary_image_resolved': "scratch",
        'bundle_mapping': expected_bundle_mapping,
        'from_index_resolved': from_index_resolved,
        'ocp_version': ocp_version,
        # want to verify that the output is always lower cased.
        'distribution_scope': resolved_distribution_scope.lower(),
        'source_from_index_resolved': None,
        'source_ocp_version': 'v4.5',
        'target_index_resolved': None,
        'target_ocp_version': 'v4.6',
    }


@pytest.mark.parametrize(
    'from_index, binary_image, binary_image_config,error',
    (
        (
            'some-index:latest',
            'binary-image:latest',
            {'prod': {'v4.5': 'scratch'}},
            'The index image must be built as a binaryless for v4.5',
        ),
        (
            'some-index:latest',
            'scratch',
            {'prod': {'v4.5': 'binary-image:latest'}},
            'The index image should not be binaryless for v4.5',
        ),
    ),
)
@mock.patch('iib.workers.tasks.utils.set_request_state')
@mock.patch('iib.workers.tasks.utils.get_index_image_info')
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.get_image_arches')
def test_prepare_request_for_build_binaryless_invalid_conditions(
    mock_gia, mock_gri, mock_giii, mock_srs, from_index, binary_image, binary_image_config, error
) -> None:
    mock_giii.return_value = {
        'resolved_from_index': None,
        'ocp_version': 'v4.5',
        'arches': set(),
        'resolved_distribution_scope': 'prod',
    }
    mock_gri.return_value = 'scratch'
    mock_gia.return_value = {'amd64'}

    with pytest.raises(IIBError, match=error):
        utils.prepare_request_for_build(
            1,
            utils.RequestConfigAddRm(
                _binary_image=binary_image,
                from_index=from_index,
                overwrite_from_index_token=None,
                add_arches="amd64",
                bundles=['foo', 'bar'],
                distribution_scope="prod",
                binary_image_config=binary_image_config,
            ),
        )


@mock.patch('iib.workers.tasks.utils.set_request_state')
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.get_image_arches')
def test_prepare_request_for_build_no_arches(mock_gia, mock_gri, mock_srs):
    mock_gia.side_effect = [{'amd64'}]

    with pytest.raises(IIBError, match='No arches.+'):
        utils.prepare_request_for_build(
            1, utils.RequestConfigAddRm(_binary_image='binary-image:latest')
        )


@mock.patch('iib.workers.tasks.utils.set_request_state')
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.get_image_arches')
def test_prepare_request_for_build_binary_image_no_arch(mock_gia, mock_gri, mock_srs):
    mock_gia.side_effect = [{'amd64'}]

    expected = 'The binary image is not available for any of the following arches.+'
    with pytest.raises(IIBError, match=expected):
        utils.prepare_request_for_build(
            1, utils.RequestConfigAddRm(_binary_image='binary-image:latest', add_arches=['s390x'])
        )


@mock.patch('iib.workers.tasks.utils.set_request_state')
@mock.patch('iib.workers.tasks.utils.get_resolved_image')
@mock.patch('iib.workers.tasks.utils.get_image_arches')
def test_prepare_request_for_build_arches_not_subset(mock_gia, mock_gri, mock_srs, caplog):
    """When arches are not a subset of binary_image_arches but at least one is supported."""
    # Binary image supports only amd64; request asks for amd64 and s390x (one supported, one not)
    mock_gri.return_value = 'binary-image@sha256:abc123'
    mock_gia.return_value = {'amd64'}

    with caplog.at_level(logging.WARNING, logger='iib.workers.tasks.utils'):
        rv = utils.prepare_request_for_build(
            1,
            utils.RequestConfigAddRm(
                _binary_image='binary-image:latest',
                add_arches=['amd64', 's390x'],
            ),
        )

    # Warning is activated: building for supported arches only (code logs this when
    # arches are not a subset but some are supported)
    expected_msg = 'Building index images for the following supported arches: amd64'
    assert expected_msg in caplog.text

    # Message is logged as a WARNING from the expected logger
    warning_records = [
        r
        for r in caplog.records
        if r.levelname == 'WARNING' and r.name == 'iib.workers.tasks.utils'
    ]
    assert any(
        'Building index images for the following supported arches:' in r.getMessage()
        for r in warning_records
    )

    # Result is filtered to supported arches only
    assert rv['arches'] == {'amd64'}
    assert rv['binary_image_resolved'] == 'binary-image@sha256:abc123'


@pytest.mark.parametrize(
    'resolved_distribution_scope, distribution_scope, output, raise_exception',
    (
        ('prod', 'prod', 'prod', False),
        ('prod', 'stage', 'stage', False),
        ('prod', 'dev', 'dev', False),
        ('stage', 'stage', 'stage', False),
        ('stage', 'dev', 'dev', False),
        ('stage', None, 'stage', False),
        ('stage', 'prod', 'prod', True),
        ('dev', 'stage', 'prod', True),
        ('dev', 'prod', 'prod', True),
    ),
)
def test_validate_distribution_scope(
    resolved_distribution_scope, distribution_scope, output, raise_exception
):
    if raise_exception:
        expected = f'Cannot set "distribution_scope" to {distribution_scope.lower()} because from'
        f'index is already set to {resolved_distribution_scope.lower()}'
        with pytest.raises(IIBError, match=expected):
            utils._validate_distribution_scope(resolved_distribution_scope, distribution_scope)
    else:
        assert (
            utils._validate_distribution_scope(resolved_distribution_scope, distribution_scope)
            == output
        )


def test_get_binary_image_config_no_config_val():
    index_info = {
        'resolved_from_index': 'some_other_image@sha256',
        'ocp_version': 'v4.5',
        'arches': {'amd64'},
        'resolved_distribution_scope': 'prod',
    }
    b_img_cfg = {'prod': {'v4.6': 'binary_image'}}
    rc = utils.RequestConfig(distribution_scope="prod", binary_image_config=b_img_cfg)
    with pytest.raises(IIBError, match='IIB does not have a configured binary_image.+'):
        rc.binary_image(index_info, "prod")


@mock.patch('iib.workers.tasks.utils.get_bundle_json')
@mock.patch('iib.workers.tasks.utils.get_list_bundles')
@mock.patch('iib.workers.tasks.utils._add_property_to_index')
def test_add_max_ocp_version_property_empty_index(mock_apti, mock_glb, mock_gbj, tmpdir):
    mock_glb.return_value = []

    utils.add_max_ocp_version_property([], tmpdir)

    mock_gbj.assert_not_called()
    mock_apti.assert_not_called()


@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_auths_use_empty_config_config_exists_template_exists(
    mock_rdc, mock_json_dump, mock_open, mock_exists, mock_remove, mock_expanduser
):
    """Test set_registry_auths with use_empty_config=True when config and template exist."""
    mock_expanduser.return_value = '/home/iib-worker'
    mock_exists.return_value = True
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"quay.io": {"auth": "IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIg'
            r'Zm9yIDkxMSEiIC0gSG9tZXIgSi4gU2ltcHNvbgo="}}}'
        )
    )

    registry_auths = {
        'auths': {
            'quay.io': {'auth': 'd2lsZGNhcmQ6cGFzcw=='},  # wildcard:pass
        }
    }

    with utils.set_registry_auths(registry_auths, use_empty_config=True):
        pass

    mock_remove.assert_called_once_with('/home/iib-worker/.docker/config.json')
    mock_open.assert_called_once_with('/home/iib-worker/.docker/config.json', 'w')
    assert mock_open.call_count == 1
    assert mock_json_dump.call_args[0][0] == registry_auths
    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_auths_use_empty_config_config_exists_template_not_exists(
    mock_rdc, mock_json_dump, mock_open, mock_exists, mock_remove, mock_expanduser
):
    """Test set_registry_auths with use_empty_config=True with config without template doesn't."""
    mock_expanduser.return_value = '/home/iib-worker'
    mock_exists.return_value = False
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"quay.io": {"auth": "IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIg'
            r'Zm9yIDkxMSEiIC0gSG9tZXIgSi4gU2ltcHNvbgo="}}}'
        )
    )

    registry_auths = {
        'auths': {
            'quay.io': {'auth': 'd2lsZGNhcmQ6cGFzcw=='},  # wildcard:pass
        }
    }

    with utils.set_registry_auths(registry_auths, use_empty_config=True):
        pass

    mock_remove.assert_called_once_with('/home/iib-worker/.docker/config.json')
    mock_open.assert_called_once_with('/home/iib-worker/.docker/config.json', 'w')
    assert mock_open.call_count == 1
    assert mock_json_dump.call_args[0][0] == registry_auths
    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_auths_use_empty_config_config_not_exists_template_exists(
    mock_rdc, mock_json_dump, mock_open, mock_exists, mock_remove, mock_expanduser
):
    """Test set_registry_auths with use_empty_config=True without config and with template."""
    mock_expanduser.return_value = '/home/iib-worker'
    mock_remove.side_effect = FileNotFoundError()
    mock_exists.return_value = True
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"quay.io": {"auth": "IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIg'
            r'Zm9yIDkxMSEiIC0gSG9tZXIgSi4gU2ltcHNvbgo="}}}'
        )
    )

    registry_auths = {
        'auths': {
            'quay.io': {'auth': 'd2lsZGNhcmQ6cGFzcw=='},  # wildcard:pass
        }
    }

    with utils.set_registry_auths(registry_auths, use_empty_config=True):
        pass

    mock_remove.assert_called_once_with('/home/iib-worker/.docker/config.json')
    mock_open.assert_called_once_with('/home/iib-worker/.docker/config.json', 'w')
    assert mock_open.call_count == 1
    assert mock_json_dump.call_args[0][0] == registry_auths
    mock_rdc.assert_called_once_with()


@mock.patch('os.path.expanduser')
@mock.patch('os.remove')
@mock.patch('os.path.exists')
@mock.patch('iib.workers.tasks.utils.open')
@mock.patch('iib.workers.tasks.utils.json.dump')
@mock.patch('iib.workers.tasks.utils.reset_docker_config')
def test_set_registry_auths_use_empty_config_config_not_exists_template_not_exists(
    mock_rdc, mock_json_dump, mock_open, mock_exists, mock_remove, mock_expanduser
):
    """Test set_registry_auths with use_empty_config=True when neither config nor template exist."""
    mock_expanduser.return_value = '/home/iib-worker'
    mock_remove.side_effect = FileNotFoundError()
    mock_exists.return_value = False
    mock_open.side_effect = mock.mock_open(
        read_data=(
            r'{"auths": {"quay.io": {"auth": "IkhlbGxvIE9wZXJhdG9yLCBnaXZlIG1lIHRoZSBudW1iZXIg'
            r'Zm9yIDkxMSEiIC0gSG9tZXIgSi4gU2ltcHNvbgo="}}}'
        )
    )

    registry_auths = {
        'auths': {
            'quay.io': {'auth': 'd2lsZGNhcmQ6cGFzcw=='},  # wildcard:pass
        }
    }

    with utils.set_registry_auths(registry_auths, use_empty_config=True):
        pass

    mock_remove.assert_called_once_with('/home/iib-worker/.docker/config.json')
    mock_open.assert_called_once_with('/home/iib-worker/.docker/config.json', 'w')
    assert mock_open.call_count == 1
    assert mock_json_dump.call_args[0][0] == registry_auths
    mock_rdc.assert_called_once_with()


def test_change_dir_changes_and_restores(tmp_path):
    """change_dir should change cwd inside the context and restore it afterwards."""
    original_cwd = os.getcwd()
    new_dir = tmp_path / "subdir"
    new_dir.mkdir()

    with utils.change_dir(str(new_dir)):
        assert os.getcwd() == str(new_dir)

    assert os.getcwd() == original_cwd


def test_change_dir_restores_on_exception(tmp_path):
    """change_dir should restore cwd even if an exception is raised in the block."""
    original_cwd = os.getcwd()
    new_dir = tmp_path / "subdir"
    new_dir.mkdir()

    with pytest.raises(RuntimeError):
        with utils.change_dir(str(new_dir)):
            assert os.getcwd() == str(new_dir)
            raise RuntimeError("boom")

    assert os.getcwd() == original_cwd


def test_change_dir_invalid_directory_does_not_change_cwd(tmp_path):
    """change_dir should raise OSError for invalid path and not change cwd."""
    original_cwd = os.getcwd()
    invalid_dir = tmp_path / "nonexistent"

    with pytest.raises(OSError):
        with utils.change_dir(str(invalid_dir)):
            # Block should never be entered
            pass

    assert os.getcwd() == original_cwd


@pytest.mark.parametrize(
    "from_index,digest",
    [
        ("registry.example.com/namespace/iib-pub-pending:v4.17", "a" * 64),
        ("quay.io/namespace/my-image:latest", "b" * 64),
        ("registry.io/org/repo/index-image:v1.0.0", "c" * 64),
        ("registry.example.com/namespace/iib-pub-pending:v4.17@sha256:abc123", "d" * 64),
    ],
)
@mock.patch('iib.workers.tasks.oras_utils.get_worker_config')
@mock.patch('iib.workers.tasks.oras_utils.get_image_digest')
def test_get_indexdb_artifact_pullspec(mock_digest, mock_gwc, from_index, digest):
    """Test constructing index DB artifact pullspecs."""
    from iib.workers.tasks.oras_utils import get_indexdb_artifact_pullspec

    mock_gwc.return_value = {
        'iib_index_db_artifact_registry': 'test-artifact-registry',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }
    mock_digest.return_value = f'sha256:{digest}'

    result = get_indexdb_artifact_pullspec(from_index)

    assert result == f'test-artifact-registry/index-db:idb-{digest}'


@mock.patch('iib.workers.tasks.oras_utils.get_image_digest')
def test_get_indexdb_artifact_pullspec_invalid(mock_digest):
    """Test get_indexdb_artifact_pullspec propagates digest resolution failures."""
    from iib.workers.tasks.oras_utils import get_indexdb_artifact_pullspec

    mock_digest.side_effect = IIBError('Failed to inspect image')

    with pytest.raises(IIBError, match="Failed to inspect image"):
        get_indexdb_artifact_pullspec("registry.example.com/namespace/image")


@pytest.mark.parametrize(
    "from_index,digest",
    [
        ("registry.example.com/namespace/iib-pub-pending:v4.17", "a" * 64),
        ("quay.io/namespace/my-image:latest", "b" * 64),
        ("registry.io/org/repo/index-image:v1.0.0", "c" * 64),
        ("registry.example.com/namespace/iib-pub-pending:v4.17@sha256:abc123", "d" * 64),
    ],
)
@mock.patch('iib.workers.tasks.oras_utils.get_worker_config')
@mock.patch('iib.workers.tasks.oras_utils.get_image_digest')
def test_get_imagestream_artifact_pullspec(mock_digest, mock_gwc, from_index, digest):
    """Test constructing ImageStream artifact pullspecs."""
    mock_gwc.return_value = {
        'iib_index_db_imagestream_registry': 'test-imagestream-registry',
        'iib_index_db_artifact_template': '{registry}/index-db:{tag}',
        'iib_index_db_artifact_tag_template': 'idb-{digest}',
    }
    mock_digest.return_value = f'sha256:{digest}'

    result = get_imagestream_artifact_pullspec(from_index)

    assert result == f'test-imagestream-registry/index-db:idb-{digest}'


@mock.patch('iib.workers.tasks.oras_utils.get_image_digest')
def test_get_imagestream_artifact_pullspec_invalid(mock_digest):
    """Test get_imagestream_artifact_pullspec propagates digest resolution failures."""
    mock_digest.side_effect = IIBError('Failed to inspect image')

    with pytest.raises(IIBError, match="Failed to inspect image"):
        get_imagestream_artifact_pullspec("registry.example.com/namespace/image")


@mock.patch('iib.workers.tasks.oras_utils.verify_indexdb_cache_sync')
@mock.patch('iib.workers.tasks.oras_utils.get_worker_config')
@mock.patch('iib.workers.tasks.oras_utils.get_image_digest')
@pytest.mark.parametrize(
    "pullspec,digest,sync_result",
    [
        ("registry.example.com/namespace/iib-pub-pending:v4.17", "a" * 64, True),
        ("quay.io/namespace/my-image:latest", "b" * 64, False),
        ("registry.io/org/repo/index-image:v1.0.0@sha256:abc123", "c" * 64, True),
    ],
)
def test_verify_indexdb_cache_for_image(
    mock_digest, mock_gwc, mock_verify_sync, pullspec, digest, sync_result
):
    """Test verify_indexdb_cache_for_image with various pullspecs."""
    from iib.workers.tasks.oras_utils import verify_indexdb_cache_for_image

    mock_gwc.return_value = {'iib_index_db_artifact_tag_template': 'idb-{digest}'}
    mock_digest.return_value = f'sha256:{digest}'
    mock_verify_sync.return_value = sync_result

    result = verify_indexdb_cache_for_image(pullspec)

    assert result == sync_result
    mock_verify_sync.assert_called_once_with(f'idb-{digest}')


@pytest.mark.parametrize(
    'duration, expected',
    [
        ('300s', 300),
        ('+2h5m30.5s', 7530.5),
        ('.5s', 0.5),
        ('0', 0),
        ('-0s', 0),
        ('1ms', 0.001),
        ('1us', 1e-6),
        ('1µs', 1e-6),
        ('1μs', 1e-6),
        ('1ns', 1e-9),
        ('-5s', None),
        ('1h30', None),
        ('300', None),
        ('', None),
        ('invalid', None),
    ],
)
def test_skopeo_duration_seconds(duration, expected):
    assert utils._skopeo_duration_seconds(duration) == expected


def test_run_cmd_classifies_copy_only_when_requested(monkeypatch):
    stderr = 'Failed, retrying in 1s ...: EOF\nwriting blob: broken pipe'
    monkeypatch.setattr(
        subprocess, 'run', mock.Mock(return_value=subprocess.CompletedProcess([], 1, '', stderr))
    )
    with pytest.raises(utils._RetryableSkopeoCopyError, match='broken pipe') as error:
        utils.run_cmd(
            ['skopeo', 'copy', 'source', 'dest'], on_error=utils._classify_skopeo_copy_error
        )
    assert error.value.native_retries == 1
    with pytest.raises(IIBError) as error:
        utils.run_cmd(['skopeo', 'inspect', 'copy'])
    assert type(error.value) is IIBError
