# SPDX-License-Identifier: GPL-3.0-or-later
from unittest.mock import patch
from unittest import mock
from io import BytesIO
from pathlib import Path
import os
import re
import runpy

import celery
import pytest
from amqp.exceptions import RecoverableChannelError
from kombu import Connection
from kombu.exceptions import OperationalError

from iib.exceptions import ConfigError
from iib.workers.config import (
    configure_celery,
    validate_celery_config,
    _validate_index_db_artifact_tag_template,
    _validate_konflux_config,
)


@pytest.mark.parametrize(
    'settings, expected',
    [
        ({}, ('300s', '300s', 4, '0s')),
        ({'IIB_SKOPEO_TIMEOUT': '600s'}, ('600s', '600s', 4, '0s')),
        (
            {
                'IIB_SKOPEO_TIMEOUT': '600s',
                'IIB_SKOPEO_COPY_TIMEOUT': '0s',
                'IIB_SKOPEO_RETRY_TIMES': '0',
                'IIB_SKOPEO_RETRY_DELAY': '3s',
            },
            ('600s', '0s', 0, '3s'),
        ),
    ],
)
def test_containerized_skopeo_settings(settings, expected):
    required = {
        'IIB_KONFLUX_CLUSTER_URL': 'https://cluster.example',
        'IIB_KONFLUX_CLUSTER_TOKEN': 'test',
        'IIB_KONFLUX_NAMESPACE': 'test',
        'IIB_ENVIRONMENT_NAME': 'test',
    }
    path = Path(__file__).resolve().parents[2] / 'docker/containerized/worker_config.py'
    with patch.dict(os.environ, {**required, **settings}, clear=True):
        config = runpy.run_path(str(path))
    assert (
        config['iib_skopeo_timeout'],
        config['iib_skopeo_copy_timeout'],
        config['iib_skopeo_retry_times'],
        config['iib_skopeo_retry_delay'],
    ) == expected


@pytest.mark.parametrize('config_key', ['iib_git_retry_times', 'iib_git_retry_delay'])
def test_git_retry_settings(config_key, monkeypatch):
    for setting in ('CLUSTER_URL', 'CLUSTER_TOKEN', 'NAMESPACE'):
        monkeypatch.setenv(f'IIB_KONFLUX_{setting}', 'test')
    monkeypatch.setenv('IIB_ENVIRONMENT_NAME', 'test')
    monkeypatch.setenv(config_key.upper(), '0')
    path = Path(__file__).resolve().parents[2] / 'docker/containerized/worker_config.py'
    config = runpy.run_path(str(path))
    assert config[config_key] == 0
    config.update(iib_registry='registry', iib_api_url='api', iib_index_db_artifact_registry='db')
    config[config_key] = -1
    with pytest.raises(ConfigError, match=f'{config_key} must be a nonnegative integer'):
        validate_celery_config(config)


@patch('os.path.isfile', return_value=False)
def test_configure_celery_with_classes(mock_isfile):
    celery_app = celery.Celery()
    assert celery_app.conf.task_default_queue == 'celery'
    configure_celery(celery_app)
    assert celery_app.conf.task_default_queue == 'iib'
    assert celery_app.conf.broker_connection_retry is True
    assert celery_app.conf.broker_connection_retry_on_startup is True
    assert celery_app.conf.broker_connection_max_retries is None
    assert celery_app.conf.broker_transport_options == {'max_retries': None}
    assert celery_app.conf.task_publish_retry_policy == {'max_retries': 10}
    assert celery_app.conf.iib_gitlab_api_timeout == 30


@patch('os.getenv')
@patch('os.path.isfile', return_value=True)
@patch('iib.workers.config.open')
def test_configure_celery_with_classes_and_files(mock_open, mock_isfile, mock_getenv):
    mock_getenv.return_value = ''
    mock_open.return_value = BytesIO(
        b'task_default_queue = "not-iib"\ntimezone="America/New_York"\n'
    )
    celery_app = celery.Celery()
    assert celery_app.conf.task_default_queue == 'celery'
    assert celery_app.conf.timezone is None
    configure_celery(celery_app)
    assert celery_app.conf.task_default_queue == 'not-iib'
    assert celery_app.conf.timezone == 'America/New_York'
    assert celery_app.conf.broker_connection_retry is True
    assert celery_app.conf.broker_connection_retry_on_startup is True
    assert celery_app.conf.broker_connection_max_retries is None
    assert celery_app.conf.broker_transport_options == {'max_retries': None}
    assert celery_app.conf.task_publish_retry_policy == {'max_retries': 10}


@patch('os.path.isfile', return_value=False)
def test_pidbox_reply_publish_retries_are_bounded_for_iib_app(mock_isfile):
    celery_app = celery.Celery()
    other_app = celery.Celery()
    configure_celery(celery_app)

    producer = mock.Mock()
    celery_app.control.mailbox._publish_reply(
        {'worker': 'pong'},
        'reply.celery.pidbox',
        'routing-key',
        'ticket',
        producer=producer,
        channel=mock.Mock(),
    )
    assert producer.publish.call_args.kwargs['retry'] is True
    assert producer.publish.call_args.kwargs['retry_policy'] == {'max_retries': 3}

    other_producer = mock.Mock()
    other_app.control.mailbox._publish_reply(
        {'worker': 'pong'},
        'reply.celery.pidbox',
        'routing-key',
        'ticket',
        producer=other_producer,
        channel=mock.Mock(),
    )
    assert 'retry_policy' not in other_producer.publish.call_args.kwargs


@patch('os.path.isfile', return_value=False)
def test_pidbox_reply_stops_after_repeated_channel_errors(mock_isfile):
    celery_app = celery.Celery()
    configure_celery(celery_app)
    attempts = 0

    def failed_publish(*args, **kwargs):
        def raise_channel_error():
            nonlocal attempts
            attempts += 1
            if attempts > 10:
                raise AssertionError('pidbox reply retry loop did not stop')
            raise RecoverableChannelError('channel lost')

        Connection('amqp://').ensure(mock.Mock(), raise_channel_error, **kwargs['retry_policy'])()

    producer = mock.Mock()
    producer.publish.side_effect = failed_publish
    with pytest.raises(OperationalError):
        celery_app.control.mailbox._publish_reply(
            {'worker': 'pong'},
            'reply.celery.pidbox',
            'routing-key',
            'ticket',
            producer=producer,
            channel=mock.Mock(),
        )
    assert 1 < attempts <= 5


@mock.patch.dict(os.environ, {'IIB_OTEL_TRACING': 'some-str'})
@patch('os.path.isdir', return_value=True)
@patch('os.access', return_value=True)
def test_validate_celery_config(mock_isdir, mock_isaccess):
    validate_celery_config(
        {
            'iib_api_url': 'http://localhost:8080/api/v1/',
            'iib_organization_customizations': {},
            'iib_registry': 'registry',
            'iib_required_labels': {},
            'iib_request_recursive_related_bundles_dir': 'some-dire',
            'iib_ocp_opm_mapping': {},
            'iib_default_opm': 'opm',
            'iib_index_db_artifact_registry': 'registry.example.com',
            'iib_oras_pull_attempts': 3,
        }
    )


@pytest.mark.parametrize('missing_key', ('iib_api_url', 'iib_registry'))
def test_validate_celery_config_failure(missing_key):
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    conf.pop(missing_key)
    with pytest.raises(ConfigError, match=f'{missing_key} must be set'):
        validate_celery_config(conf)


@pytest.mark.parametrize('attempts', ('3', 3.0, 0, -1, True, None))
def test_validate_celery_config_invalid_oras_pull_attempts(attempts):
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': attempts,
    }
    with pytest.raises(ConfigError, match='iib_oras_pull_attempts must be a positive integer'):
        validate_celery_config(conf)


@pytest.mark.parametrize('env_value, attempts', [(None, 3), ('1', 1)])
def test_containerized_worker_oras_pull_attempts(monkeypatch, env_value, attempts):
    monkeypatch.setenv('IIB_KONFLUX_CLUSTER_URL', 'https://example.com')
    monkeypatch.setenv('IIB_KONFLUX_CLUSTER_TOKEN', 'test-token')
    monkeypatch.setenv('IIB_KONFLUX_CLUSTER_CA_CERT', '/etc/iib/konflux-ca.crt')
    monkeypatch.setenv('IIB_KONFLUX_NAMESPACE', 'test-namespace')
    monkeypatch.setenv('IIB_ENVIRONMENT_NAME', 'test')
    if env_value is None:
        monkeypatch.delenv('IIB_ORAS_PULL_ATTEMPTS', raising=False)
    else:
        monkeypatch.setenv('IIB_ORAS_PULL_ATTEMPTS', env_value)

    worker_config_path = Path(__file__).parents[2] / 'docker/containerized/worker_config.py'
    assert runpy.run_path(str(worker_config_path))['iib_oras_pull_attempts'] == attempts


def test_validate_celery_config_iib_required_labels_not_dict():
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': 123,
        'iib_default_opm': 'opm',
        'iib_ocp_opm_mapping': {},
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    with pytest.raises(ConfigError, match='iib_required_labels must be a dictionary'):
        validate_celery_config(conf)


def test_validate_celery_config_iib_replace_registry_not_dict():
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_related_image_registry_replacement': 123,
        'iib_default_opm': 'opm',
        'iib_ocp_opm_mapping': {},
        'iib_required_labels': {},
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    with pytest.raises(
        ConfigError, match='iib_related_image_registry_replacement must be a dictionary'
    ):
        validate_celery_config(conf)


@pytest.mark.parametrize(
    'config, error',
    (
        ('Do or do not. There is no try.', 'iib_organization_customizations must be a dictionary'),
        ({123: []}, 'The org keys in iib_organization_customizations must be strings'),
        (
            {'company-marketplace': 123},
            'The org values in iib_organization_customizations must be a list',
        ),
        (
            {'company-marketplace': [['OathBreaker']]},
            'Every customization for an org in iib_organization_customizations must be dictionary',
        ),
        (
            {'company-marketplace': [{'Yoda': 'Do or do not. There is no try.'}]},
            (
                'Invalid customization in iib_organization_customizations '
                '{\'Yoda\': \'Do or do not. There is no try.\'}'
            ),
        ),
        (
            {
                'company-marketplace': [
                    {
                        'type': 'csv_annotations',
                        'annotations': {
                            123: (
                                'https://marketplace.company.com/en-us'
                                '/operators/{package_name}/pricing'
                            ),
                        },
                        'invalid_key': 'Something invalid is here.',
                    }
                ]
            },
            re.escape(
                'The keys {\'invalid_key\'} in iib_organization_customizations'
                '.company-marketplace[0] are invalid.'
            ),
        ),
        (
            {
                'company-marketplace': [
                    {
                        'type': 'csv_annotations',
                        'annotations': {
                            123: (
                                'https://marketplace.company.com/en-us/operators'
                                '/{package_name}/pricing'
                            ),
                        },
                    }
                ]
            },
            re.escape(
                'The keys in iib_organization_customizations.company-marketplace[0].annotations'
                ' must be strings'
            ),
        ),
        (
            {
                'company-marketplace': [
                    {
                        'type': 'registry_replacements',
                        'replacements': {123: 'registry.marketplace.company.com/cm'},
                    }
                ]
            },
            re.escape(
                'The keys in iib_organization_customizations.company-marketplace[0].'
                'replacements must be strings'
            ),
        ),
        (
            {
                'company-marketplace': [
                    {'type': 'registry_replacements', 'replacements': {'something': 123}}
                ]
            },
            re.escape(
                'The values in iib_organization_customizations.company-marketplace[0].'
                'replacements must be strings'
            ),
        ),
        (
            {
                'company-marketplace': [
                    {'type': 'package_name_suffix', 'suffix': {'something': 123}}
                ]
            },
            re.escape(
                'The value of iib_organization_customizations.company-marketplace[0].'
                'suffix must be a string'
            ),
        ),
        (
            {'company-marketplace': [{'type': 'image_name_from_labels', 'template': 12345}]},
            re.escape(
                'The value of iib_organization_customizations.company-marketplace[0].'
                'template must be a string'
            ),
        ),
        (
            {
                'company-marketplace': [
                    {'type': 'enclose_repo', 'namespace': 'something', 'enclosure_glue': 123}
                ]
            },
            re.escape(
                'The value of iib_organization_customizations.company-marketplace[0].'
                'enclosure_glue must be a string'
            ),
        ),
    ),
)
def test_validate_celery_config_invalid_organization_customizations(config, error):
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_organization_customizations': config,
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    with pytest.raises(ConfigError, match=error):
        validate_celery_config(conf)


@pytest.mark.parametrize(
    'file_type, access, error',
    (
        ('file', True, 'iib_request_logs_dir must exist and be a directory'),
        (None, True, 'iib_request_logs_dir must exist and be a directory'),
        ('dir', False, 'iib_request_logs_dir, is not writable!'),
    ),
)
def test_validate_celery_config_request_logs_dir_misconfigured(tmpdir, file_type, access, error):
    iib_request_logs_dir = tmpdir.join('logs')

    if file_type == 'file':
        iib_request_logs_dir.write('')
    elif file_type == 'dir':
        iib_request_logs_dir.mkdir()
    elif file_type is None:
        # Skip creating the file or directory altogether
        pass
    else:
        raise ValueError(f'Bad file_type {file_type}')

    if not access:
        if os.getuid() == 0:
            pytest.skip('Cannot restrict the root user from writing to any file')
        iib_request_logs_dir.chmod(mode=0o555)

    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_organization_customizations': {},
        'iib_request_logs_dir': iib_request_logs_dir,
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_request_recursive_related_bundles_dir': 'some-dir',
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    error = error.format(logs_dir=iib_request_logs_dir)
    with pytest.raises(ConfigError, match=error):
        validate_celery_config(conf)


@pytest.mark.parametrize(
    'config, error',
    (
        (
            {'iib_aws_s3_bucket_name': 'bucket'},
            (
                '"iib_request_logs_dir", "iib_request_related_bundles_dir" and '
                '"iib_request_recursive_related_bundles_dir" must be set when '
                'iib_aws_s3_bucket_name is set.'
            ),
        ),
        (
            {'iib_aws_s3_bucket_name': 123, 'iib_request_logs_dir': 'some-dir'},
            (
                '"iib_aws_s3_bucket_name" must be set to a valid string. '
                'This is used for read/write access to the s3 bucket by IIB'
            ),
        ),
    ),
)
def test_validate_celery_config_invalid_s3_config(config, error):
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_organization_customizations': {},
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    worker_config = {**conf, **config}
    with pytest.raises(ConfigError, match=error):
        validate_celery_config(worker_config)


@patch.dict(os.environ, {'AWS_ACCESS_KEY_ID': 'some_key', 'AWS_SECRET_ACCESS_KEY': 'some_secret'})
def test_validate_celery_config_invalid_s3_env_vars():
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_organization_customizations': {},
        'iib_aws_s3_bucket_name': 'bucket',
        'iib_request_logs_dir': 'some-dir',
        'iib_request_related_bundles_dir': 'some-other-dir',
        'iib_request_recursive_related_bundles_dir': 'yet-antoher-dir',
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    error = (
        '"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY" and "AWS_DEFAULT_REGION" '
        'environment variables must be set to valid strings when'
        '"iib_aws_s3_bucket_name" is set. '
        'These are used for read/write access to the s3 bucket by IIB'
    )
    with pytest.raises(ConfigError, match=error):
        validate_celery_config(conf)


@mock.patch.dict(os.environ, {'IIB_OTEL_TRACING': 'True'})
def test_validate_celery_config_invalid_otel_config(tmpdir):
    conf = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_organization_customizations': {},
        'iib_request_recursive_related_bundles_dir': tmpdir.join('some-dir'),
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    error = (
        '"OTEL_EXPORTER_OTLP_ENDPOINT" and "OTEL_SERVICE_NAME" environment '
        'variables must be set to valid strings when "IIB_OTEL_TRACING" is set to True.'
    )
    iib_request_recursive_related_bundles_dir = conf['iib_request_recursive_related_bundles_dir']
    iib_request_recursive_related_bundles_dir.mkdir()
    with pytest.raises(ConfigError, match=error):
        validate_celery_config(conf)


def test_validate_celery_config_invalid_recursive_related_bundles_config():
    worker_config = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_organization_customizations': {},
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    error = (
        '"iib_request_recursive_related_bundles_dir" must be set when'
        ' "iib_aws_s3_bucket_name" is not set'
    )
    with pytest.raises(ConfigError, match=error):
        validate_celery_config(worker_config)


def test_validate_celery_config_invalid_iib_no_ocp_label_allow_list():
    worker_config = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_no_ocp_label_allow_list': [''],
        'iib_ocp_opm_mapping': {},
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }

    error = 'Empty string is not allowed in iib_no_ocp_label_allow_list'
    with pytest.raises(ConfigError, match=error):
        validate_celery_config(worker_config)


def test_validate_celery_config_iib_opm_ocp_mapping_incorrect_type():
    worker_config = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_ocp_opm_mapping': 'incorrect_value',
        'iib_default_opm': 'opm',
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    with pytest.raises(ConfigError, match='iib_ocp_opm_mapping must be a dictionary'):
        validate_celery_config(worker_config)


@patch('shutil.which', return_value=None)
def test_validate_celery_config_iib_opm_ocp_mapping_opm_not_exist(mock_pe, tmpdir):
    worker_config = {
        'iib_api_url': 'http://localhost:8080/api/v1/',
        'iib_registry': 'registry',
        'iib_required_labels': {},
        'iib_organization_customizations': {},
        'iib_default_opm': 'opm',
        'iib_ocp_opm_mapping': {
            'v4.14': 'opm-not-exist',
        },
        'iib_index_db_artifact_registry': 'registry.example.com',
        'iib_oras_pull_attempts': 3,
    }
    with pytest.raises(ConfigError, match='opm-not-exist is not installed'):
        validate_celery_config(worker_config)


def test_validate_konflux_config_no_config():
    """Test validation when no Konflux config is provided."""
    conf = mock.Mock()
    conf.get.return_value = None

    # Should not raise any error when no config is provided
    _validate_konflux_config(conf)


@pytest.mark.parametrize(
    'url,token,ca_cert,namespace,expected_error',
    [
        # Partial config scenarios
        (
            None,
            'test-token',
            '/path/to/ca.crt',
            'iib-tenant',
            'iib_konflux_cluster_url must be a valid HTTPS URL when using Konflux configuration',
        ),
        (
            'https://api.example.com:6443',
            None,
            '/path/to/ca.crt',
            'iib-tenant',
            'iib_konflux_cluster_token must be a string when using Konflux configuration',
        ),
        (
            'https://api.example.com:6443',
            'test-token',
            None,
            'iib-tenant',
            'iib_konflux_cluster_ca_cert must be a string when using Konflux configuration',
        ),
        (
            'https://api.example.com:6443',
            'test-token',
            '/path/to/ca.crt',
            None,
            'iib_konflux_namespace must be a non-empty string when using Konflux configuration',
        ),
        # Invalid URL
        (
            'http://api.example.com:6443',
            'test-token',
            '/path/to/ca.crt',
            'iib-tenant',
            'iib_konflux_cluster_url must be a valid HTTPS URL when using Konflux configuration',
        ),
        # Invalid token type
        (
            'https://api.example.com:6443',
            123,
            '/path/to/ca.crt',
            'iib-tenant',
            'iib_konflux_cluster_token must be a string when using Konflux configuration',
        ),
        # Invalid CA cert type
        (
            'https://api.example.com:6443',
            'test-token',
            123,
            'iib-tenant',
            'iib_konflux_cluster_ca_cert must be a string when using Konflux configuration',
        ),
        # Invalid namespace type
        (
            'https://api.example.com:6443',
            'test-token',
            '/path/to/ca.crt',
            123,
            'iib_konflux_namespace must be a non-empty string when using Konflux configuration',
        ),
        # Empty namespace
        (
            'https://api.example.com:6443',
            'test-token',
            '/path/to/ca.crt',
            '',
            'iib_konflux_namespace must be a non-empty string when using Konflux configuration',
        ),
        # Whitespace-only namespace
        (
            'https://api.example.com:6443',
            'test-token',
            '/path/to/ca.crt',
            '   ',
            'iib_konflux_namespace must be a non-empty string when using Konflux configuration',
        ),
    ],
)
def test_validate_konflux_config_failure_scenarios(url, token, ca_cert, namespace, expected_error):
    """Test Konflux configuration validation failure scenarios."""
    conf = mock.Mock()
    conf.get.side_effect = lambda key: {
        'iib_konflux_cluster_url': url,
        'iib_konflux_cluster_token': token,
        'iib_konflux_cluster_ca_cert': ca_cert,
        'iib_konflux_namespace': namespace,
    }.get(key)

    with pytest.raises(ConfigError, match=expected_error):
        _validate_konflux_config(conf)


def test_validate_konflux_config_valid_config():
    """Test validation with valid configuration."""
    conf = mock.Mock()
    conf.get.side_effect = lambda key: {
        'iib_konflux_cluster_url': 'https://api.example.com:6443',
        'iib_konflux_cluster_token': 'test-token',
        'iib_konflux_cluster_ca_cert': '/path/to/ca.crt',
        'iib_konflux_namespace': 'iib-tenant',
        'iib_environment_name': 'qe',
    }.get(key)

    # Should not raise any error with valid config
    _validate_konflux_config(conf)


@pytest.mark.parametrize(
    'env_name,expected_error',
    [
        (
            None,
            'iib_environment_name must be set when using Konflux configuration',
        ),
        (
            '',
            'iib_environment_name must be set when using Konflux configuration',
        ),
        (
            123,
            'iib_environment_name must be a non-empty string containing only',
        ),
        (
            'invalid name!',
            'iib_environment_name must be a non-empty string containing only',
        ),
        (
            'has spaces',
            'iib_environment_name must be a non-empty string containing only',
        ),
    ],
)
def test_validate_konflux_config_invalid_environment_name(env_name, expected_error):
    """Test Konflux config validation rejects invalid environment names."""
    conf = mock.Mock()
    conf.get.side_effect = lambda key: {
        'iib_konflux_cluster_url': 'https://api.example.com:6443',
        'iib_konflux_cluster_token': 'test-token',
        'iib_konflux_cluster_ca_cert': '/path/to/ca.crt',
        'iib_konflux_namespace': 'iib-tenant',
        'iib_environment_name': env_name,
    }.get(key)

    with pytest.raises(ConfigError, match=expected_error):
        _validate_konflux_config(conf)


def test_validate_konflux_config_valid_environment_name():
    """Test Konflux config validation accepts valid environment names."""
    conf = mock.Mock()
    conf.get.side_effect = lambda key: {
        'iib_konflux_cluster_url': 'https://api.example.com:6443',
        'iib_konflux_cluster_token': 'test-token',
        'iib_konflux_cluster_ca_cert': '/path/to/ca.crt',
        'iib_konflux_namespace': 'iib-tenant',
        'iib_environment_name': 'qe',
    }.get(key)

    _validate_konflux_config(conf)


@pytest.mark.parametrize('env_name', ['qe', 'stage', 'prod', 'my-env-1'])
def test_validate_konflux_config_valid_environment_name_variants(env_name):
    """Test that alphanumeric and hyphenated environment names are accepted."""
    conf = mock.Mock()
    conf.get.side_effect = lambda key: {
        'iib_konflux_cluster_url': 'https://api.example.com:6443',
        'iib_konflux_cluster_token': 'test-token',
        'iib_konflux_cluster_ca_cert': '/path/to/ca.crt',
        'iib_konflux_namespace': 'iib-tenant',
        'iib_environment_name': env_name,
    }.get(key)

    _validate_konflux_config(conf)


@pytest.mark.parametrize(
    'template',
    (
        'idb-{digest}',
        '{digest}',
        'index-db-{digest}-cache',
    ),
)
def test_validate_index_db_artifact_tag_template_valid(template):
    assert (
        _validate_index_db_artifact_tag_template({'iib_index_db_artifact_tag_template': template})
        is None
    )


def test_validate_index_db_artifact_tag_template_absent_uses_default():
    # Only a site-level override can be wrong, and an override is always present;
    # an absent key means the config class default applies.
    assert _validate_index_db_artifact_tag_template({}) is None


@pytest.mark.parametrize(
    'template, expected',
    (
        # Carried over from the pullspec-derived naming scheme; these placeholders
        # are no longer supplied and would raise a bare KeyError mid-build.
        ('{image_name}-{tag}', 'must use only the "{digest}" placeholder'),
        ('{tag}', 'must use only the "{digest}" placeholder'),
        # Formats cleanly but drops the content key, silently sharing one cache
        # entry across every index image.
        ('idb-static', 'must contain the "{digest}" placeholder'),
        ('', 'must contain the "{digest}" placeholder'),
        # 64 hex digits plus a 54-char prefix is 118, which fits in the 128-char OCI
        # tag limit on its own but leaves no room for the "-<request_id>" suffix the
        # push path appends -- so it must fail at startup, not mid-build.
        ('x' * 54 + '{digest}', 'leaves no room for the "-<request_id>" suffix'),
    ),
)
def test_validate_index_db_artifact_tag_template_invalid(template, expected):
    with pytest.raises(ConfigError, match=re.escape(expected)):
        _validate_index_db_artifact_tag_template({'iib_index_db_artifact_tag_template': template})


def test_validate_index_db_artifact_tag_template_at_length_budget():
    # 64 hex digits plus a 53-char prefix is exactly the 117-char budget: allowed.
    template = 'x' * 53 + '{digest}'
    assert (
        _validate_index_db_artifact_tag_template({'iib_index_db_artifact_tag_template': template})
        is None
    )
