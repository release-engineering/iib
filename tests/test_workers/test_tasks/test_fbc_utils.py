# SPDX-License-Identifier: GPL-3.0-or-later
import datetime
import json
import os
import subprocess
import tempfile
from pathlib import Path
from textwrap import dedent
from unittest import mock

import pytest
import ruamel.yaml

from iib.exceptions import IIBError
from iib.workers.tasks.fbc_utils import (
    is_image_fbc,
    merge_catalogs_dirs,
    enforce_json_config_dir,
    extract_directory_from_image_non_privileged,
    extract_fbc_fragment,
    _serialize_datetime,
)


yaml = ruamel.yaml.YAML()


@pytest.mark.parametrize(
    "skopeo_output,is_fbc",
    [
        (
            {
                "created": "2021-11-10T13:56:39.522635487Z",
                "author": "Bazel",
                "architecture": "amd64",
                "os": "linux",
                "config": {
                    "User": "0",
                    "Env": [
                        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                        "SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt",
                    ],
                    "Entrypoint": ["/bin/opm"],
                    "Cmd": ["serve", "/configs"],
                    "WorkingDir": "/",
                    "Labels": {"io.buildah.version": "1.23.1"},
                },
                "rootfs": {
                    "type": "layers",
                    "diff_ids": [
                        "sha256:c0d270ab7e0db0fa1db41d15b679a7b77ffbb9db62790095c7aee41444435933",
                    ],
                },
                "history": [
                    {
                        "created": "1970-01-01T00:00:00Z",
                        "created_by": "bazel build ...",
                        "author": "Bazel",
                    },
                ],
            },
            False,
        ),
        (
            {
                "created": "2021-11-10T13:56:39.522635487Z",
                "author": "Bazel",
                "architecture": "amd64",
                "os": "linux",
                "config": {
                    "User": "0",
                    "Env": [
                        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                        "SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt",
                    ],
                    "Entrypoint": ["/bin/opm"],
                    "Cmd": ["serve", "/configs"],
                    "WorkingDir": "/",
                    "Labels": {
                        "io.buildah.version": "1.23.1",
                        "operators.operatorframework.io.index.configs.v1": "/configs",
                    },
                },
                "rootfs": {
                    "type": "layers",
                    "diff_ids": [
                        "sha256:c0d270ab7e0db0fa1db41d15b679a7b77ffbb9db62790095c7aee41444435933",
                    ],
                },
                "history": [
                    {
                        "created": "1970-01-01T00:00:00Z",
                        "created_by": "bazel build ...",
                        "author": "Bazel",
                    },
                ],
            },
            True,
        ),
    ],
)
@mock.patch('iib.workers.tasks.utils.skopeo_inspect')
def test_is_image_fbc(mock_si, skopeo_output, is_fbc):
    image = 'some-image:latest'

    mock_si.return_value = skopeo_output
    assert is_image_fbc(image) is is_fbc


@mock.patch('iib.workers.tasks.opm_operations.Opm')
@mock.patch('iib.workers.tasks.utils.run_cmd')
@mock.patch("iib.workers.tasks.fbc_utils.enforce_json_config_dir")
def test_merge_catalogs_dirs(mock_enforce_json, mock_rc, mock_opm, tmpdir):
    source_dir = os.path.join(tmpdir, 'src')
    destination_dir = os.path.join(tmpdir, 'dst')
    os.makedirs(destination_dir, exist_ok=True)
    operator_dir = os.path.join(source_dir, 'operator')
    os.makedirs(operator_dir, exist_ok=True)

    # create few temp files in operator directory
    for _ in range(3):
        tempfile.NamedTemporaryFile(dir=operator_dir, delete=False)

    merge_catalogs_dirs(src_config=source_dir, dest_config=destination_dir)
    mock_enforce_json.assert_called_once_with(destination_dir)
    mock_rc.assert_called_once_with(
        [mock_opm.opm_version, 'validate', destination_dir],
        exc_msg=f'Failed to validate the content from config_dir {destination_dir}',
    )

    for r, d, f in os.walk(source_dir):

        root_dir = str(r).replace(f'{source_dir}/', '')
        for dd in d:
            # path to source directory
            sdir = os.path.join(source_dir, root_dir, dd)
            # path to destination directory
            ddir = os.path.join(destination_dir, root_dir, dd)

            assert os.path.isdir(ddir)
            # check if source and destination permissions are the same
            assert os.stat(ddir).st_mode == os.stat(sdir).st_mode
        for df in f:
            # path to source file
            dfile = os.path.join(destination_dir, root_dir, df)
            # path to destination file
            sfile = os.path.join(source_dir, root_dir, df)

            assert os.path.isfile(dfile)
            # check if source and destination permissions are the same
            assert os.stat(dfile).st_mode == os.stat(sfile).st_mode


@mock.patch('shutil.copytree')
@mock.patch('os.path.isdir')
def test_merge_catalogs_dirs_raise(mock_isdir, mock_cpt, tmpdir):
    mock_isdir.return_value = False
    source_dir = os.path.join(tmpdir, 'src')
    destination_dir = os.path.join(tmpdir, 'dst')

    with pytest.raises(IIBError, match=f"config directory does not exist: {source_dir}"):
        merge_catalogs_dirs(src_config=source_dir, dest_config=destination_dir)

    mock_cpt.assert_not_called()


def test_enforce_json_config_dir(tmpdir):
    file_prefix = "test_file"
    data = {"foo": "bar"}
    test_file = os.path.join(tmpdir, f"{file_prefix}.yaml")
    expected_file = os.path.join(tmpdir, f"{file_prefix}.json")
    with open(test_file, 'w') as w:
        yaml.dump(data, w)

    enforce_json_config_dir(tmpdir)

    assert os.path.isfile(expected_file)
    assert not os.path.isfile(test_file)

    with open(expected_file, 'r') as f:
        assert json.load(f) == data


def test_enforce_json_config_dir_multiple_chunks_input(tmpdir):
    multiple_chunks_yaml = """\
    ---
    foo: bar
    bar: foo
    ---
    another: data
    ---
    one_more: chunk
    createdAt: 2025-01-21T07:15:29
    """

    expected_result = (
        '{"foo": "bar", "bar": "foo"}{"another": "data"}'
        '{"one_more": "chunk", "createdAt": "2025-01-21T07:15:29"}'
    )

    input = os.path.join(tmpdir, "test_file.yaml")
    output = os.path.join(tmpdir, "test_file.json")
    with open(input, 'w') as w:
        w.write(dedent(multiple_chunks_yaml))

    enforce_json_config_dir(tmpdir)

    with open(output, 'r') as f:
        assert f.read() == expected_result


@pytest.mark.parametrize('packages', [['first'], ['first', 'second'], []])
@mock.patch('iib.workers.tasks.fbc_utils.time.sleep')
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_extract_fbc_fragment(mock_run, sleep, packages, tmp_path):
    def extract(cmd, **kwargs):
        catalog = Path(cmd[4].split(':', 1)[1])
        for package in packages:
            (catalog / package).mkdir()
        return subprocess.CompletedProcess(cmd, 0, '', '')

    mock_run.side_effect = extract
    if packages:
        for index in (0, 2):
            path, operators = extract_fbc_fragment(str(tmp_path), 'registry/fragment', index)
            assert Path(path) == tmp_path / f'fbc-fragment-{index}' / 'configs'
            assert sorted(operators) == packages
        assert mock_run.call_count == 2
    else:
        with pytest.raises(IIBError, match='No operator packages'):
            extract_fbc_fragment(str(tmp_path), 'registry/fragment')
        mock_run.assert_called_once()
    sleep.assert_not_called()


@pytest.mark.parametrize(
    'diagnostics, delays, succeeds',
    [
        (['error: unexpected EOF'], [5], True),
        (['EOF', 'error: reading blob: connection reset by peer'], [5, 10], True),
        (['error: context deadline exceeded'] * 3, [5, 10], False),
        (
            ['error: context deadline exceeded (Client.Timeout exceeded while awaiting headers)'],
            [5],
            True,
        ),
        (['warning: EOF\nerror: unauthorized'], [], False),
        (['error: manifest unknown'], [], False),
        (['error: path /configs/EOF not found'], [], False),
    ],
)
@mock.patch('iib.workers.tasks.fbc_utils.time.sleep')
@mock.patch('iib.workers.tasks.utils.subprocess.run')
@mock.patch('iib.workers.tasks.fbc_utils.log')
def test_extract_fbc_fragment_retry(log, mock_run, sleep, diagnostics, delays, succeeds, tmp_path):
    targets = []
    final = tmp_path / 'fbc-fragment-0' / 'configs'

    def extract(cmd, check, **kwargs):
        assert check
        assert not final.exists()
        assert all(not path.parent.exists() for path in targets)
        target = Path(cmd[4].split(':', 1)[1])
        assert target not in targets
        assert list(target.iterdir()) == []
        targets.append(target)
        if len(targets) <= len(diagnostics):
            (target / 'partial').write_text('incomplete')
            stderr = diagnostics[len(targets) - 1].replace(
                'error: ', 'error: https://robot:secret@registry/: '
            )
            raise subprocess.CalledProcessError(1, cmd, stderr=stderr)
        (target / 'operator').mkdir()
        return subprocess.CompletedProcess(cmd, 0, '', '')

    mock_run.side_effect = extract
    if succeeds:
        assert extract_fbc_fragment(str(tmp_path), 'registry/fragment') == (
            str(final),
            ['operator'],
        )
        assert list(tmp_path.iterdir()) == [final.parent]
    else:
        with pytest.raises(IIBError, match='Failed to extract /configs from registry/fragment'):
            extract_fbc_fragment(str(tmp_path), 'registry/fragment')
        assert list(tmp_path.iterdir()) == []
    assert mock_run.call_count == len(delays) + 1
    assert sleep.call_args_list == [mock.call(delay) for delay in delays]
    assert log.warning.call_count == len(delays)
    for attempt, delay in enumerate(delays, start=1):
        _, logged_attempt, reason, logged_delay = log.warning.call_args_list[attempt - 1].args
        assert (logged_attempt, logged_delay) == (attempt, delay)
        assert reason in diagnostics[attempt - 1]
    if succeeds:
        log.error.assert_not_called()
    else:
        log.error.assert_called_once()
        _, logged_attempt, reason = log.error.call_args.args
        assert logged_attempt == len(diagnostics)
        assert diagnostics[-1].rsplit(': ', 1)[-1] in reason
        assert 'secret' not in reason


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_extract_directory_default_oc_failure(mock_run, tmp_path):
    cmd = ['oc', 'image', 'extract']
    mock_run.return_value = subprocess.CompletedProcess(cmd, 1, '', 'error: unexpected EOF')
    with pytest.raises(IIBError, match='Failed to extract /configs from registry/catalog'):
        extract_directory_from_image_non_privileged('registry/catalog', '/configs', str(tmp_path))
    mock_run.assert_called_once()


def test_extract_directory_from_image_non_privileged_rejects_relative_src(tmp_path):
    """Reject ``src_path`` without a leading ``/`` (not a valid absolute path in the image)."""
    dest = tmp_path / 'dest'
    dest.mkdir()
    with pytest.raises(IIBError, match='absolute image path'):
        extract_directory_from_image_non_privileged(
            image='quay.io/ns/img@sha256:abc', src_path='configs', dest_path=str(dest)
        )


def test_extract_directory_from_image_non_privileged_rejects_slash_only(tmp_path):
    """Reject ``src_path`` that is only ``/`` (no named directory segment after normalization)."""
    dest = tmp_path / 'dest'
    dest.mkdir()
    with pytest.raises(IIBError, match='directory under /'):
        extract_directory_from_image_non_privileged(
            image='quay.io/ns/img@sha256:abc', src_path='/', dest_path=str(dest)
        )


@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_extract_directory_from_image_non_privileged_oc_command(mock_run_cmd, tmp_path):
    """Test build with the expected parameters."""
    dest = tmp_path / 'dest'
    dest.mkdir()
    image = 'quay.io/exd/hello@sha256:deadbeef'
    extract_directory_from_image_non_privileged(
        image=image, src_path='/configs', dest_path=str(dest)
    )

    mock_run_cmd.assert_called_once()
    (cmd,) = mock_run_cmd.call_args[0]
    assert cmd[:3] == ['oc', 'image', 'extract']
    assert cmd[3] == '--confirm'
    assert cmd[4].startswith('--path=/configs/*:')
    assert str(dest / 'configs') in cmd[4]
    assert cmd[5] == image


@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_extract_directory_from_image_non_privileged_trailing_slash_on_src(mock_run_cmd, tmp_path):
    """Test trailing slash on ``src_path`` is stripped."""
    dest = tmp_path / 'dest'
    dest.mkdir()
    extract_directory_from_image_non_privileged(
        image='quay.io/exd/hello@sha256:beef', src_path='/configs/', dest_path=str(dest)
    )
    path_arg = mock_run_cmd.call_args[0][0][4]
    assert path_arg.startswith('--path=/configs/*:')


@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_extract_directory_from_image_non_privileged_normpath_in_oc_path(mock_run_cmd, tmp_path):
    """Test redundant segments in paths; uses the normalized directory."""
    dest = tmp_path / 'dest'
    dest.mkdir()
    extract_directory_from_image_non_privileged(
        image='quay.io/ns/i@sha256:1', src_path='/configs/./foo', dest_path=str(dest)
    )
    path_arg = mock_run_cmd.call_args[0][0][4]
    assert path_arg.startswith('--path=/configs/foo/*:')


@mock.patch('iib.workers.tasks.utils.run_cmd')
def test_extract_directory_from_image_non_privileged_creates_dest(mock_run_cmd, tmp_path):
    """If ``dest_path`` is missing, it is created before ``oc`` runs."""
    dest = tmp_path / 'newdest'
    assert not dest.exists()
    extract_directory_from_image_non_privileged(
        image='quay.io/ns/i@sha256:1', src_path='/manifests', dest_path=str(dest)
    )
    assert dest.is_dir()
    mock_run_cmd.assert_called_once()


def test__serialize_datetime():
    assert (
        _serialize_datetime(datetime.datetime.fromisoformat("2025-01-22")) == "2025-01-22T00:00:00"
    )


def test__serialize_datetime_raise():
    with pytest.raises(TypeError, match="Type <class 'int'> is not serializable."):
        _serialize_datetime(2025)


def test_enforce_json_config_dir_skips_empty_yaml_documents(tmpdir):
    yaml_with_empty_doc = """\
    ---
    foo: bar
    ---
    ---
    another: data
    """

    expected_result = '{"foo": "bar"}{"another": "data"}'

    input_file = os.path.join(tmpdir, "test_file.yaml")
    output_file = os.path.join(tmpdir, "test_file.json")
    with open(input_file, 'w') as w:
        w.write(dedent(yaml_with_empty_doc))

    enforce_json_config_dir(tmpdir)

    with open(output_file, 'r') as f:
        assert f.read() == expected_result


def test_enforce_json_config_dir_raises_on_empty_yaml(tmpdir):
    """Ensure a 0-byte YAML file raises a IIBError."""
    empty_yaml = os.path.join(tmpdir, "empty.yaml")

    # Create a 0-byte file
    open(empty_yaml, 'w').close()

    with pytest.raises(IIBError) as exc_info:
        enforce_json_config_dir(str(tmpdir))

    assert "Empty YAML file found" in str(exc_info.value)
    assert "empty.yaml" in str(exc_info.value)


def test_enforce_json_config_dir_raises_on_only_empty_yaml_documents(tmpdir):
    """Ensure YAML with only empty documents raises and leaves no empty JSON."""
    input_file = os.path.join(tmpdir, "empty_docs.yaml")
    output_file = os.path.join(tmpdir, "empty_docs.json")

    with open(input_file, 'w') as w:
        w.write("---\n---\n")

    with pytest.raises(IIBError) as exc_info:
        enforce_json_config_dir(str(tmpdir))

    assert "Empty YAML file found" in str(exc_info.value)
    assert "empty_docs.yaml" in str(exc_info.value)
    assert not os.path.exists(output_file)
    assert os.path.exists(input_file)


def test_enforce_json_config_dir_handles_yml_extension(tmpdir):
    """Ensure files with the .yml extension are also processed."""
    data = {"key": "value"}
    input_file = os.path.join(tmpdir, "test_file.yml")
    output_file = os.path.join(tmpdir, "test_file.json")

    with open(input_file, 'w') as w:
        yaml.dump(data, w)

    enforce_json_config_dir(str(tmpdir))

    assert os.path.exists(output_file)
    assert not os.path.exists(input_file)

    with open(output_file, 'r') as f:
        assert json.load(f) == data


def test_enforce_json_config_dir_raises_on_malformed_yaml(tmpdir):
    """Ensure malformed YAML raises IIBError and leaves no stale .json file."""
    input_file = os.path.join(tmpdir, "bad.yaml")
    output_file = os.path.join(tmpdir, "bad.json")

    with open(input_file, 'w') as w:
        w.write("foo: bar\n  invalid_indent: boom\n")

    with pytest.raises(IIBError) as exc_info:
        enforce_json_config_dir(str(tmpdir))

    assert "Failed to parse YAML content" in str(exc_info.value)
    assert "bad.yaml" in str(exc_info.value)
    assert not os.path.exists(output_file)
    assert os.path.exists(input_file)


def test_enforce_json_config_dir_raises_on_malformed_yaml_midstream(tmpdir):
    """Ensure a YAML error mid-iteration removes the partially-written .json file."""
    input_file = os.path.join(tmpdir, "partial.yaml")
    output_file = os.path.join(tmpdir, "partial.json")

    with open(input_file, 'w') as w:
        w.write("---\nfoo: bar\n---\nbaz: [\n")

    with pytest.raises(IIBError) as exc_info:
        enforce_json_config_dir(str(tmpdir))

    assert "Failed to parse YAML content" in str(exc_info.value)
    assert "partial.yaml" in str(exc_info.value)
    assert not os.path.exists(output_file)
    assert os.path.exists(input_file)


def test_enforce_json_config_dir_raises_on_conflicting_yaml_and_yml(tmpdir):
    """Ensure IIBError is raised when both .yaml and .yml share the same stem."""
    yaml_file = os.path.join(tmpdir, "catalog.yaml")
    yml_file = os.path.join(tmpdir, "catalog.yml")

    with open(yaml_file, 'w') as w:
        yaml.dump({"source": "yaml"}, w)
    with open(yml_file, 'w') as w:
        yaml.dump({"source": "yml"}, w)

    with pytest.raises(IIBError) as exc_info:
        enforce_json_config_dir(str(tmpdir))

    assert "Conflicting YAML files" in str(exc_info.value)
    assert "catalog.json" in str(exc_info.value)
    # Both input files must be preserved (no silent data loss)
    assert os.path.exists(yaml_file)
    assert os.path.exists(yml_file)
