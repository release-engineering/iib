# SPDX-License-Identifier: GPL-3.0-or-later
import datetime
import json
import os
import tempfile
from textwrap import dedent
from unittest import mock

import pytest
import ruamel.yaml

from iib.exceptions import IIBError
from iib.workers.config import get_worker_config
from iib.workers.tasks.fbc_utils import (
    is_image_fbc,
    merge_catalogs_dirs,
    enforce_json_config_dir,
    extract_directory_from_image_non_privileged,
    extract_fbc_fragment,
    validate_yaml_config_dir,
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


@pytest.mark.parametrize('ldr_output', [['testoperator'], ['test1', 'test2'], []])
@mock.patch('os.listdir')
@mock.patch('iib.workers.tasks.fbc_utils.extract_directory_from_image_non_privileged')
def test_extract_fbc_fragment(mock_extract_dir, mock_osldr, ldr_output, tmpdir):
    test_fbc_fragment = "example.com/test/fbc_fragment:latest"
    mock_osldr.return_value = ldr_output
    # The function now adds -0 suffix by default when fragment_index is not provided
    fbc_fragment_base_path = os.path.join(
        tmpdir, f"{get_worker_config()['temp_fbc_fragment_path']}-0"
    )
    fbc_fragment_catalog_dir = os.path.join(
        fbc_fragment_base_path, os.path.basename(get_worker_config()['fbc_fragment_catalog_path'])
    )
    os.makedirs(fbc_fragment_catalog_dir)

    if not ldr_output:
        with pytest.raises(IIBError):
            extract_fbc_fragment(tmpdir, test_fbc_fragment)
    else:
        result_path, result_operators = extract_fbc_fragment(tmpdir, test_fbc_fragment)
        assert result_path == fbc_fragment_catalog_dir
        assert result_operators == ldr_output
        mock_extract_dir.assert_called_once_with(
            image=test_fbc_fragment,
            src_path=get_worker_config()['fbc_fragment_catalog_path'],
            dest_path=fbc_fragment_base_path,
        )
        mock_osldr.assert_called_once_with(fbc_fragment_catalog_dir)


@pytest.mark.parametrize('ldr_output', [['testoperator'], ['test1', 'test2']])
@mock.patch('os.listdir')
@mock.patch('iib.workers.tasks.fbc_utils.extract_directory_from_image_non_privileged')
def test_extract_fbc_fragment_with_index(mock_extract_dir, mock_osldr, ldr_output, tmpdir):
    """Test extract_fbc_fragment with non-zero fragment_index values."""
    test_fbc_fragment = "example.com/test/fbc_fragment:latest"
    mock_osldr.return_value = ldr_output

    # Test with fragment_index = 2
    fragment_index = 2
    fbc_fragment_base_path = os.path.join(
        tmpdir, f"{get_worker_config()['temp_fbc_fragment_path']}-{fragment_index}"
    )
    fbc_fragment_catalog_dir = os.path.join(
        fbc_fragment_base_path, os.path.basename(get_worker_config()['fbc_fragment_catalog_path'])
    )
    os.makedirs(fbc_fragment_catalog_dir)

    result_path, result_operators = extract_fbc_fragment(
        tmpdir, test_fbc_fragment, fragment_index=fragment_index
    )

    # Verify the path includes the correct index and catalog directory
    assert result_path == fbc_fragment_catalog_dir
    assert result_path.endswith(f"fbc-fragment-{fragment_index}/configs")
    assert result_operators == ldr_output

    # Verify the function was called with the correct path
    mock_extract_dir.assert_called_once_with(
        image=test_fbc_fragment,
        src_path=get_worker_config()['fbc_fragment_catalog_path'],
        dest_path=fbc_fragment_base_path,
    )
    mock_osldr.assert_called_once_with(fbc_fragment_catalog_dir)


@mock.patch('os.listdir')
@mock.patch('iib.workers.tasks.fbc_utils.extract_directory_from_image_non_privileged')
def test_extract_fbc_fragment_isolation(mock_extract_dir, mock_osldr, tmpdir):
    """Test that multiple fragments with different indices create isolated directories."""
    test_fbc_fragment1 = "example.com/test/fbc_fragment1:latest"
    test_fbc_fragment2 = "example.com/test/fbc_fragment2:latest"

    # Mock different outputs for each fragment
    mock_osldr.side_effect = [['operator1'], ['operator2']]

    fbc_fragment_base_path_0 = os.path.join(
        tmpdir, f"{get_worker_config()['temp_fbc_fragment_path']}-0"
    )
    fbc_fragment_base_path_1 = os.path.join(
        tmpdir, f"{get_worker_config()['temp_fbc_fragment_path']}-1"
    )
    os.makedirs(
        os.path.join(
            fbc_fragment_base_path_0,
            os.path.basename(get_worker_config()['fbc_fragment_catalog_path']),
        )
    )
    os.makedirs(
        os.path.join(
            fbc_fragment_base_path_1,
            os.path.basename(get_worker_config()['fbc_fragment_catalog_path']),
        )
    )

    # Extract first fragment with index 0
    path1, operators1 = extract_fbc_fragment(tmpdir, test_fbc_fragment1, fragment_index=0)

    # Extract second fragment with index 1
    path2, operators2 = extract_fbc_fragment(tmpdir, test_fbc_fragment2, fragment_index=1)

    # Verify paths are different and include correct indices
    assert path1 != path2
    assert path1.endswith("fbc-fragment-0/configs")
    assert path2.endswith("fbc-fragment-1/configs")

    # Verify operators are different (no cross-contamination)
    assert operators1 == ['operator1']
    assert operators2 == ['operator2']
    assert operators1 != operators2

    expected_calls = [
        mock.call(
            image=test_fbc_fragment1,
            src_path=get_worker_config()['fbc_fragment_catalog_path'],
            dest_path=fbc_fragment_base_path_0,
        ),
        mock.call(
            image=test_fbc_fragment2,
            src_path=get_worker_config()['fbc_fragment_catalog_path'],
            dest_path=fbc_fragment_base_path_1,
        ),
    ]
    mock_extract_dir.assert_has_calls(expected_calls, any_order=True)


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


def test_validate_yaml_config_dir_leaves_valid_yaml_and_ignores_json(tmpdir):
    """YAML is parsed and left as-is. .json files are not read."""
    yaml_file = os.path.join(tmpdir, "catalog.yaml")
    json_file = os.path.join(tmpdir, "catalog.json")
    yaml_bytes = b"schema: olm.package\nname: example\n"
    json_bytes = b"this is not json"

    with open(yaml_file, "wb") as w:
        w.write(yaml_bytes)
    with open(json_file, "wb") as w:
        w.write(json_bytes)

    validate_yaml_config_dir(str(tmpdir))

    with open(yaml_file, "rb") as r:
        assert r.read() == yaml_bytes
    with open(json_file, "rb") as r:
        assert r.read() == json_bytes


def test_validate_yaml_config_dir_raises_on_unparseable_yaml(tmpdir):
    """A .yaml file ruamel cannot consume fails and stays on disk unchanged."""
    yaml_file = os.path.join(tmpdir, "catalog.yaml")
    original = b"foo: [\n"

    with open(yaml_file, "wb") as w:
        w.write(original)

    with pytest.raises(IIBError) as exc_info:
        validate_yaml_config_dir(str(tmpdir))

    assert "Failed to parse YAML content" in str(exc_info.value)
    assert "catalog.yaml" in str(exc_info.value)
    with open(yaml_file, "rb") as r:
        assert r.read() == original


def test_validate_yaml_config_dir_raises_on_empty_yaml(tmpdir):
    """A 0-byte .yml file fails the same way enforce_json_config_dir does."""
    yaml_file = os.path.join(tmpdir, "catalog.yml")
    open(yaml_file, "w").close()

    with pytest.raises(IIBError) as exc_info:
        validate_yaml_config_dir(str(tmpdir))

    assert "Empty YAML file found" in str(exc_info.value)
    assert "catalog.yml" in str(exc_info.value)
    assert os.path.getsize(yaml_file) == 0


def test_validate_yaml_config_dir_raises_on_comments_only_yaml(tmpdir):
    """A comment-only YAML file has no documents and fails as empty."""
    yaml_file = os.path.join(tmpdir, "catalog.yaml")
    original = b"# only a comment\n"

    with open(yaml_file, "wb") as w:
        w.write(original)

    with pytest.raises(IIBError) as exc_info:
        validate_yaml_config_dir(str(tmpdir))

    assert "Empty YAML file found" in str(exc_info.value)
    assert "catalog.yaml" in str(exc_info.value)
    with open(yaml_file, "rb") as r:
        assert r.read() == original
    assert os.path.getsize(yaml_file) > 0


def test_validate_yaml_config_dir_accepts_multiple_documents(tmpdir):
    """A multi-document YAML file is fully parsed and left unchanged."""
    yaml_file = os.path.join(tmpdir, "catalog.yaml")
    original = b"foo: bar\n---\nbaz: qux\n"

    with open(yaml_file, "wb") as w:
        w.write(original)

    validate_yaml_config_dir(str(tmpdir))

    with open(yaml_file, "rb") as r:
        assert r.read() == original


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
