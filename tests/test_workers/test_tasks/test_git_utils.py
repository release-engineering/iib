# SPDX-License-Identifier: GPL-3.0-or-later
"""Basic unit tests for git_utils."""
import json
import logging
import os
import pytest
import re
import tempfile
import subprocess
import socket
import stat
from pathlib import Path
from unittest import mock

import requests
from operator_manifest.operator import ImageName

from iib.exceptions import IIBError
from iib.workers.tasks import git_utils
from iib.workers.tasks.utils import run_cmd
from iib.workers.tasks.git_utils import (
    clone_git_repo,
    push_configs_to_git,
    resolve_git_url,
    revert_last_commit,
)

GIT_BASE_URL = 'https://my-gitlab-instance.com/exd-guild-hello-operator-gitlab'
PUB_INDEX_IMAGE = 'registry-proxy.engineering.redhat.com/rh-osbs/iib-pub'
PUB_GIT_REPO = f"{GIT_BASE_URL}/iib-pub-index-configs.git"
PUB_TOKEN_NAME = "iibpubtoken"
PUB_TOKEN_VALUE = "iibpubabc123"
PUB_PENDING_INDEX_IMAGE = 'registry-proxy.engineering.redhat.com/rh-osbs/iib-pub-pending'
PUB_PENDING_GIT_REPO = f"{GIT_BASE_URL}/iib-pub-pending-index-configs.git"
PUB_PENDING_TOKEN_NAME = "iibpubpendingtoken"
PUB_PENDING_TOKEN_VALUE = "iibpubpendingabc123"
TESTING_REPO = f"{GIT_BASE_URL}/testing.git"
TESTING_TOKEN_VALUE = "abcdef"


@pytest.fixture()
def mock_gwc():
    with mock.patch('iib.workers.tasks.git_utils.get_worker_config') as mc:
        mc.return_value = {
            "iib_git_retry_times": 3,
            "iib_git_retry_delay": 0,
            "iib_index_configs_gitlab_tokens_map": {
                PUB_GIT_REPO: f"{PUB_TOKEN_NAME}:{PUB_TOKEN_VALUE}",
                PUB_PENDING_GIT_REPO: f"{PUB_PENDING_TOKEN_NAME}:{PUB_PENDING_TOKEN_VALUE}",
                TESTING_REPO: f"{TESTING_TOKEN_VALUE}:{TESTING_TOKEN_VALUE}:",
            },
        }
        yield mc


@pytest.fixture()
def gitlab_url_mapping():
    return {
        PUB_INDEX_IMAGE: PUB_GIT_REPO,
        PUB_PENDING_INDEX_IMAGE: PUB_PENDING_GIT_REPO,
    }


class RegexMatcher:
    """Class to use Regex matching in assert_has_calls.

    Example:
        mock_shutil.rmtree.assert_has_calls([
            mock.call(RegexMatcher(r".*/configs/operator1$")),
            mock.call(RegexMatcher(r".*/configs/operator2$")),
        ])
    """

    def __init__(self, pattern):
        """Initialize the RegexMatcher with the given pattern."""
        self.pattern = pattern

    def __eq__(self, other):
        """Check if the given string matches the pattern."""
        return bool(re.match(self.pattern, other))

    def __repr__(self):
        """Return the string representation of the RegexMatcher."""
        return f"RegexMatcher('{self.pattern}')"


def test_unmapped_git_token(mock_gwc):
    repo_url = f"{GIT_BASE_URL}/some-unknown-repo.git"
    expected_error = f"Missing key '{repo_url}' in 'iib_index_configs_gitlab_tokens_map'"
    with pytest.raises(IIBError, match=expected_error):
        git_token_name, git_token = git_utils.get_git_token(repo_url)


@pytest.mark.parametrize(
    "repo_url,expected_token_name,expected_token_value",
    [
        (PUB_GIT_REPO, PUB_TOKEN_NAME, PUB_TOKEN_VALUE),
        (PUB_PENDING_GIT_REPO, PUB_PENDING_TOKEN_NAME, PUB_PENDING_TOKEN_VALUE),
        (TESTING_REPO, TESTING_TOKEN_VALUE, TESTING_TOKEN_VALUE),
    ],
)
def test_get_git_token(repo_url, expected_token_name, expected_token_value, mock_gwc):
    git_token_name, git_token_value = git_utils.get_git_token(repo_url)
    assert git_token_name == expected_token_name
    assert git_token_value == expected_token_value


@pytest.mark.parametrize(
    "repo_url, token_value, expected_err",
    [
        (
            TESTING_REPO,
            TESTING_TOKEN_VALUE,
            f"Invalid token format for '{TESTING_REPO}' in 'iib_index_configs_gitlab_tokens_map'. Expected 'token_name:token_value'.",  # noqa: E501
        ),
        (
            TESTING_REPO,
            "",
            f"Invalid token format for '{TESTING_REPO}' in 'iib_index_configs_gitlab_tokens_map'. Expected 'token_name:token_value'.",  # noqa: E501
        ),
        (
            TESTING_REPO,
            ":some_value",
            f"Invalid token format for '{TESTING_REPO}' in 'iib_index_configs_gitlab_tokens_map'. Expected 'token_name:token_value'.",  # noqa: E501
        ),
        (
            TESTING_REPO,
            "some_name:",
            f"Invalid token format for '{TESTING_REPO}' in 'iib_index_configs_gitlab_tokens_map'. Expected 'token_name:token_value'.",  # noqa: E501
        ),
    ],
)
def test_get_git_token_missing_name_value(repo_url, token_value, expected_err, mock_gwc):
    with mock.patch('iib.workers.tasks.git_utils.get_worker_config') as mc:
        mc.return_value = {"iib_index_configs_gitlab_tokens_map": {repo_url: token_value}}
        with pytest.raises(IIBError, match=expected_err):
            git_utils.get_git_token(repo_url)


def test_unmapped_git_url(mock_gwc, gitlab_url_mapping, caplog):
    # Setting the logging level via caplog.set_level is not sufficient. The flask
    # related settings from previous tests interfere with this.
    git_logger = logging.getLogger('iib.workers.tasks.git_utils')
    git_logger.disabled = False
    git_logger.setLevel(logging.DEBUG)

    index_image = ImageName.parse("some-registry.com/test/image:latest")
    index_no_tag = f"{index_image.registry}/{index_image.namespace}/{index_image.repo}"
    expected_warning = f"Missing key '{index_no_tag}' in 'iib_web_index_to_gitlab_push_map'"
    res = resolve_git_url(index_image, gitlab_url_mapping)
    assert not res
    assert expected_warning in caplog.messages


@pytest.mark.parametrize(
    "from_index,expected_git_repo",
    [
        (
            "registry-proxy.engineering.redhat.com/rh-osbs/iib-pub-pending:v4.19",
            PUB_PENDING_GIT_REPO,
        ),
        (
            "registry-proxy.engineering.redhat.com/rh-osbs/iib-pub:v4.20",
            PUB_GIT_REPO,
        ),
    ],
)
def test_resolve_git_url(from_index, expected_git_repo, mock_gwc, gitlab_url_mapping):
    mapped_git_repo = git_utils.resolve_git_url(from_index, gitlab_url_mapping)
    assert mapped_git_repo == expected_git_repo


@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
def test_push_configs_to_git_aborts_without_repo_map(mock_ggt, mock_cmd) -> None:
    """Ensure the ``push_configs_to_git`` will not store the catalog to git without the repo map."""
    res = push_configs_to_git(
        request_id=1,
        from_index="some-registry.com/foobar:latest",
        src_configs_path="/configs",
        index_repo_map={},
    )

    assert not res
    mock_ggt.assert_not_called()
    mock_cmd.assert_not_called()


@mock.patch("iib.workers.tasks.git_utils.tempfile")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.validate_git_remote_branch")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
def test_push_configs_to_git_no_changes(
    mock_ggt,
    mock_validate_branch,
    mock_clone,
    mock_tempfile,
    gitlab_url_mapping,
    caplog,
) -> None:
    """Ensure the ``push_configs_to_git`` gracefully exit when no changes are made to push."""
    mock_ggt.return_value = "foo", "bar"

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as tempdir:

        # Create a directory for configs and other to simulate the remote cloned repository
        remote_repository = os.path.join(tempdir, "fake_git_repo")
        local_data = os.path.join(tempdir, "configs")
        for dir in [remote_repository, local_data]:
            os.mkdir(dir)

        # Ensure the remote repository dir is a git repo
        run_cmd(["git", "-C", remote_repository, "init"])

        # Make the remote repository the value from tempdir on push_configs_to_git
        mock_tempfile.TemporaryDirectory.return_value.__enter__.return_value = remote_repository

        # Test
        push_configs_to_git(
            request_id=1,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=local_data,
            index_repo_map=gitlab_url_mapping,
        )

        assert "No changes to commit." in caplog.messages
        mock_validate_branch.assert_called_once_with(PUB_GIT_REPO, "latest")
        mock_clone.assert_called_once_with(PUB_GIT_REPO, "latest", "foo", "bar", remote_repository)


@mock.patch("iib.workers.tasks.git_utils.tempfile")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.validate_git_remote_branch")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
def test_push_configs_to_git_untracked_files(
    mock_ggt,
    mock_validate_branch,
    mock_clone,
    mock_commit_and_push,
    mock_tempfile,
    gitlab_url_mapping,
    caplog,
) -> None:
    """Ensure the ``push_configs_to_git`` performs the commit and push for new (untracked) files."""
    mock_ggt.return_value = "foo", "bar"

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as tempdir:

        # Create a directory for configs and other to simulate the remote cloned repository
        remote_repository = os.path.join(tempdir, "fake_git_repo")
        local_data = os.path.join(tempdir, "configs")
        operator_path = os.path.join(local_data, "test-operator")
        for dir in [remote_repository, local_data, operator_path]:
            os.mkdir(dir)

        # Add a new operator for the local data
        operator_data = {"foo": "bar"}
        with open(os.path.join(operator_path, "catalog.json"), 'w') as f:
            json.dump(operator_data, f)

        # Ensure the remote repository dir is a git repo
        run_cmd(["git", "-C", remote_repository, "init"])

        # Make the remote repository the value from tempdir on push_configs_to_git
        mock_tempfile.TemporaryDirectory.return_value.__enter__.return_value = remote_repository

        # Test
        push_configs_to_git(
            request_id=1,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=local_data,
            index_repo_map=gitlab_url_mapping,
        )

        assert "No changes to commit." not in caplog.messages
        mock_validate_branch.assert_called_once_with(PUB_GIT_REPO, "latest")
        mock_clone.assert_called_once_with(PUB_GIT_REPO, "latest", "foo", "bar", remote_repository)
        mock_commit_and_push.assert_called_once_with(
            1, remote_repository, PUB_GIT_REPO, "latest", None
        )


@mock.patch("iib.workers.tasks.git_utils.shutil")
@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.os.listdir")
def test_push_configs_to_git_empty_repository(
    mock_listdir,
    mock_commit_and_push,
    mock_clone,
    mock_ggt,
    mock_cmd,
    mock_shutil,
    mock_gwc,
    gitlab_url_mapping,
):
    """Ensure it properly works with an empty repository."""
    mock_ggt.return_value = "foo", "bar"
    mock_cmd.return_value = "main"
    mock_clone.return_value = None
    mock_commit_and_push.return_value = None

    # Mock the listdir calls
    mock_listdir.side_effect = [
        [],  # Source configs (empty)
        ["operator1", "operator2"],  # Repo configs (operators in git)
    ]

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as empty_repo:
        configs_empty_dir = os.path.join(empty_repo, "configs")
        os.mkdir(configs_empty_dir)

        push_configs_to_git(
            request_id=1,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=configs_empty_dir,
            index_repo_map=gitlab_url_mapping,
        )

        mock_ggt.assert_called_once_with(
            'https://my-gitlab-instance.com/exd-guild-hello-operator-gitlab/iib-pub-index-configs.git'  # noqa: E501
        )
        mock_clone.assert_called_once_with(PUB_GIT_REPO, "latest", "foo", "bar", mock.ANY)
        mock_commit_and_push.assert_called_once()
        # commit_and_push is called with positional arguments, not keyword arguments
        call_args = mock_commit_and_push.call_args
        assert call_args[0][0] == 1  # request_id
        assert call_args[0][2] == PUB_GIT_REPO  # repo_url
        assert call_args[0][3] == "latest"  # branch
        mock_shutil.copytree.assert_called_once_with(configs_empty_dir, mock.ANY)


@mock.patch("iib.workers.tasks.git_utils.shutil")
@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.os.listdir")
def test_push_configs_to_git_existing_repository(
    mock_listdir,
    mock_commit_and_push,
    mock_clone,
    mock_ggt,
    mock_cmd,
    mock_shutil,
    mock_gwc,
    gitlab_url_mapping,
):
    """Ensure it properly works with a repository already containing an operator."""
    mock_ggt.return_value = "foo", "bar"
    mock_cmd.return_value = "main"
    mock_clone.return_value = None
    mock_commit_and_push.return_value = None

    # Mock the listdir calls
    mock_listdir.side_effect = [
        ["operator1", "operator2"],  # Source configs
        ["operator1", "operator2", "operator3", "operator4"],  # Repo configs
    ]

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as empty_repo:
        configs_dir = os.path.join(empty_repo, "configs")
        os.mkdir(configs_dir)

        for i in range(2):
            operator_dir = os.path.join(configs_dir, f"operator{i + 1}")
            os.mkdir(operator_dir)
            with open(f"{operator_dir}/catalog.json", 'w') as f:
                f.write('{"foo": "bar"}')

        push_configs_to_git(
            request_id=1,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=configs_dir,
            index_repo_map=gitlab_url_mapping,
        )

        mock_ggt.assert_called_once_with(
            'https://my-gitlab-instance.com/exd-guild-hello-operator-gitlab/iib-pub-index-configs.git'  # noqa: E501
        )
        mock_clone.assert_called_once_with(PUB_GIT_REPO, "latest", "foo", "bar", mock.ANY)
        mock_commit_and_push.assert_called_once()
        # commit_and_push is called with positional arguments, not keyword arguments
        call_args = mock_commit_and_push.call_args
        assert call_args[0][0] == 1  # request_id
        assert call_args[0][2] == PUB_GIT_REPO  # repo_url
        assert call_args[0][3] == "latest"  # branch
        mock_shutil.copytree.assert_has_calls(
            [
                mock.call(f"{configs_dir}/operator1", mock.ANY, dirs_exist_ok=True),
                mock.call(f"{configs_dir}/operator2", mock.ANY, dirs_exist_ok=True),
            ]
        )


@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
def test_revert_last_commit_aborts_without_repo_map(mock_ggt, mock_cmd) -> None:
    """Ensure the ``revert_last_commit`` will not store the catalog to git without the repo map."""
    res = revert_last_commit(
        request_id=1,
        from_index="some-registry.com/foobar:latest",
        index_repo_map={},
    )

    assert not res
    mock_ggt.assert_not_called()
    mock_cmd.assert_not_called()


@pytest.mark.parametrize(
    "token_name,token_secret",
    [
        ("token", "token_super_secret"),
        ("secret-token", "Sup3r_S3cr31-T0ken"),
        ("secret-token", "Sup3r_S3cr31-T0ken"),
        ("fake_GH-secret", "ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789"),
        ("F4k3-G1tL4b-T0k3n", "glpat-ABcdeF5g6HIjkl1Mnop11"),
    ],
)
@mock.patch("iib.workers.tasks.utils.subprocess")
def test_clone_git_repo_wont_leak_credentials(
    mock_subprocess, token_name, token_secret, caplog, tmp_path
) -> None:
    # Setting the logging level via caplog.set_level is not sufficient. The flask
    # related settings from previous tests interfere with this.
    git_logger = logging.getLogger('iib.workers.tasks.utils')
    git_logger.disabled = False
    git_logger.setLevel(logging.DEBUG)

    # Prepare the subprocess mock
    mock_run_result = mock.MagicMock()
    mock_run_result.returncode = 0
    mock_run_result.stdout = ''
    mock_subprocess.run.return_value = mock_run_result
    default_run_cmd_args = {
        "universal_newlines": True,
        "encoding": "utf-8",
        "stderr": mock_subprocess.PIPE,
        "stdout": mock_subprocess.PIPE,
    }

    # Git clone params
    branch = "main"
    local_repo_path = str(tmp_path / "repo")
    remote_url = f"https://{token_name}:{token_secret}@fake_repo"

    # Test
    clone_git_repo(
        repo_url="https://fake_repo",
        branch=branch,
        token_name=token_name,
        token=token_secret,
        local_repo_path=local_repo_path,
    )

    checkout = mock_subprocess.run.call_args_list[0].args[0][-1]
    mock_subprocess.run.assert_has_calls(
        [
            mock.call(
                ["git", "clone", "--depth", "1", "--branch", branch, remote_url, checkout],
                **default_run_cmd_args,
            ),
            mock.call(["git", "-C", local_repo_path, "log", "-n1"], **default_run_cmd_args),
        ],
        any_order=True,
    )

    # Ensure the `super_secret_token` isn't leaked
    for msg in caplog.messages:
        assert msg.find(token_secret) == -1

    # Ensure the sanitized log is present
    expected_log = (
        f'Running the command "git clone --depth 1 --branch {branch} '
        f'https://*****:*******@fake_repo {checkout}"'
    )
    assert expected_log in caplog.messages


@mock.patch("iib.workers.tasks.utils.subprocess")
def test_clone_git_repo_percent_encodes_credentials(mock_subprocess, tmp_path) -> None:
    mock_run_result = mock.MagicMock()
    mock_run_result.returncode = 0
    mock_run_result.stdout = ''
    mock_subprocess.run.return_value = mock_run_result

    clone_git_repo(
        repo_url="https://fake_repo",
        branch="main",
        token_name="token@name",
        token="part1@part2",
        local_repo_path=str(tmp_path / "repo"),
    )

    clone_call = mock_subprocess.run.call_args_list[0]
    assert clone_call.args[0] == [
        "git",
        "clone",
        "--depth",
        "1",
        "--branch",
        "main",
        "https://token%40name:part1%40part2@fake_repo",
        mock.ANY,
    ]


@mock.patch("iib.workers.tasks.utils.subprocess")
def test_clone_git_repo_no_credentials(mock_subprocess, caplog, tmp_path) -> None:
    # Setting the logging level via caplog.set_level is not sufficient. The flask
    # related settings from previous tests interfere with this.
    git_logger = logging.getLogger('iib.workers.tasks.utils')
    git_logger.disabled = False
    git_logger.setLevel(logging.DEBUG)

    # Prepare the subprocess mock
    mock_run_result = mock.MagicMock()
    mock_run_result.returncode = 0
    mock_run_result.stdout = ''
    mock_subprocess.run.return_value = mock_run_result
    default_run_cmd_args = {
        "universal_newlines": True,
        "encoding": "utf-8",
        "stderr": mock_subprocess.PIPE,
        "stdout": mock_subprocess.PIPE,
    }

    # Git clone params
    branch = "main"
    local_repo_path = str(tmp_path / "repo")
    remote_url = "https://fake_repo"
    expected_url = "https://:@fake_repo"

    # Test
    clone_git_repo(
        repo_url=remote_url,
        branch=branch,
        token_name="",
        token="",
        local_repo_path=local_repo_path,
    )

    checkout = mock_subprocess.run.call_args_list[0].args[0][-1]
    mock_subprocess.run.assert_has_calls(
        [
            mock.call(
                ["git", "clone", "--depth", "1", "--branch", branch, expected_url, checkout],
                **default_run_cmd_args,
            ),
            mock.call(["git", "-C", local_repo_path, "log", "-n1"], **default_run_cmd_args),
        ],
        any_order=True,
    )

    # Ensure the sanitized log is present
    expected_log = (
        'Running the command "git clone --depth 1 --branch '
        f'{branch} https://*****:*******@fake_repo {checkout}"'
    )
    assert expected_log in caplog.messages


@mock.patch('iib.workers.tasks.git_utils._create_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
@mock.patch('iib.workers.tasks.git_utils.commit_and_push')
@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_create_mr_success(
    mock_run_cmd, mock_commit_and_push, mock_get_git_token, mock_create_gitlab_mr
):
    """Test successful creation of merge request."""
    mock_get_git_token.return_value = (PUB_TOKEN_NAME, PUB_TOKEN_VALUE)
    mock_run_cmd.return_value = "Success"
    mock_commit_and_push.return_value = None
    mock_create_gitlab_mr.return_value = {
        'mr_id': '123',
        'mr_url': 'https://my-gitlab-instance.com/project/merge_requests/123',
        'source_branch': 'iib-request-456-v4.19',
    }

    with tempfile.TemporaryDirectory(prefix="test-git-repo") as test_repo:
        # Initialize git repo
        run_cmd(f"git -C {test_repo} init".split(), strict=False)
        run_cmd(f"git -C {test_repo} config user.name 'Test'".split(), strict=False)
        run_cmd(f"git -C {test_repo} config user.email 'test@example.com'".split(), strict=False)

        # Create a test file to commit
        with open(f"{test_repo}/test.txt", "w") as f:
            f.write("test content")

        run_cmd(f"git -C {test_repo} add test.txt".split(), strict=False)

        # Test create_mr
        result = git_utils.create_mr(
            request_id=456,
            local_repo_path=test_repo,
            repo_url=PUB_GIT_REPO,
            branch="v4.19",
            commit_message="Test commit",
        )

        # Verify results
        assert result['mr_id'] == '123'
        assert result['mr_url'] == 'https://my-gitlab-instance.com/project/merge_requests/123'
        assert result['source_branch'] == 'iib-request-456-v4.19'

        # Verify git commands were called
        mock_run_cmd.assert_any_call(
            ["git", "-C", test_repo, "checkout", "-b", "iib-request-456-v4.19"],
            exc_msg="Error creating feature branch",
        )

        # Verify commit_and_push was called with correct parameters
        mock_commit_and_push.assert_called_once_with(
            request_id=456,
            local_repo_path=test_repo,
            repo_url=PUB_GIT_REPO,
            branch="iib-request-456-v4.19",
            commit_message="Test commit",
        )

        # Verify GitLab API was called
        mock_create_gitlab_mr.assert_called_once_with(
            PUB_GIT_REPO, PUB_TOKEN_VALUE, "iib-request-456-v4.19", "v4.19", 456
        )


@mock.patch('iib.workers.tasks.git_utils._close_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils._delete_gitlab_branch')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
def test_close_mr_success(mock_get_git_token, mock_delete_gitlab_branch, mock_close_gitlab_mr):
    """Test successful closing of merge request."""
    mock_get_git_token.return_value = (PUB_TOKEN_NAME, PUB_TOKEN_VALUE)
    mock_close_gitlab_mr.return_value = None

    mr_details = {
        'mr_id': '123',
        'mr_url': 'https://my-gitlab-instance.com/project/merge_requests/123',
        'source_branch': 'iib-request-456-v4.19',
    }

    # Test close_mr
    git_utils.close_mr(mr_details, PUB_GIT_REPO)

    # Verify GitLab API was called
    mock_close_gitlab_mr.assert_called_once_with(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')
    mock_delete_gitlab_branch.assert_called_once_with(
        PUB_GIT_REPO, PUB_TOKEN_VALUE, 'iib-request-456-v4.19'
    )


@mock.patch('iib.workers.tasks.git_utils._close_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils._delete_gitlab_branch')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
def test_close_mr_branch_delete_failure_is_logged_and_does_not_fail_request(
    mock_get_git_token, mock_delete_gitlab_branch, mock_close_gitlab_mr, caplog
):
    """A branch cleanup failure does not fail a request after the MR was closed."""
    mock_get_git_token.return_value = (PUB_TOKEN_NAME, PUB_TOKEN_VALUE)
    mock_delete_gitlab_branch.side_effect = IIBError(
        'Forbidden: https://user:secret@gitlab.example/api'
    )
    mr_details = {'mr_id': '123', 'source_branch': 'iib-request-456-v4.19'}

    git_utils.close_mr(mr_details, PUB_GIT_REPO)

    mock_close_gitlab_mr.assert_called_once_with(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')
    assert (
        'Failed to delete source branch for MR 123: '
        'Forbidden: https://*****:*******@gitlab.example/api'
    ) in caplog.text
    assert 'https://user:secret@gitlab.example/api' not in caplog.text


@mock.patch('iib.workers.tasks.git_utils._get_gitlab_mr_source_branch')
@mock.patch('iib.workers.tasks.git_utils._close_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils._delete_gitlab_branch')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
def test_close_mr_fetches_source_branch_when_missing(
    mock_get_git_token, mock_delete_gitlab_branch, mock_close_gitlab_mr, mock_get_source_branch
):
    """Older MR details still allow branch cleanup by looking up the MR."""
    mock_get_git_token.return_value = (PUB_TOKEN_NAME, PUB_TOKEN_VALUE)
    mock_get_source_branch.return_value = 'iib-request-456-v4.19'

    git_utils.close_mr({'mr_id': '123'}, PUB_GIT_REPO)

    mock_close_gitlab_mr.assert_called_once_with(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')
    mock_get_source_branch.assert_called_once_with(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')
    mock_delete_gitlab_branch.assert_called_once_with(
        PUB_GIT_REPO, PUB_TOKEN_VALUE, 'iib-request-456-v4.19'
    )


@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
def test_get_gitlab_mr_source_branch_success(mock_get):
    """Return the source branch from the fetched merge request."""
    response = mock.Mock()
    response.ok = True
    response.json.return_value = {'source_branch': 'feature/branch'}
    mock_get.return_value = response

    result = git_utils._get_gitlab_mr_source_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')

    assert result == 'feature/branch'
    call_args = mock_get.call_args
    assert call_args[0][0].endswith('/merge_requests/123')
    assert call_args[1]['headers']['Authorization'] == f'Bearer {PUB_TOKEN_VALUE}'
    assert call_args[1]['timeout'] == 3


@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
def test_get_gitlab_mr_source_branch_http_error(mock_get):
    """Reject a non-successful GitLab response."""
    response = mock.Mock()
    response.ok = False
    response.status_code = 503
    mock_get.return_value = response

    with pytest.raises(IIBError, match='Failed to retrieve merge request 123: 503'):
        git_utils._get_gitlab_mr_source_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')

    response.json.assert_not_called()


@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
def test_get_gitlab_mr_source_branch_invalid_json(mock_get):
    """Convert invalid JSON into an IIBError."""
    response = mock.Mock()
    response.ok = True
    response.json.side_effect = ValueError('invalid JSON')
    mock_get.return_value = response

    with pytest.raises(IIBError, match='Invalid response retrieving merge request 123'):
        git_utils._get_gitlab_mr_source_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')


@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
def test_get_gitlab_mr_source_branch_non_dict_response(mock_get):
    """Reject a JSON response that is not an object."""
    response = mock.Mock()
    response.ok = True
    response.json.return_value = ['feature/branch']
    mock_get.return_value = response

    with pytest.raises(IIBError, match='Invalid response retrieving merge request 123'):
        git_utils._get_gitlab_mr_source_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')


@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
def test_get_gitlab_mr_source_branch_missing_source_branch(mock_get):
    """Reject a merge request response without source_branch."""
    response = mock.Mock()
    response.ok = True
    response.json.return_value = {'id': 123}
    mock_get.return_value = response

    with pytest.raises(IIBError, match='Missing source_branch for merge request 123'):
        git_utils._get_gitlab_mr_source_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')


@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
def test_get_gitlab_mr_source_branch_network_error(mock_get):
    """Wrap request exceptions as IIBError while preserving the cause."""
    request_error = requests.RequestException('Connection timed out')
    mock_get.side_effect = request_error

    with pytest.raises(IIBError, match='GitLab API request failed: Connection timed out') as exc:
        git_utils._get_gitlab_mr_source_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')

    assert exc.value.__cause__ is request_error


@pytest.mark.parametrize(
    'statuses, pipeline_status, error',
    [
        (['mergeable'], None, None),
        (['preparing', 'checking', 'mergeable'], None, None),
        (['checking', 'ci_must_pass', 'ci_still_running', 'mergeable'], 'running', None),
        (['conflict'], None, 'Repair MR 123 cannot be merged \\(conflict\\)'),
        (['ci_must_pass'] * 4, None, 'Timed out waiting for repair MR 123'),
        (
            ['ci_must_pass'],
            'failed',
            'Repair MR 123 cannot be merged because its pipeline did not pass',
        ),
    ],
)
@mock.patch.object(git_utils, 'time')
@mock.patch.object(git_utils, '_get_gitlab_mr')
@mock.patch.object(git_utils, 'get_worker_config')
@mock.patch.object(git_utils, 'get_git_token', return_value=('git', PUB_TOKEN_VALUE))
def test_wait_for_mr_to_be_mergeable(
    mock_token, mock_config, mock_get, mock_time, statuses, pipeline_status, error
):
    mock_config.return_value = {'iib_konflux_pipeline_timeout': 8, 'iib_gitlab_api_timeout': 3}
    mock_get.side_effect = [
        {
            'detailed_merge_status': status,
            'head_pipeline': {'status': pipeline_status} if pipeline_status else None,
        }
        for status in statuses
    ]
    mock_time.monotonic.side_effect = iter(range(20))

    if error:
        with pytest.raises(IIBError, match=error):
            git_utils.wait_for_mr_to_be_mergeable({'mr_id': '123'}, PUB_GIT_REPO)
    else:
        git_utils.wait_for_mr_to_be_mergeable({'mr_id': '123'}, PUB_GIT_REPO)

    assert mock_get.call_count == len(statuses)
    if pipeline_status == 'failed':
        mock_time.sleep.assert_not_called()
    assert mock_get.call_args_list[0] == mock.call(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123', timeout=3)


def test_close_mr_missing_mr_id():
    """Test close_mr with missing mr_id."""
    mr_details = {
        'mr_url': 'https://my-gitlab-instance.com/project/merge_requests/123',
        'source_branch': 'iib-request-456-v4.19',
    }

    with pytest.raises(IIBError, match="Missing mr_id in mr_details"):
        git_utils.close_mr(mr_details, PUB_GIT_REPO)


@pytest.mark.parametrize(
    "repo_url,expected_api_url,expected_project_path",
    [
        (
            PUB_GIT_REPO,
            'https://my-gitlab-instance.com/api/v4',
            'exd-guild-hello-operator-gitlab/iib-pub-index-configs',
        ),
        (
            PUB_GIT_REPO.replace('.git', ''),
            'https://my-gitlab-instance.com/api/v4',
            'exd-guild-hello-operator-gitlab/iib-pub-index-configs',
        ),
        (
            'https://gitlab.com/mygroup/myproject.git',
            'https://gitlab.com/api/v4',
            'mygroup/myproject',
        ),
        (
            'https://gitlab.com/mygroup/subgroup/myproject.git',
            'https://gitlab.com/api/v4',
            'mygroup/subgroup/myproject',
        ),
        ('https://gitlab.com/myproject.git', 'https://gitlab.com/api/v4', 'myproject'),
        (
            'https://git-user:git-secret@gitlab.com/myproject.git',
            'https://gitlab.com/api/v4',
            'myproject',
        ),
    ],
)
def test_extract_gitlab_info_success(repo_url, expected_api_url, expected_project_path):
    """Test successful extraction of GitLab info from valid repository URLs."""
    api_url, project_path = git_utils._extract_gitlab_info(repo_url)
    assert api_url == expected_api_url
    assert project_path == expected_project_path


@mock.patch('iib.workers.tasks.git_utils.requests_session.post')
def test_create_gitlab_mr_sanitizes_credentials_in_error_response(mock_requests_post, caplog):
    secret = 'gitlab-secret-token'
    mock_response = mock.Mock()
    mock_response.ok = False
    mock_response.status_code = 400
    mock_response.json.return_value = {'message': 'Internal Server Error'}
    mock_response.text = (
        f'GitLab proxy failed for https://user:{secret}@gitlab.example.com/group/project.git'
    )
    mock_requests_post.return_value = mock_response

    with pytest.raises(IIBError):
        git_utils._create_gitlab_mr(
            PUB_GIT_REPO,
            'gitlab-token',
            'source',
            'target',
            123,
        )

    assert secret not in caplog.text
    assert 'https://*****:*******@gitlab.example.com/group/project.git' in caplog.text


@pytest.mark.parametrize(
    "invalid_url",
    [
        'https://',  # Missing domain
        'https://gitlab.com',  # Missing path
    ],
)
def test_extract_gitlab_info_invalid_format(invalid_url):
    """Test _extract_gitlab_info with invalid URL formats."""
    with pytest.raises(IIBError, match="Invalid GitLab repository URL format"):
        git_utils._extract_gitlab_info(invalid_url)


@pytest.mark.parametrize(
    "unsupported_url",
    [
        'git://example.com/repo.git',  # git protocol
        'http://gitlab.com/repo.git',  # http protocol
        'ssh://git@gitlab.com/repo.git',  # ssh protocol
    ],
)
def test_extract_gitlab_info_unsupported_scheme(unsupported_url):
    """Test _extract_gitlab_info with unsupported URL schemes."""
    with pytest.raises(IIBError, match="Unsupported repository URL format"):
        git_utils._extract_gitlab_info(unsupported_url)


@mock.patch('iib.workers.tasks.git_utils.requests_session.post')
def test_create_gitlab_mr_success(mock_requests_post):
    """Test successful GitLab API call for creating MR."""
    # Mock successful response
    mock_response = mock.Mock()
    mock_response.ok = True
    mock_response.json.return_value = {
        'iid': 123,
        'web_url': 'https://my-gitlab-instance.com/project/merge_requests/123',
    }
    mock_requests_post.return_value = mock_response

    result = git_utils._create_gitlab_mr(
        repo_url=PUB_GIT_REPO,
        git_token=PUB_TOKEN_VALUE,
        source_branch='feature-branch',
        target_branch='main',
        request_id=456,
    )

    assert result['mr_id'] == '123'
    assert result['mr_url'] == 'https://my-gitlab-instance.com/project/merge_requests/123'
    assert result['source_branch'] == 'feature-branch'

    # Verify API call
    mock_requests_post.assert_called_once()
    call_args = mock_requests_post.call_args
    assert 'https://my-gitlab-instance.com/api/v4/projects/' in call_args[0][0]
    assert call_args[1]['headers']['Authorization'] == f'Bearer {PUB_TOKEN_VALUE}'


@mock.patch('iib.workers.tasks.git_utils.requests_session.post')
def test_create_gitlab_mr_retries_when_source_branch_cache_is_stale(mock_requests_post):
    """A missing source branch among other validation errors is retried."""
    stale_branch_response = mock.Mock()
    stale_branch_response.ok = False
    stale_branch_response.status_code = 400
    stale_branch_response.text = '{"message":{"source_branch":["does not exist","is invalid"]}}'
    stale_branch_response.json.return_value = {
        'message': {'source_branch': ['does not exist', 'is invalid']}
    }

    success_response = mock.Mock()
    success_response.ok = True
    success_response.json.return_value = {
        'iid': 123,
        'web_url': 'https://my-gitlab-instance.com/project/merge_requests/123',
    }
    mock_requests_post.side_effect = [
        stale_branch_response,
        stale_branch_response,
        success_response,
    ]

    result = git_utils._create_gitlab_mr(
        repo_url=PUB_GIT_REPO,
        git_token=PUB_TOKEN_VALUE,
        source_branch='feature-branch',
        target_branch='main',
        request_id=456,
    )

    assert result['mr_id'] == '123'
    assert mock_requests_post.call_count == 3


@mock.patch('iib.workers.tasks.git_utils.requests_session.post')
def test_create_gitlab_mr_stops_after_source_branch_cache_retries(mock_requests_post):
    """A persistently missing source branch fails after the bounded retry window."""
    stale_branch_response = mock.Mock()
    stale_branch_response.ok = False
    stale_branch_response.status_code = 400
    stale_branch_response.text = '{"message":{"source_branch":["does not exist"]}}'
    stale_branch_response.json.return_value = {'message': {'source_branch': ['does not exist']}}
    mock_requests_post.return_value = stale_branch_response

    with pytest.raises(IIBError, match="Failed to create merge request: 400") as exc_info:
        git_utils._create_gitlab_mr(
            repo_url=PUB_GIT_REPO,
            git_token=PUB_TOKEN_VALUE,
            source_branch='feature-branch',
            target_branch='main',
            request_id=456,
        )

    assert mock_requests_post.call_count == 4
    assert stale_branch_response.text in str(exc_info.value)


@mock.patch('iib.workers.tasks.git_utils.requests_session.put')
def test_close_gitlab_mr_success(mock_requests_put):
    """Test successful GitLab API call for closing MR."""
    # Mock successful response
    mock_response = mock.Mock()
    mock_response.ok = True
    mock_requests_put.return_value = mock_response

    git_utils._close_gitlab_mr(repo_url=PUB_GIT_REPO, git_token=PUB_TOKEN_VALUE, mr_id='123')

    # Verify API call
    mock_requests_put.assert_called_once()
    call_args = mock_requests_put.call_args
    assert 'https://my-gitlab-instance.com/api/v4/projects/' in call_args[0][0]
    assert call_args[1]['headers']['Authorization'] == f'Bearer {PUB_TOKEN_VALUE}'
    assert call_args[1]['json']['state_event'] == 'close'


@pytest.mark.parametrize(
    'response_data',
    [
        [],
        'Bad Request',
        None,
        {'message': 'Bad Request'},
        {'message': None},
    ],
)
@mock.patch('iib.workers.tasks.git_utils.requests_session.post')
def test_create_gitlab_mr_non_dict_error_data_uses_generic_error_path(
    mock_requests_post, response_data, caplog
):
    """Valid non-dictionary error data is handled as a generic GitLab API failure."""
    mock_response = mock.Mock()
    mock_response.ok = False
    mock_response.status_code = 400
    mock_response.text = 'Unexpected response'
    mock_response.json.return_value = response_data
    mock_requests_post.return_value = mock_response

    with pytest.raises(IIBError, match="Failed to create merge request: 400"):
        git_utils._create_gitlab_mr(
            repo_url=PUB_GIT_REPO,
            git_token=PUB_TOKEN_VALUE,
            source_branch='feature-branch',
            target_branch='main',
            request_id=456,
        )

    assert mock_requests_post.call_count == 1
    assert (
        'Failed to create merge request. Status: 400, Response: Unexpected response'
        in caplog.messages
    )


@pytest.mark.parametrize(
    "status_code,error_message",
    [
        (400, "Bad Request"),
        (500, "Internal Server Error"),
    ],
)
@mock.patch('iib.workers.tasks.git_utils.requests_session.post')
@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
@mock.patch('iib.workers.tasks.git_utils.time.sleep')
def test_create_gitlab_mr_http_errors(
    mock_sleep, mock_get, mock_requests_post, status_code, error_message
):
    """Test GitLab API call for creating MR with various HTTP error responses."""
    # Mock error response
    mock_response = mock.Mock()
    mock_response.ok = False
    mock_response.status_code = status_code
    mock_response.text = error_message
    mock_response.json.side_effect = ValueError("Invalid JSON response")
    mock_requests_post.return_value = mock_response

    mock_get.return_value.json.return_value = []
    with pytest.raises(IIBError, match=f"Failed to create merge request: {status_code}"):
        git_utils._create_gitlab_mr(
            repo_url=PUB_GIT_REPO,
            git_token=PUB_TOKEN_VALUE,
            source_branch='feature-branch',
            target_branch='main',
            request_id=456,
        )

    assert mock_requests_post.call_count == (2 if status_code == 500 else 1)


@mock.patch('iib.workers.tasks.git_utils.requests_session.post')
def test_create_gitlab_mr_network_errors(mock_requests_post):
    """Test GitLab API call for creating MR with network/connection errors."""
    # Mock network error - RequestException is the base class that catches all requests exceptions
    mock_requests_post.side_effect = requests.RequestException("Network error occurred")

    with pytest.raises(IIBError, match="GitLab API request failed: Network error occurred"):
        git_utils._create_gitlab_mr(
            repo_url=PUB_GIT_REPO,
            git_token=PUB_TOKEN_VALUE,
            source_branch='feature-branch',
            target_branch='main',
            request_id=456,
        )

    # Verify API call was attempted
    mock_requests_post.assert_called_once()


@pytest.mark.parametrize(
    "status_code,error_message",
    [
        (400, "Bad Request"),
        (500, "Internal Server Error"),
    ],
)
@mock.patch('iib.workers.tasks.git_utils.requests_session.put')
@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
@mock.patch('iib.workers.tasks.git_utils.time.sleep')
def test_close_gitlab_mr_http_errors(
    mock_sleep, mock_get, mock_requests_put, status_code, error_message
):
    """Test GitLab API call for closing MR with various HTTP error responses."""
    # Mock error response
    mock_response = mock.Mock()
    mock_response.ok = False
    mock_response.status_code = status_code
    mock_response.text = error_message
    mock_requests_put.return_value = mock_response

    mock_get.return_value.json.return_value = {'state': 'opened'}
    with pytest.raises(IIBError, match=f"Failed to close merge request: {status_code}"):
        git_utils._close_gitlab_mr(
            repo_url=PUB_GIT_REPO,
            git_token=PUB_TOKEN_VALUE,
            mr_id='123',
        )

    assert mock_requests_put.call_count == (4 if status_code == 500 else 1)


@mock.patch('iib.workers.tasks.git_utils.requests_session.put')
def test_close_gitlab_mr_network_errors(mock_requests_put):
    """Test GitLab API call for closing MR with network/connection errors."""
    # Mock network error - RequestException is the base class that catches all requests exceptions
    mock_requests_put.side_effect = requests.RequestException("Network error occurred")

    with pytest.raises(IIBError, match="GitLab API request failed: Network error occurred"):
        git_utils._close_gitlab_mr(
            repo_url=PUB_GIT_REPO,
            git_token=PUB_TOKEN_VALUE,
            mr_id='123',
        )

    # Verify API call was attempted
    mock_requests_put.assert_called_once()


@mock.patch('iib.workers.tasks.git_utils.requests_session.delete')
def test_delete_gitlab_branch_success(mock_requests_delete):
    """Delete a source branch through the GitLab API."""
    mock_response = mock.Mock()
    mock_response.ok = True
    mock_response.status_code = 204
    mock_requests_delete.return_value = mock_response

    git_utils._delete_gitlab_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, 'feature/branch')

    call_args = mock_requests_delete.call_args
    assert '/repository/branches/feature%2Fbranch' in call_args[0][0]
    assert call_args[1]['headers']['Authorization'] == f'Bearer {PUB_TOKEN_VALUE}'


@mock.patch('iib.workers.tasks.git_utils.requests_session.delete')
def test_delete_gitlab_branch_missing_is_idempotent(mock_requests_delete):
    """An already deleted branch is successful cleanup."""
    mock_response = mock.Mock()
    mock_response.ok = False
    mock_response.status_code = 404
    mock_requests_delete.return_value = mock_response

    git_utils._delete_gitlab_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, 'feature-branch')

    mock_requests_delete.assert_called_once()


@mock.patch('iib.workers.tasks.git_utils.time.sleep')
@mock.patch('iib.workers.tasks.git_utils.requests_session.delete')
@mock.patch('iib.workers.tasks.git_utils.requests_session.get')
def test_delete_gitlab_branch_retries_transient_failure(mock_get, mock_requests_delete, mock_sleep):
    """Transient GitLab errors are retried before giving up on branch cleanup."""
    transient_response = mock.Mock()
    transient_response.ok = False
    transient_response.status_code = 503
    transient_response.text = 'Service Unavailable'
    success_response = mock.Mock()
    success_response.ok = True
    success_response.status_code = 204
    mock_requests_delete.side_effect = [transient_response, success_response]

    git_utils._delete_gitlab_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, 'feature-branch')

    assert mock_requests_delete.call_count == 2
    mock_sleep.assert_called_once_with(2)


@mock.patch('iib.workers.tasks.git_utils.requests_session.delete')
def test_delete_gitlab_branch_permission_error(mock_requests_delete):
    """Permission failures are surfaced so normal cleanup fallback can log them."""
    mock_response = mock.Mock()
    mock_response.ok = False
    mock_response.status_code = 403
    mock_response.text = 'Forbidden'
    mock_requests_delete.return_value = mock_response

    with pytest.raises(IIBError, match='Failed to delete source branch feature-branch: 403'):
        git_utils._delete_gitlab_branch(PUB_GIT_REPO, PUB_TOKEN_VALUE, 'feature-branch')


@mock.patch("iib.workers.tasks.git_utils.shutil")
@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.os.path.exists")
@mock.patch("iib.workers.tasks.git_utils.os.listdir")
def test_push_configs_to_git_removing_content(
    mock_listdir,
    mock_path_exists,
    mock_commit_and_push,
    mock_clone,
    mock_ggt,
    mock_cmd,
    mock_shutil,
    mock_gwc,
    gitlab_url_mapping,
):
    """Test push_configs_to_git when removing content (rm_operators provided).

    After removal, remaining operators from the rebuilt index image are copied into Git
    so the repo stays aligned with the index catalog.
    """
    mock_ggt.return_value = "foo", "bar"
    mock_cmd.return_value = "main"  # Mock git ls-remote output
    mock_clone.return_value = None
    mock_commit_and_push.return_value = None
    # we don't want "finally" to be executed as it removes the temp repo
    mock_path_exists.return_value = False

    # Rebuilt index image retains only operators not removed by the RM request
    mock_listdir.return_value = ["operator3"]

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as temp_repo:
        src_configs_dir = os.path.join(temp_repo, "src_configs")
        os.makedirs(src_configs_dir)
        os.makedirs(os.path.join(src_configs_dir, "operator3"))

        push_configs_to_git(
            request_id=1,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=src_configs_dir,
            index_repo_map=gitlab_url_mapping,
            rm_operators=["operator1", "operator2"],
        )

        mock_ggt.assert_called_once_with(PUB_GIT_REPO)
        mock_clone.assert_called_once_with(PUB_GIT_REPO, "latest", "foo", "bar", mock.ANY)

        mock_commit_and_push.assert_called_once()
        call_args = mock_commit_and_push.call_args
        assert call_args[0][0] == 1  # request_id
        assert call_args[0][2] == PUB_GIT_REPO  # repo_url
        assert call_args[0][3] == "latest"  # branch

        mock_shutil.rmtree.assert_has_calls(
            [
                mock.call(RegexMatcher(r".*/configs/operator1$")),
                mock.call(RegexMatcher(r".*/configs/operator2$")),
            ],
            any_order=True,
        )
        mock_shutil.copytree.assert_called_once_with(
            os.path.join(src_configs_dir, "operator3"),
            RegexMatcher(r".*/configs/operator3$"),
            dirs_exist_ok=True,
        )


@mock.patch("iib.workers.tasks.git_utils.shutil")
@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.os.path.exists")
@mock.patch("iib.workers.tasks.git_utils.os.listdir")
def test_push_configs_to_git_add_and_remove(
    mock_listdir,
    mock_path_exists,
    mock_commit_and_push,
    mock_clone,
    mock_ggt,
    mock_cmd,
    mock_shutil,
    mock_gwc,
    gitlab_url_mapping,
):
    """Ensure add+deprecation removes stale operators and copies new catalog content."""
    mock_ggt.return_value = "foo", "bar"
    mock_cmd.return_value = "main"
    mock_clone.return_value = None
    mock_commit_and_push.return_value = None
    mock_path_exists.return_value = False
    mock_listdir.return_value = ["operator1", "operator2", "operator3"]

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as temp_repo:
        src_configs_dir = os.path.join(temp_repo, "src_configs")
        os.makedirs(src_configs_dir)
        for op in ["operator1", "operator2", "operator3"]:
            os.makedirs(os.path.join(src_configs_dir, op))

        push_configs_to_git(
            request_id=1,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=src_configs_dir,
            index_repo_map=gitlab_url_mapping,
            rm_operators=["operator4"],
        )

        mock_shutil.rmtree.assert_called_once_with(RegexMatcher(r".*/configs/operator4$"))
        mock_shutil.copytree.assert_has_calls(
            [
                mock.call(
                    os.path.join(src_configs_dir, "operator1"),
                    RegexMatcher(r".*/configs/operator1$"),
                    dirs_exist_ok=True,
                ),
                mock.call(
                    os.path.join(src_configs_dir, "operator2"),
                    RegexMatcher(r".*/configs/operator2$"),
                    dirs_exist_ok=True,
                ),
                mock.call(
                    os.path.join(src_configs_dir, "operator3"),
                    RegexMatcher(r".*/configs/operator3$"),
                    dirs_exist_ok=True,
                ),
            ],
            any_order=True,
        )


@mock.patch("iib.workers.tasks.git_utils.shutil")
@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.os.path.exists")
@mock.patch("iib.workers.tasks.git_utils.os.listdir")
def test_push_configs_to_git_removing_all_operators(
    mock_listdir,
    mock_path_exists,
    mock_commit_and_push,
    mock_clone,
    mock_ggt,
    mock_cmd,
    mock_shutil,
    mock_gwc,
    gitlab_url_mapping,
):
    """Test push_configs_to_git when removing all operators (empty source)."""
    mock_ggt.return_value = "foo", "bar"
    mock_cmd.return_value = "main"
    mock_clone.return_value = None
    mock_commit_and_push.return_value = None
    # we don't want "finally" to be executed as it removes the temp repo
    mock_path_exists.return_value = False

    # Mock the listdir calls - source has no operators, repo has some
    mock_listdir.side_effect = [
        [],  # Source configs (empty - no operators in image)
        ["operator1", "operator2", "operator3"],  # Repo configs (operators in git)
    ]

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as temp_repo:
        src_configs_dir = os.path.join(temp_repo, "src_configs")
        os.makedirs(src_configs_dir)

        # Test removing all content - this should remove all operators from git
        result = push_configs_to_git(
            request_id=3,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=src_configs_dir,
            index_repo_map=gitlab_url_mapping,
            rm_operators=["operator1", "operator2", "operator3"],  # Remove all operators
        )

        # Verify the function completed successfully
        assert result is None
        mock_commit_and_push.assert_called_once()

        # Verify the commit message indicates removal of all content
        call_args = mock_commit_and_push.call_args
        # commit_and_push is called with positional arguments, not keyword arguments
        assert call_args[0][0] == 3  # request_id
        assert call_args[0][2] == PUB_GIT_REPO  # repo_url
        assert call_args[0][3] == "latest"  # branch
        mock_shutil.rmtree.assert_has_calls(
            [
                mock.call(RegexMatcher(r".*/configs/operator1$")),
                mock.call(RegexMatcher(r".*/configs/operator2$")),
                mock.call(RegexMatcher(r".*/configs/operator3$")),
            ],
            any_order=True,
        )


@mock.patch("iib.workers.tasks.git_utils.shutil")
@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.os.path.exists")
@mock.patch("iib.workers.tasks.git_utils.os.listdir")
def test_push_configs_to_git_removing_no_operators(
    mock_listdir,
    mock_path_exists,
    mock_commit_and_push,
    mock_clone,
    mock_ggt,
    mock_cmd,
    mock_shutil,
    mock_gwc,
    gitlab_url_mapping,
):
    """Test push_configs_to_git when no operators need to be removed."""
    mock_ggt.return_value = "foo", "bar"
    mock_cmd.return_value = "main"
    mock_clone.return_value = None
    mock_commit_and_push.return_value = None
    # we don't want "finally" to be executed as it removes the temp repo
    mock_path_exists.return_value = False

    # Mock the listdir calls - source and repo have the same operators
    mock_listdir.side_effect = [
        ["operator1", "operator2", "operator3"],  # Source configs
        ["operator1", "operator2", "operator3"],  # Repo configs (same as source)
    ]

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as temp_repo:
        src_configs_dir = os.path.join(temp_repo, "src_configs")
        os.makedirs(src_configs_dir)

        # Create operator directories in source
        for op in ["operator1", "operator2", "operator3"]:
            os.makedirs(os.path.join(src_configs_dir, op))

        # Test removing content when no changes are needed (empty rm_operators)
        result = push_configs_to_git(
            request_id=4,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=src_configs_dir,
            index_repo_map=gitlab_url_mapping,
            rm_operators=[],  # Empty list means no removal
        )

        # Verify the function completed successfully
        assert result is None
        mock_commit_and_push.assert_called_once()

        # Verify the commit message indicates no changes were needed
        call_args = mock_commit_and_push.call_args
        # commit_and_push is called with positional arguments, not keyword arguments
        assert call_args[0][0] == 4  # request_id
        assert call_args[0][2] == PUB_GIT_REPO  # repo_url
        assert call_args[0][3] == "latest"  # branch
        mock_shutil.rmtree.assert_not_called()


@mock.patch("iib.workers.tasks.git_utils.shutil")
@mock.patch("iib.workers.tasks.git_utils.run_cmd")
@mock.patch("iib.workers.tasks.git_utils.get_git_token")
@mock.patch("iib.workers.tasks.git_utils.clone_git_repo")
@mock.patch("iib.workers.tasks.git_utils.commit_and_push")
@mock.patch("iib.workers.tasks.git_utils.os.path.exists")
@mock.patch("iib.workers.tasks.git_utils.os.listdir")
def test_push_configs_to_git_removing_with_empty_repo(
    mock_listdir,
    mock_path_exists,
    mock_commit_and_push,
    mock_clone,
    mock_ggt,
    mock_cmd,
    mock_shutil,
    mock_gwc,
    gitlab_url_mapping,
):
    """Test push_configs_to_git when removing content from an empty repository."""
    mock_ggt.return_value = "foo", "bar"
    mock_cmd.return_value = "main"
    mock_clone.return_value = None
    mock_commit_and_push.return_value = None
    # we don't want "finally" to be executed as it removes the temp repo
    mock_path_exists.return_value = False
    # Mock the listdir calls - both source and repo are empty
    mock_listdir.side_effect = [[], []]  # Source configs (empty)  # Repo configs (empty)

    with tempfile.TemporaryDirectory(prefix="test-push-configs-to-git") as temp_repo:
        src_configs_dir = os.path.join(temp_repo, "src_configs")
        os.makedirs(src_configs_dir)

        # Test removing content from empty repository
        result = push_configs_to_git(
            request_id=8,
            from_index=PUB_INDEX_IMAGE,
            src_configs_path=src_configs_dir,
            index_repo_map=gitlab_url_mapping,
            rm_operators=[],  # No operators to remove
        )

        # Verify the function completed successfully
        assert result is None
        mock_commit_and_push.assert_called_once()

        # Verify the commit message indicates no changes were needed
        call_args = mock_commit_and_push.call_args
        # commit_and_push is called with positional arguments, not keyword arguments
        assert call_args[0][0] == 8  # request_id
        assert call_args[0][2] == PUB_GIT_REPO  # repo_url
        assert call_args[0][3] == "latest"  # branch
        mock_shutil.rmtree.assert_not_called()


@pytest.mark.parametrize(
    'mock_output, expected_sha',
    [
        ('abc123def456789\n', 'abc123def456789'),
        ('  1a2b3c4d5e6f7890  \n\n', '1a2b3c4d5e6f7890'),
        ('a1b2c3d4e5f6789012345678901234567890abcd', 'a1b2c3d4e5f6789012345678901234567890abcd'),
        ('   \n  ', ''),
    ],
)
@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_get_last_commit_sha_success(mock_run_cmd, mock_output, expected_sha):
    """Test successfully retrieving the last commit SHA with various outputs."""
    local_repo_path = '/tmp/test-repo'
    mock_run_cmd.return_value = mock_output

    result = git_utils.get_last_commit_sha(local_repo_path)

    assert result == expected_sha
    mock_run_cmd.assert_called_once_with(
        ['git', '-C', local_repo_path, 'rev-parse', 'HEAD'],
        exc_msg=f'Error getting last commit for {local_repo_path}',
    )


@pytest.mark.parametrize(
    'local_repo_path',
    [
        '/tmp/test-repo',
        '/invalid/repo',
        '/some/repo',
        '/tmp/repo-with-dashes_and_underscores/sub-dir',
    ],
)
@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_get_last_commit_sha_git_error(mock_run_cmd, local_repo_path):
    """Test when git command fails with various repository paths."""
    mock_run_cmd.side_effect = IIBError(f'Error getting last commit for {local_repo_path}')

    with pytest.raises(IIBError, match=f'Error getting last commit for {local_repo_path}'):
        git_utils.get_last_commit_sha(local_repo_path)

    mock_run_cmd.assert_called_once_with(
        ['git', '-C', local_repo_path, 'rev-parse', 'HEAD'],
        exc_msg=f'Error getting last commit for {local_repo_path}',
    )


@mock.patch('iib.workers.tasks.git_utils._create_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
@mock.patch('iib.workers.tasks.git_utils.commit_and_push')
@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_create_mr_with_environment_name(
    mock_run_cmd, mock_commit_and_push, mock_get_git_token, mock_create_gitlab_mr
):
    """Test that create_mr uses environment-prefixed branch names."""
    mock_get_git_token.return_value = (PUB_TOKEN_NAME, PUB_TOKEN_VALUE)
    mock_run_cmd.return_value = "Success"
    mock_commit_and_push.return_value = None
    mock_create_gitlab_mr.return_value = {
        'mr_id': '123',
        'mr_url': 'https://my-gitlab-instance.com/project/merge_requests/123',
        'source_branch': 'iib-qe-request-456-v4.19',
    }

    with tempfile.TemporaryDirectory(prefix="test-git-repo") as test_repo:
        run_cmd(f"git -C {test_repo} init".split(), strict=False)
        run_cmd(f"git -C {test_repo} config user.name 'Test'".split(), strict=False)
        run_cmd(f"git -C {test_repo} config user.email 'test@example.com'".split(), strict=False)

        with open(f"{test_repo}/test.txt", "w") as f:
            f.write("test content")

        run_cmd(f"git -C {test_repo} add test.txt".split(), strict=False)

        git_utils.create_mr(
            request_id=456,
            local_repo_path=test_repo,
            repo_url=PUB_GIT_REPO,
            branch="v4.19",
            commit_message="Test commit",
            environment_name="qe",
        )

        mock_run_cmd.assert_any_call(
            ["git", "-C", test_repo, "checkout", "-b", "iib-qe-request-456-v4.19"],
            exc_msg="Error creating feature branch",
        )

        mock_commit_and_push.assert_called_once_with(
            request_id=456,
            local_repo_path=test_repo,
            repo_url=PUB_GIT_REPO,
            branch="iib-qe-request-456-v4.19",
            commit_message="Test commit",
        )

        mock_create_gitlab_mr.assert_called_once_with(
            PUB_GIT_REPO, PUB_TOKEN_VALUE, "iib-qe-request-456-v4.19", "v4.19", 456
        )


@mock.patch('iib.workers.tasks.git_utils._merge_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils._delete_gitlab_branch')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
def test_merge_mr_success(mock_get_git_token, mock_delete_gitlab_branch, mock_merge_gitlab_mr):
    """Test successful merging of merge request."""
    mock_get_git_token.return_value = (PUB_TOKEN_NAME, PUB_TOKEN_VALUE)
    mock_merge_gitlab_mr.return_value = 'abc123def456'

    mr_details = {
        'mr_id': '123',
        'mr_url': 'https://my-gitlab-instance.com/project/merge_requests/123',
        'source_branch': 'iib-qe-request-456-v4.19',
    }

    result = git_utils.merge_mr(mr_details, PUB_GIT_REPO)

    assert result == 'abc123def456'
    mock_merge_gitlab_mr.assert_called_once_with(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')
    mock_delete_gitlab_branch.assert_called_once_with(
        PUB_GIT_REPO, PUB_TOKEN_VALUE, 'iib-qe-request-456-v4.19'
    )


@mock.patch('iib.workers.tasks.git_utils._merge_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils._delete_gitlab_branch')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
def test_merge_mr_branch_delete_failure_is_logged_and_merge_succeeds(
    mock_get_git_token, mock_delete_gitlab_branch, mock_merge_gitlab_mr, caplog
):
    """A branch cleanup failure does not change a successful merge result."""
    mock_get_git_token.return_value = (PUB_TOKEN_NAME, PUB_TOKEN_VALUE)
    mock_merge_gitlab_mr.return_value = 'abc123def456'
    mock_delete_gitlab_branch.side_effect = IIBError('Forbidden')
    mr_details = {'mr_id': '123', 'source_branch': 'iib-qe-request-456-v4.19'}

    result = git_utils.merge_mr(mr_details, PUB_GIT_REPO)

    assert result == 'abc123def456'
    assert 'Failed to delete source branch for MR 123: Forbidden' in caplog.text


@mock.patch('iib.workers.tasks.git_utils._merge_gitlab_mr')
@mock.patch('iib.workers.tasks.git_utils.get_git_token')
def test_merge_mr_missing_mr_id(mock_get_git_token, mock_merge_gitlab_mr):
    """Test merge_mr raises when mr_id is missing."""
    mr_details = {'mr_url': 'https://example.com/merge_requests/123'}

    with pytest.raises(IIBError, match="Missing mr_id"):
        git_utils.merge_mr(mr_details, PUB_GIT_REPO)

    mock_merge_gitlab_mr.assert_not_called()


@pytest.mark.parametrize('status', [201, 409])
@mock.patch('iib.workers.tasks.git_utils.get_git_token', return_value=('name', 'token'))
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_revert_merged_commit(mock_session, mock_token, status):
    mock_session.get.return_value.json.return_value = {'id': 'original-tip'}
    response = mock_session.post.return_value
    response.ok = status == 201
    response.status_code = status
    args = ('https://gitlab.example.com/group/project.git', 'v4.18', 'abc123')
    with mock.patch(
        'iib.workers.tasks.git_utils.get_worker_config',
        return_value={'iib_gitlab_api_timeout': 17},
    ):
        if status == 201:
            git_utils.revert_merged_commit(*args)
        else:
            with pytest.raises(IIBError, match='Failed to revert abc123 on v4.18'):
                git_utils.revert_merged_commit(*args)

    mock_session.post.assert_called_once_with(
        'https://gitlab.example.com/api/v4/projects/group%2Fproject'
        '/repository/commits/abc123/revert',
        headers={'Authorization': 'Bearer token'},
        json={'branch': 'v4.18'},
        timeout=17,
    )


@mock.patch('iib.workers.tasks.git_utils.requests_session')
@pytest.mark.parametrize(
    'details', [{'state': 'opened', 'merge_commit_sha': 'abc'}, {'state': 'merged'}]
)
def test_merge_requires_confirmation(mock_session, details):
    mock_session.put.return_value.json.return_value = details
    with pytest.raises(IIBError, match='did not confirm a merged commit'):
        git_utils._merge_gitlab_mr(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')


@mock.patch('iib.workers.tasks.git_utils.requests_session')
@mock.patch('iib.workers.tasks.git_utils._extract_gitlab_info')
def test_merge_gitlab_mr_success(mock_extract, mock_session):
    """Test successful GitLab merge API call."""
    mock_extract.return_value = ('https://gitlab.example.com/api/v4', 'group/project')
    mock_response = mock.Mock()
    mock_response.ok = True
    mock_response.json.return_value = {
        'merge_commit_sha': 'abc123def456',
        'state': 'merged',
    }
    mock_session.put.return_value = mock_response

    result = git_utils._merge_gitlab_mr(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')

    assert result == 'abc123def456'
    mock_session.put.assert_called_once()
    call_args = mock_session.put.call_args
    assert 'merge_requests/123/merge' in call_args[0][0]
    assert call_args[1]['json']['squash'] is True
    assert call_args[1]['json']['should_remove_source_branch'] is True


@mock.patch('iib.workers.tasks.git_utils.requests_session')
@mock.patch('iib.workers.tasks.git_utils._extract_gitlab_info')
def test_merge_gitlab_mr_conflict(mock_extract, mock_session):
    """Test GitLab merge API returns 405 (cannot be merged)."""
    mock_extract.return_value = ('https://gitlab.example.com/api/v4', 'group/project')
    mock_response = mock.Mock()
    mock_response.ok = False
    mock_response.status_code = 405
    mock_response.text = 'Method Not Allowed'
    mock_session.put.return_value = mock_response

    with pytest.raises(IIBError, match="Failed to merge"):
        git_utils._merge_gitlab_mr(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')


@mock.patch('iib.workers.tasks.git_utils.time.sleep')
@mock.patch('iib.workers.tasks.git_utils.requests_session')
@mock.patch('iib.workers.tasks.git_utils._extract_gitlab_info')
def test_merge_gitlab_mr_retries_on_transient_failure(mock_extract, mock_session, mock_sleep):
    """Test GitLab merge API retries on 5xx and 409 errors."""
    mock_extract.return_value = ('https://gitlab.example.com/api/v4', 'group/project')

    transient_response = mock.Mock()
    transient_response.ok = False
    transient_response.status_code = 500
    transient_response.text = 'Internal Server Error'

    success_response = mock.Mock()
    success_response.ok = True
    success_response.json.return_value = {'merge_commit_sha': 'abc123', 'state': 'merged'}

    mock_session.get.return_value.json.return_value = {'state': 'opened'}
    mock_session.put.side_effect = [transient_response, success_response]

    result = git_utils._merge_gitlab_mr(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')

    assert result == 'abc123'
    assert mock_session.put.call_count == 2
    mock_sleep.assert_called_once()


@pytest.mark.parametrize('operation, fallback', [('merge', 5), ('close', 3)])
@pytest.mark.parametrize('headers', [{'Retry-After': '12'}, {'Retry-After': 'invalid'}, {}])
@mock.patch('iib.workers.tasks.git_utils.time.sleep')
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_gitlab_put_rate_limited(session, sleep, operation, fallback, headers):
    limited = mock.Mock(ok=False, status_code=429, headers=headers)
    success = mock.Mock(ok=True)
    success.json.return_value = {'state': 'merged', 'merge_commit_sha': 'abc'}
    session.put.side_effect = [limited, success]
    session.get.return_value.json.return_value = {'state': 'opened'}
    sleep.side_effect = lambda seconds: session.get.assert_not_called()

    args = (PUB_GIT_REPO, 'token', '123')
    if operation == 'merge':
        assert git_utils._merge_gitlab_mr(*args) == 'abc'
    else:
        git_utils._close_gitlab_mr(*args)

    sleep.assert_called_once_with(12 if headers.get('Retry-After') == '12' else fallback)
    assert [call[0] for call in session.method_calls] == ['put', 'get', 'put']


@mock.patch('iib.workers.tasks.git_utils.time.sleep')
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_merge_rate_limit_exhausted(session, sleep):
    session.put.return_value = mock.Mock(ok=False, status_code=429, headers={'Retry-After': '8'})
    session.get.return_value.json.return_value = {'state': 'opened'}
    with pytest.raises(IIBError, match='HTTP 429'):
        git_utils._merge_gitlab_mr(PUB_GIT_REPO, 'token', '123', max_retries=1)
    sleep.assert_called_once_with(8)
    assert session.put.call_count == 2


@pytest.mark.parametrize('completion', ['during_backoff', 'during_replay', 'never'])
@mock.patch('iib.workers.tasks.git_utils.time.sleep')
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_merge_outcome_after_lost_response(session, sleep, completion):
    state = {'state': 'opened'}

    def complete_merge(*args):
        state.update(state='merged', squash_commit_sha='abc123')

    def send(*args, **kwargs):
        if session.put.call_count == 1:
            # IIB loses the response while GitLab can still finish the first PUT.
            raise requests.ReadTimeout()
        if completion == 'during_replay':
            # The pre-retry GET saw an open MR. The first PUT finishes just
            # before GitLab handles this second PUT and returns 405.
            complete_merge()
        return mock.Mock(ok=False, status_code=405)

    if completion == 'during_backoff':
        sleep.side_effect = complete_merge
    session.put.side_effect = send
    session.get.return_value.json.side_effect = state.copy

    if completion == 'never':
        with pytest.raises(IIBError, match='HTTP 405'):
            git_utils._merge_gitlab_mr(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123')
    else:
        assert git_utils._merge_gitlab_mr(PUB_GIT_REPO, PUB_TOKEN_VALUE, '123') == 'abc123'
    assert session.put.call_count == (1 if completion == 'during_backoff' else 2)
    sleep.assert_called_once_with(5)


@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_remote_branch_exists_true(mock_run):
    mock_run.return_value = 'abc123\trefs/heads/v4.14\n'
    assert git_utils.remote_branch_exists('https://gitlab/x.git', 'v4.14') is True


@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_remote_branch_exists_false(mock_run):
    mock_run.return_value = ''
    assert git_utils.remote_branch_exists('https://gitlab/x.git', 'test') is False


@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_remote_branch_exists_injects_token(mock_run):
    mock_run.return_value = 'abc123\trefs/heads/v4.14\n'

    assert (
        git_utils.remote_branch_exists(
            'https://gitlab/x.git', 'v4.14', token_name='user@name', token='secret@part'
        )
        is True
    )

    args, kwargs = mock_run.call_args
    ls_remote_cmd = args[0]
    # Token is injected into the URL passed to git, but the user-facing exc_msg
    # references the token-free repo_url so the secret is not leaked in errors.
    assert ls_remote_cmd[-2] == 'https://user%40name:secret%40part@gitlab/x.git'
    assert 'secret' not in kwargs['exc_msg']


@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_remote_branch_exists_matches_fully_qualified_ref(mock_run):
    # 'git ls-remote' matches a pattern against the tail of a ref at slash
    # boundaries, so a bare 'v4.17' also matches 'refs/heads/team/v4.17'. Passing
    # the fully-qualified ref keeps a nested branch from being reported as the
    # tag branch, which would misroute a divergent-tag request onto the normal
    # path where the subsequent clone fails.
    mock_run.return_value = 'abc123\trefs/heads/v4.17\n'

    assert git_utils.remote_branch_exists('https://gitlab/x.git', 'v4.17') is True

    ls_remote_cmd = mock_run.call_args[0][0]
    assert ls_remote_cmd[-1] == 'refs/heads/v4.17'


@mock.patch('iib.workers.tasks.git_utils.run_cmd')
def test_remote_branch_exists_propagates_command_failure(mock_run):
    # A command failure (network/auth error) must raise, not be silently read as
    # "branch absent", which would misroute the request onto the divergent path.
    mock_run.side_effect = IIBError('git ls-remote failed')

    with pytest.raises(IIBError, match='git ls-remote failed'):
        git_utils.remote_branch_exists('https://gitlab/x.git', 'v4.14')


def git_result(error='', stdout=''):
    return subprocess.CompletedProcess([], int(bool(error)), stdout, error)


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_clone_retries_dns_into_clean_directory(run, tmp_path, mock_gwc):
    destination = tmp_path / 'repo'
    destination.mkdir(mode=0o700)
    sibling = tmp_path / 'sibling'
    sibling.touch()
    attempts = []

    def clone(cmd, **kwargs):
        if cmd[1] != 'clone':
            return git_result()
        checkout = Path(cmd[-1])
        assert stat.S_IMODE(checkout.stat().st_mode) == 0o700
        assert not list(checkout.iterdir())
        assert all(not path.exists() for path in attempts)
        attempts.append(checkout)
        (checkout / 'content').write_text(str(len(attempts)))
        return git_result('Could not resolve host: gitlab.example' if len(attempts) == 1 else '')

    run.side_effect = clone
    original_umask = os.umask(0o022)
    try:
        clone_git_repo(PUB_GIT_REPO, 'main', 'user', 'secret', str(destination))
    finally:
        os.umask(original_umask)
    assert stat.S_IMODE(destination.stat().st_mode) == 0o700
    assert (destination / 'content').read_text() == '2'
    assert len(set(attempts)) == 2
    assert set(tmp_path.iterdir()) == {destination, sibling}


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_failed_clone_preserves_existing_directory(run, tmp_path, mock_gwc):
    (tmp_path / 'unrelated').touch()
    run.return_value = git_result('authentication failed')
    with pytest.raises(IIBError, match='Error cloning'):
        clone_git_repo(PUB_GIT_REPO, 'main', 'user', 'secret', str(tmp_path))
    run.assert_called_once()
    assert (tmp_path / 'unrelated').exists()


@pytest.mark.parametrize('op', ['ls-remote', 'fetch'])
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_remote_read_replays_same_arguments(run, op, mock_gwc):
    run.side_effect = [git_result('Connection reset by peer'), git_result(stdout='result')]
    cmd = ['git', '-C', '/repo', op, 'origin', 'refs/heads/main']
    assert git_utils.run_git_read(cmd) == 'result'
    assert [call.args[0] for call in run.call_args_list] == [cmd, cmd]


@pytest.mark.parametrize('retries', [0, 2])
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_ls_remote_exhaustion_never_reports_missing_branch(run, retries, mock_gwc):
    mock_gwc.return_value['iib_git_retry_times'] = retries
    run.return_value = git_result('Could not resolve host: gitlab.example')
    with pytest.raises(IIBError, match='Error checking for remote branch'):
        git_utils.validate_git_remote_branch(PUB_GIT_REPO, 'main')
    assert run.call_count == retries + 1


@pytest.mark.parametrize(
    'op, error',
    [
        ('ls-remote', 'Authentication failed'),
        ('fetch', 'cannot lock ref refs/heads/main'),
        ('fetch', 'Internal API unreachable\npre-receive hook declined'),
        ('push', '[rejected] main -> main (non-fast-forward)'),
        ('push', 'error: RPC failed; HTTP 503\n! [rejected] main -> main (fetch first)'),
        ('push', 'error: RPC failed; HTTP 403\nfatal: the remote end hung up unexpectedly'),
        ('push', 'error: RPC failed; HTTP 501'),
        ('push', 'error: RPC failed; HTTP 413\nfatal: the remote end hung up unexpectedly'),
        ('push', 'fatal: The requested URL returned error: 404\nConnection reset by peer'),
        ('push', 'pre-receive hook declined'),
        ('push', 'HTTP Basic: Access denied'),
        ('add', 'connection timed out'),
    ],
)
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_permanent_and_local_failures_do_not_retry(run, op, error, mock_gwc):
    run.return_value = git_result(error)
    with pytest.raises(IIBError):
        if op == 'push':
            git_utils.push_git_commit('/repo', 'a' * 40, 'refs/heads/main')
        elif op == 'add':
            git_utils.commit_and_push(1, '/repo', PUB_GIT_REPO, 'main')
        else:
            git_utils.run_git_read(['git', op, 'origin', 'main'])
    run.assert_called_once()


@pytest.mark.parametrize('accepted', [True, False])
@pytest.mark.parametrize(
    'error',
    [
        'remote: Internal API unreachable\n[remote rejected] (pre-receive hook declined)',
        'error: RPC failed; HTTP 500',
        'error: RPC failed; HTTP 502',
        'error: RPC failed; HTTP 503',
        'error: RPC failed; HTTP 504',
    ],
)
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_push_checks_exact_ref_before_replaying_sha(run, accepted, error, mock_gwc):
    sha, ref = 'a' * 40, 'refs/heads/main'
    run.side_effect = [
        git_result(error),
        git_result(stdout=f'{sha}\t{ref}\n' if accepted else ''),
        git_result(),
    ]
    git_utils.push_git_commit('/repo', sha, ref)
    push = ['git', '-C', '/repo', 'push', 'origin', f'{sha}:{ref}']
    probe = ['git', '-C', '/repo', 'ls-remote', 'origin', ref]
    assert [call.args[0] for call in run.call_args_list] == [push, probe] + (
        [] if accepted else [push]
    )


@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_create_mr_recovers_lost_post_response(session):
    session.post.side_effect = requests.ReadTimeout()
    mr = dict(
        iid=7,
        web_url='mr/7',
        source_branch='feature',
        target_branch='main',
        source_project_id=1,
        target_project_id=1,
    )
    session.get.return_value.json.return_value = [
        {'source_branch': 'feature', 'target_branch': 'main', 'target_project_id': 1},
        dict(mr, target_branch='other'),
        dict(mr, source_project_id=2),
        mr,
    ]
    result = git_utils._create_gitlab_mr(PUB_GIT_REPO, 'token', 'feature', 'main', 7)
    assert result == {'mr_id': '7', 'mr_url': 'mr/7', 'source_branch': 'feature'}
    assert session.get.call_args.kwargs['params'] == {
        'state': 'opened',
        'source_branch': 'feature',
        'target_branch': 'main',
    }
    session.post.assert_called_once()


@pytest.mark.parametrize('operation', ['merge', 'close', 'delete'])
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_gitlab_write_recovers_without_replay(session, operation):
    args = (PUB_GIT_REPO, 'token', '123')
    if operation == 'merge':
        session.put.side_effect = requests.ReadTimeout()
        session.get.return_value.json.return_value = {'state': 'merged', 'merge_commit_sha': 'abc'}
        assert git_utils._merge_gitlab_mr(*args) == 'abc'
    elif operation == 'close':
        session.put.side_effect = requests.ReadTimeout()
        session.get.return_value.json.return_value = {'state': 'closed'}
        git_utils._close_gitlab_mr(*args)
    else:
        session.delete.side_effect = requests.ReadTimeout()
        session.get.return_value.status_code = 404
        git_utils._delete_gitlab_branch(*args)
    assert session.put.call_count + session.delete.call_count + session.post.call_count == 1
    session.get.assert_called_once()


@pytest.mark.parametrize(
    'entry, expected_error',
    [
        (
            {'id': 'new', 'parent_ids': ['before'], 'message': 'Another commit'},
            'GitLab API request failed: connection reset',
        ),
        (
            {'id': 'before', 'parent_ids': ['old'], 'message': 'Revert\n\nThis reverts commit abc'},
            'GitLab API request failed: connection reset',
        ),
        (
            {
                'id': 'new',
                'parent_ids': ['other-history'],
                'message': 'Revert\n\nThis reverts commit abc',
            },
            'GitLab API request failed: connection reset',
        ),
        (
            {
                'id': 'new',
                'parent_ids': ['before'],
                'message': 'Revert\n\nThis reverts merge request !70',
            },
            'GitLab API request failed: connection reset',
        ),
        ({}, 'expected a commit with a string message'),
        ({'message': None}, 'expected a commit with a string message'),
        ([], 'expected a commit with a string message'),
    ],
)
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_unconfirmed_revert_is_not_replayed(session, entry, expected_error):
    session.post.side_effect = requests.ConnectionError('connection reset')
    session.get.return_value.json.side_effect = [{'id': 'before'}, [entry]]
    with mock.patch.object(git_utils, 'get_git_token', return_value=('user', 'token')):
        with pytest.raises(IIBError, match=expected_error):
            git_utils.revert_merged_commit(PUB_GIT_REPO, 'main', 'abc', mr_id='7')
    session.post.assert_called_once()
    assert session.get.call_count == 2


@pytest.mark.parametrize('marker', ['This reverts commit abc.', 'This reverts merge request !7'])
@pytest.mark.parametrize('later_commits', [0, 1, 100])
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_revert_confirmed_in_new_first_parent_history(session, marker, later_commits):
    history = [
        {'id': str(i), 'parent_ids': [str(i - 1)], 'message': 'Later change'}
        for i in range(later_commits, 0, -1)
    ]
    history.append({'id': '0', 'parent_ids': ['before'], 'message': f'Revert "x"\n\n{marker}'})
    session.get.return_value.json.side_effect = [{'id': 'before'}, history[:100], history[100:]]
    session.post.side_effect = requests.ReadTimeout()
    with mock.patch.object(git_utils, 'get_git_token', return_value=('user', 'token')):
        git_utils.revert_merged_commit(PUB_GIT_REPO, 'main', 'abc', mr_id='7')
    assert [call[0] for call in session.method_calls] == [
        'get',
        'post',
        'get',
        *(['get'] if later_commits == 100 else []),
    ]
    queries = [c.kwargs['params'] for c in session.get.call_args_list[1:]]
    assert [q['ref_name'] for q in queries] == ['before..main'] + (
        ['before..0'] if later_commits == 100 else []
    )
    assert all(q['first_parent'] == 'true' for q in queries)


@pytest.mark.parametrize('lost_response', [True, False])
@mock.patch('iib.workers.tasks.git_utils.get_git_token', return_value=('user', 'token'))
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_missing_checkpoint_still_allows_one_revert(session, token, lost_response):
    session.get.side_effect = requests.ConnectionError()
    if lost_response:
        session.post.side_effect = requests.ReadTimeout()
        with pytest.raises(IIBError, match='without the original branch tip'):
            git_utils.revert_merged_commit(PUB_GIT_REPO, 'main', 'abc', mr_id='7')
    else:
        session.post.return_value.ok = True
        git_utils.revert_merged_commit(PUB_GIT_REPO, 'main', 'abc', mr_id='7')
    session.post.assert_called_once()
    session.get.assert_called_once()


def test_gitlab_adapter_retries_dns_for_writes():
    from urllib3.exceptions import NameResolutionError

    policy = git_utils.requests_session.get_adapter(PUB_GIT_REPO).max_retries
    error = NameResolutionError('gitlab.example', mock.Mock(), socket.gaierror())
    assert policy.increment(method='POST', error=error).connect == 2
    assert not policy.is_retry('PUT', 503)
    assert policy.is_retry('GET', 503)


@pytest.mark.parametrize('force', [True, False])
@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_push_aborts_if_remote_outcome_is_unknown(run, force, mock_gwc):
    mock_gwc.return_value['iib_git_retry_times'] = 1
    run.return_value = git_result('Connection timed out')
    with pytest.raises(IIBError, match='Could not verify'):
        git_utils.push_git_commit('/repo', 'a' * 40, 'refs/heads/main', force=force)
    assert [c.args[0][3] for c in run.call_args_list] == ['push', 'ls-remote', 'ls-remote']


@mock.patch('iib.workers.tasks.utils.subprocess.run')
def test_force_push_is_never_replayed(run, mock_gwc):
    run.side_effect = [git_result('Connection timed out'), git_result(stdout='')]
    with pytest.raises(IIBError):
        git_utils.push_git_commit('/repo', 'a' * 40, 'refs/heads/main', force=True)
    assert [c.args[0][3] for c in run.call_args_list] == ['push', 'ls-remote']


@pytest.mark.parametrize(
    'matches',
    [
        {},
        [None],
        [
            dict(
                source_branch='feature',
                target_branch='main',
                source_project_id=None,
                target_project_id=None,
                iid=7,
                web_url='mr/7',
            )
        ],
    ],
)
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_create_mr_aborts_if_lookup_cannot_confirm_absence(session, matches):
    session.post.side_effect = requests.ReadTimeout()
    session.get.return_value.json.return_value = matches
    with pytest.raises(IIBError, match='looking up existing merge requests'):
        git_utils._create_gitlab_mr(PUB_GIT_REPO, 'token', 'feature', 'main', 7)
    session.post.assert_called_once()


@pytest.mark.parametrize(
    'missing',
    [
        ('source_branch',),
        ('target_branch',),
        ('source_project_id',),
        ('target_project_id',),
        ('source_project_id', 'target_project_id'),
        ('iid',),
        ('web_url',),
    ],
)
@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_create_mr_aborts_on_unresolved_candidate(session, missing):
    mr = dict(
        source_branch='feature',
        target_branch='main',
        source_project_id=1,
        target_project_id=1,
        iid=7,
        web_url='mr/7',
    )
    for key in missing:
        del mr[key]
    session.post.side_effect = requests.ReadTimeout()
    session.get.return_value.json.return_value = [mr]
    with pytest.raises(IIBError, match='Incomplete candidate'):
        git_utils._create_gitlab_mr(PUB_GIT_REPO, 'token', 'feature', 'main', 7)
    session.post.assert_called_once()
    session.get.assert_called_once()


@mock.patch('iib.workers.tasks.git_utils.requests_session')
def test_create_mr_retries_if_all_candidates_can_be_excluded(session):
    session.get.return_value.json.return_value = [
        {'target_branch': 'other'},
        {'source_project_id': 2, 'target_project_id': 1},
    ]
    created = mock.Mock(ok=True)
    created.json.return_value = {'iid': 7, 'web_url': 'mr/7'}
    session.post.side_effect = [requests.ReadTimeout(), created]
    result = git_utils._create_gitlab_mr(PUB_GIT_REPO, 'token', 'feature', 'main', 7)
    assert result == {'mr_id': '7', 'mr_url': 'mr/7', 'source_branch': 'feature'}
    assert session.post.call_count == 2
