# SPDX-License-Identifier: GPL-3.0-or-later
"""Git repository and GitLab merge request helpers for catalog builds."""

import logging
import os
import tempfile
import shutil
import time
from typing import Any, Dict, Optional, Tuple, List

from operator_manifest.operator import ImageName
import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_incrementing,
)
from urllib.parse import quote, quote_plus, urlparse

from iib.common.tracing import instrument_tracing
from iib.exceptions import GitLabSourceBranchNotReadyError, IIBError
from iib.workers.api_utils import requests_session
from iib.workers.config import get_worker_config
from iib.workers.tasks.utils import run_cmd, sanitize_log_text

log = logging.getLogger(__name__)


@instrument_tracing(span_name="workers.tasks.git_utils.push_configs_to_git")
def push_configs_to_git(
    request_id: int,
    from_index: str,
    src_configs_path: str,
    index_repo_map: Dict[str, str],
    commit_message: Optional[str] = None,
    rm_operators: Optional[List[str]] = None,
) -> None:
    """
    Pushes /configs subfolders to a Git repository.

    :param int request_id: The ID of the IIB request.
    :param str from_index: The from_index pullspec. Note: This should have a tag that
                           corresponds to the OCP version, like 'v4.19'. The code
                           assumes that the branch already exists in remote repo.
    :param str src_configs_path: Path to /configs folder where <pkg>/catalog.json
                           files reside.
    :param dict(str) index_repo_map: The repo mapping to resolve the git URL.
    :param str commit_message: Custom commit message. If None, a default message is used.
    :param list(str) rm_operators: List of operator package names to remove from the Git
        catalog. When set, matching operator directories are removed from the cloned repo,
        then any operators present in ``src_configs_path`` (the rebuilt index image) are
        copied into the repo. For RM-only requests, ``src_configs_path`` reflects the
        post-removal catalog, so copy keeps Git in sync with the index without restoring
        removed operators.
    :raises IIBError: If src_configs_path is not found, remote branch does not exist,
                      or a Git operation fails.
    """
    # Determine Git repo from pullspec
    index_image = ImageName.parse(from_index)
    branch = index_image.tag
    repo_url = resolve_git_url(from_index, index_repo_map)

    # Do not proceed to store with git if the image is not present in the mappings
    if not repo_url:
        log.info(f"Aborting git storage: no repository set for {from_index}.")
        return

    # Retrieve the repo auth token
    git_token_name, git_token = get_git_token(repo_url)

    # Validate branch
    validate_git_remote_branch(repo_url, branch)

    # Verify the path to existing /configs is correct
    if not os.path.isdir(src_configs_path):
        raise IIBError(f"Catalog configs directory does not exist: {src_configs_path}")

    # List operators content if any
    operator_packages = os.listdir(src_configs_path)

    # Clone/checkout remote repo in temp dir
    with tempfile.TemporaryDirectory(prefix=f"git-repo-{request_id}-") as local_repo_dir:
        log.info("Cloning repo to %s", local_repo_dir)
        try:
            clone_git_repo(repo_url, branch, git_token_name, git_token, local_repo_dir)

            # Overwrite local Git repo configs/
            repo_configs_dir = os.path.join(local_repo_dir, 'configs')
            log.info(
                "Copying content of %s to local Git repository %s",
                src_configs_path,
                repo_configs_dir,
            )

            # ADD requests with deprecations may set both rm_operators and operator_packages.
            # In that case both blocks run: remove deprecated operators first, then copy
            # per-package content from the rebuilt index. The elif not rm_operators branch
            # handles full-catalog copy for requests without removals.
            if rm_operators:
                for operator_package in set(rm_operators):
                    operator_dir = os.path.join(repo_configs_dir, operator_package)
                    try:
                        shutil.rmtree(operator_dir)
                    except FileNotFoundError:
                        log.warning(f"Operator directory not found for removal: {operator_dir}")

            if operator_packages:
                for operator_package in operator_packages:
                    src_pkg_dir = os.path.join(src_configs_path, operator_package)
                    dest_pkg_dir = os.path.join(repo_configs_dir, operator_package)
                    os.makedirs(dest_pkg_dir, exist_ok=True)
                    shutil.copytree(src_pkg_dir, dest_pkg_dir, dirs_exist_ok=True)
            elif not rm_operators:
                shutil.copytree(src_configs_path, repo_configs_dir)

            # Print git status to the logs
            git_status = run_cmd(
                ["git", "-C", local_repo_dir, "status"], exc_msg="Error getting git status"
            )
            log.info(sanitize_log_text(git_status))

            # Commit and push changes (this handles staging and checking for changes)
            commit_and_push(
                request_id,
                local_repo_dir,
                repo_url,
                branch,
                commit_message,
            )
        finally:
            _clean_up_local_repo(local_repo_dir)


def _clean_up_local_repo(local_repo_dir: str) -> None:
    # tempfile should have done this already, but just in case
    if os.path.exists(local_repo_dir):
        shutil.rmtree(local_repo_dir)
        log.debug("Cleaned up local Git repository %s", local_repo_dir)


def _stage_and_check_changes(local_repo_path: str) -> bool:
    """
    Stage changes and check if there's anything to commit.

    :param str local_repo_path: Path to local Git repository.
    :return: True if there are staged changes to commit, False otherwise.
    :rtype: bool
    """
    log.info("Committing changes to local Git repository.")
    run_cmd(["git", "-C", local_repo_path, "add", "."], exc_msg="Error staging changes to git")
    git_status = run_cmd(
        ["git", "-C", local_repo_path, "status"], exc_msg="Error getting git status"
    )
    log.info(sanitize_log_text(git_status))

    # Check if there's anything to commit
    changes = run_cmd(
        ["git", "-C", local_repo_path, "diff", "--staged"], exc_msg="Error getting git diff"
    )
    if not changes:
        log.warning("No changes to commit.")
        return False
    return True


def validate_git_remote_branch(repo_url: str, branch: str) -> None:
    """
    Ensure the provided repository and branch exists.

    :param str repo_url: The git repository URL to verify
    :param str branch: The git branch to verify
    :raises IIBError: If the remote repository or branch doesn't exist
    """
    remote_branch_status = run_cmd(["git", "ls-remote", "--heads", repo_url, branch], strict=False)
    if not remote_branch_status.strip():
        raise IIBError(f"Remote branch '{branch}' not found for repo {sanitize_log_text(repo_url)}")


def remote_branch_exists(
    repo_url: str,
    branch: str,
    token_name: Optional[str] = None,
    token: Optional[str] = None,
) -> bool:
    """
    Return True if the given branch exists on the remote.

    This distinguishes a reachable remote with no matching branch (returns
    False) from a failed command such as a network or auth error (raises), so a
    transient failure is never silently interpreted as a missing branch. A
    silent false negative would misroute a request onto the divergent build path.

    When ``token_name`` and ``token`` are provided, authentication is injected
    into the remote URL the same way :func:`clone_git_repo` does, so the check
    works against private repositories.

    :param str repo_url: The git repository URL.
    :param str branch: The branch name to check.
    :param str token_name: Optional name of the Git repository token.
    :param str token: Optional value of the Git repository token.
    :return: True if the branch exists on the remote, False otherwise.
    :rtype: bool
    :raises IIBError: If the ``git ls-remote`` command fails (e.g. network or auth error).
    """
    ls_remote_url = repo_url
    if token_name and token:
        base_url = repo_url.replace('https://', '')
        # Encode reserved characters so credentials such as tokens containing '@' remain
        # inside URL userinfo instead of being parsed as part of the host.
        ls_remote_url = f"https://{quote(token_name, safe='')}:{quote(token, safe='')}@{base_url}"

    # Match the fully-qualified ref, not the bare branch name: 'git ls-remote'
    # matches a pattern against the tail of a ref at slash boundaries, so the
    # bare name 'v4.17' also matches 'refs/heads/team/v4.17' and would report a
    # branch that does not exist -- misrouting a divergent-tag request onto the
    # normal path, where the subsequent clone then fails.
    #
    # strict=True (default) so a command failure raises IIBError instead of
    # returning empty output that would be misread as "branch absent". The
    # exc_msg deliberately references repo_url, not the token-injected URL.
    remote_branch_status = run_cmd(
        ["git", "ls-remote", "--heads", ls_remote_url, f"refs/heads/{branch}"],
        exc_msg=f"Error checking for remote branch '{branch}' in repo {repo_url}",
    )
    return bool(remote_branch_status.strip())


def commit_and_push(
    request_id: int,
    local_repo_path: str,
    repo_url: str,
    branch: str,
    commit_message: Optional[str] = None,
) -> None:
    """
    Commit and push locally staged changes to remote Git repo.

    :param int request_id: The ID of the IIB request.
    :param str local_repo_path: Path to local git repository where changes have been staged.
    :param str repo_url: Git repository URL.
    :param str branch: Branch name to push changes to.
    :param str commit_message: Custom commit message. If None, a default message is used.
    :raises IIBError: If a Git operation fails.
    """
    # Commit updates
    final_commit_message = commit_message or (
        f"IIB: Update for request id {request_id} (overwrite_from_index)"
    )

    # Stage and check for changes
    if not _stage_and_check_changes(local_repo_path):
        _clean_up_local_repo(local_repo_path)
        return

    commit_output = run_cmd(
        ["git", "-C", local_repo_path, "commit", "-m", final_commit_message],
        exc_msg="Error committing changes",
    )
    log.info(sanitize_log_text(commit_output))

    # Push updates
    log.info("Pushing changes to %s branch of %s", branch, sanitize_log_text(repo_url))
    push_output = run_cmd(
        ["git", "-C", local_repo_path, "push", "origin", branch],
        exc_msg=f"Error pushing changes to git repo {repo_url}",
    )
    log.info(sanitize_log_text(push_output))


def resolve_git_url(from_index, index_repo_map: Dict[str, str]) -> Optional[str]:
    """
    Get Git repository URL from iib_web_index_to_gitlab_push_map.

    :param str from_index: from_index image pull spec.
    :param dict(str) index_repo_map: The repo mapping to resolve the git URL.
    :return: Git URL.
    :rtype: str
    """
    index_image = ImageName.parse(from_index)
    index_no_tag = f"{index_image.registry}/{index_image.namespace}/{index_image.repo}"
    git_url = index_repo_map.get(index_no_tag, None)
    if not git_url:
        log.warning(f"Missing key '{index_no_tag}' in 'iib_web_index_to_gitlab_push_map'")
    return git_url


def get_git_token(git_repo) -> Tuple[str, str]:
    """
    Get Git repository token from iib_index_configs_gitlab_tokens_map.

    :param str git_repo: Git repository URL.
    :return: token name, token value.
    :rtype: Tuple[str, str]
    :raises IIBError: If no token found for Git repository.
    """
    git_token_map = get_worker_config()['iib_index_configs_gitlab_tokens_map']
    if git_repo not in git_token_map:
        raise IIBError(
            f"Missing key '{sanitize_log_text(git_repo)}' in "
            "'iib_index_configs_gitlab_tokens_map'"
        )
    str_token_name_value = git_token_map[git_repo]
    splitted_token = str_token_name_value.split(":")
    if ":" not in str_token_name_value or '' in splitted_token[:2]:
        raise IIBError(
            f"Invalid token format for '{sanitize_log_text(git_repo)}' "
            "in 'iib_index_configs_gitlab_tokens_map'. "
            "Expected 'token_name:token_value'."
        )
    token_name, token_value = splitted_token[:2]
    return token_name, token_value


def get_last_commit_sha(local_repo_path: str) -> str:
    """
    Get SHA for the latest commit in the local Git repository.

    :param str repo_url: Path to local Git repository
    :return: The SHA of the last commit in the repository
    :rtype: str
    """
    last_commit = run_cmd(
        ["git", "-C", local_repo_path, "rev-parse", "HEAD"],
        exc_msg=f"Error getting last commit for {local_repo_path}",
    )

    return last_commit.strip()


def clone_git_repo(
    repo_url: str, branch: str, token_name: str, token: str, local_repo_path: str
) -> None:
    """
    Clone Git repository and perform checkout.

    In order to make effective use of space:
    - The origin is set to track only a single branch corresponding to the OCP version.
    - Shallow clone with depth of 1 used to retrieve only the most recent commit.

    :param str repo_url: Git repo URL.
    :param str branch: Target branch, often an OCP version such as "v4.19".
    :param str token_name: Name of Git repository token.
    :param str token: Value of Git repository token.
    :param str local_repo_path: The local path where the Git repo will be cloned.
    """
    base_url = repo_url.replace('https://', '')
    # Keep reserved characters in the username and token from changing the URL authority.
    remote_url = f"https://{quote(token_name, safe='')}:{quote(token, safe='')}@{base_url}"

    clone_output = run_cmd(
        ["git", "clone", "--depth", "1", "--branch", branch, remote_url, local_repo_path],
        exc_msg=f"Error cloning remote repository for {repo_url}",
    )
    log.info(sanitize_log_text(clone_output))

    # Show most recent commit
    last_commit = run_cmd(
        ["git", "-C", local_repo_path, "log", "-n1"],
        exc_msg=f"Error displaying last commit for {repo_url}",
    )
    log.info("Most recent commit: %s", sanitize_log_text(last_commit))


def revert_last_commit(
    request_id: int,
    from_index: str,
    index_repo_map: Dict[str, str],
) -> None:
    """
    Revert the last commit and push to remote Git repo.

    :param int request_id: The ID of the IIB request.
    :param str from_index: The from_index pullspec.
    :param dict(str) index_repo_map: The repo mapping to resolve the git URL.
    """
    index_image = ImageName.parse(from_index)
    branch = index_image.tag
    repo_url = resolve_git_url(from_index, index_repo_map)

    # Do not proceed to store with git if the image is not present in the mappings
    if not repo_url:
        log.info(f"Aborting git revert: no repository set for {from_index}.")
        return

    # Get repo auth token
    git_token_name, git_token = get_git_token(repo_url)

    with tempfile.TemporaryDirectory(prefix=f"git-repo-{request_id}-") as local_repo_dir:
        log.info("Cloning repo to %s", local_repo_dir)
        try:
            clone_git_repo(repo_url, branch, git_token_name, git_token, local_repo_dir)

            log.info(
                "Reverting last commit to %s branch of %s", branch, sanitize_log_text(repo_url)
            )
            revert_output = run_cmd(
                ["git", "-C", local_repo_dir, "reset", "--hard", "HEAD~1"],
                exc_msg="Error resetting last commit",
            )
            log.info(sanitize_log_text(revert_output))

            log.info(
                "Pushing 1-commit reverted %s branch of %s",
                branch,
                sanitize_log_text(repo_url),
            )
            force_push_output = run_cmd(
                ["git", "-C", local_repo_dir, "push", "--force", "origin", branch],
                exc_msg=f"Error pushing changes to git repo {repo_url}",
            )
            log.info(sanitize_log_text(force_push_output))
        finally:
            # tempfile should have done this already, but just in case
            if os.path.exists(local_repo_dir):
                shutil.rmtree(local_repo_dir)
                log.debug("Cleaned up local Git repository %s", local_repo_dir)


@instrument_tracing(span_name="workers.tasks.git_utils.create_mr")
def create_mr(
    request_id: int,
    local_repo_path: str,
    repo_url: str,
    branch: str,
    commit_message: Optional[str] = None,
    environment_name: Optional[str] = None,
    source_branch_suffix: str = '',
) -> Dict[str, str]:
    """
    Create a merge request on GitLab repository.

    :param int request_id: The ID of the IIB request.
    :param str local_repo_path: Path to local git repository where changes have been staged.
    :param str repo_url: Git repository URL.
    :param str branch: Branch name corresponding to OCP version, like "v4.19".
    :param str commit_message: Custom commit message. If None, a default message is used.
    :param str environment_name: Environment name to prefix the branch (e.g., "qe", "stage").
    :param str source_branch_suffix: Optional suffix for a repair MR. A unique
        suffix lets a retry proceed when a crash left an earlier repair MR open.
    :return: Dictionary containing MR details (mr_id, mr_url, source_branch).
    :rtype: Dict[str, str]
    :raises IIBError: If a Git operation or GitLab API call fails.
    """
    # Get GitLab token for API access
    _, git_token = get_git_token(repo_url)

    # Create a feature branch for the MR
    if environment_name:
        feature_branch = f"iib-{environment_name}-request-{request_id}-{branch}"
    else:
        feature_branch = f"iib-request-{request_id}-{branch}"
    feature_branch += source_branch_suffix

    # Create and switch to feature branch
    log.info("Creating feature branch %s", feature_branch)
    run_cmd(
        ["git", "-C", local_repo_path, "checkout", "-b", feature_branch],
        exc_msg="Error creating feature branch",
    )

    # Use commit_and_push to handle commit and push operations
    commit_and_push(
        request_id=request_id,
        local_repo_path=local_repo_path,
        repo_url=repo_url,
        branch=feature_branch,
        commit_message=commit_message,
    )

    return _create_gitlab_mr(repo_url, git_token, feature_branch, branch, request_id)


def _extract_gitlab_info(repo_url: str) -> Tuple[str, str]:
    """
    Extract GitLab API URL and project path from repository URL.

    :param str repo_url: Git repository URL.
    :return: Tuple of (api_url, project_path).
    :rtype: Tuple[str, str]
    :raises IIBError: If the repository URL is not a valid GitLab URL.
    """
    # Parse the URL using urllib.parse for robust handling
    parsed_url = urlparse(repo_url)

    if parsed_url.scheme != 'https':
        raise IIBError(f"Unsupported repository URL format: {sanitize_log_text(repo_url)}")

    if not parsed_url.hostname:
        raise IIBError(f"Invalid GitLab repository URL format: {sanitize_log_text(repo_url)}")

    # Extract the path and remove .git suffix if present
    path = parsed_url.path
    if path.endswith('.git'):
        path = path[:-4]  # Remove '.git'

    if not path:
        raise IIBError(f"Invalid GitLab repository URL format: {sanitize_log_text(repo_url)}")

    # Remove leading slash
    if path.startswith('/'):
        path = path[1:]

    # Construct API URL from the base URL (scheme + netloc)
    # Do not carry URL userinfo into API requests or returned MR URLs. API
    # authentication is supplied separately via the Authorization header.
    hostname = parsed_url.hostname
    if ':' in hostname and not hostname.startswith('['):
        hostname = f'[{hostname}]'
    host = f'{hostname}:{parsed_url.port}' if parsed_url.port else hostname
    api_url = f"https://{host}/api/v4"

    # The project path is everything in the path
    project_path = path

    return api_url, project_path


# GitLab can validate a newly pushed branch against a briefly stale Redis branch cache.
# This tenacity retry is for that application-level readiness condition. The HTTP
# helpers below keep explicit retries because each endpoint has different retryable
# statuses and wait limits.
@retry(
    before_sleep=before_sleep_log(log, logging.WARNING),
    reraise=True,
    retry=retry_if_exception_type(GitLabSourceBranchNotReadyError),
    stop=stop_after_attempt(4),
    wait=wait_incrementing(start=5, increment=5),
)
def _create_gitlab_mr(
    repo_url: str, git_token: str, source_branch: str, target_branch: str, request_id: int
) -> Dict[str, str]:
    """
    Create a merge request using GitLab API.

    :param str repo_url: Git repository URL.
    :param str git_token: GitLab access token.
    :param str source_branch: Source branch for the MR.
    :param str target_branch: Target branch for the MR.
    :param int request_id: The ID of the IIB request.
    :return: Dictionary containing MR details (mr_id, mr_url, source_branch).
    :rtype: Dict[str, str]
    :raises IIBError: If GitLab API call fails.
    """
    # Extract GitLab information from repository URL
    api_url, project_path = _extract_gitlab_info(repo_url)

    # GitLab API endpoint for creating merge requests
    api_url = f"{api_url}/projects/{quote_plus(project_path)}/merge_requests"

    headers = {'Content-Type': 'application/json', 'Authorization': f'Bearer {git_token}'}

    payload = {
        'source_branch': source_branch,
        'target_branch': target_branch,
        'title': f'IIB: Update for request id {request_id}',
        'description': f'Automated merge request created by IIB for request {request_id}',
        'remove_source_branch': True,
        'squash': True,
    }

    try:
        log.info("Creating merge request via GitLab API for project %s", project_path)
        response = requests_session.post(
            api_url,
            headers=headers,
            json=payload,
            timeout=get_worker_config()['iib_gitlab_api_timeout'],
        )

        if not response.ok:
            try:
                response_data = response.json()
            except ValueError:
                response_data = {}

            response_message = (
                response_data.get('message') if isinstance(response_data, dict) else None
            )
            source_branch_errors = (
                response_message.get('source_branch')
                if isinstance(response_message, dict)
                else None
            )
            if (
                response.status_code == 400
                and isinstance(source_branch_errors, list)
                and 'does not exist' in source_branch_errors
            ):
                raise GitLabSourceBranchNotReadyError(
                    'Failed to create merge request: 400, Response: '
                    f'{sanitize_log_text(response.text)}'
                )

            log.error(
                'Failed to create merge request. Status: %d, Response: %s',
                response.status_code,
                sanitize_log_text(response.text),
            )
            raise IIBError(f'Failed to create merge request: {response.status_code}')

        mr_data = response.json()
        mr_id = str(mr_data['iid'])
        mr_url = mr_data['web_url']

        log.info("Successfully created merge request %s: %s", mr_id, mr_url)

        return {'mr_id': mr_id, 'mr_url': mr_url, 'source_branch': source_branch}

    except requests.RequestException as e:
        log.exception("Error creating merge request via GitLab API")
        raise IIBError(f'GitLab API request failed: {sanitize_log_text(str(e))}')


@instrument_tracing(span_name="workers.tasks.git_utils.close_mr")
def close_mr(mr_details: Dict[str, str], repo_url: str) -> None:
    """
    Close a merge request on GitLab repository.

    :param dict mr_details: Dictionary containing MR details (mr_id, mr_url, source_branch).
    :param str repo_url: Git repository URL.
    :raises IIBError: If closing the merge request through GitLab fails.
    """
    mr_id = mr_details.get('mr_id')
    if not mr_id:
        raise IIBError("Missing mr_id in mr_details")

    # Get GitLab token for API access
    _, git_token = get_git_token(repo_url)

    # Close merge request via GitLab API
    _close_gitlab_mr(repo_url, git_token, mr_id)

    _cleanup_mr_source_branch(mr_details, repo_url, git_token, mr_id)


def _cleanup_mr_source_branch(
    mr_details: Dict[str, str], repo_url: str, git_token: str, mr_id: str
) -> None:
    """
    Delete the source branch for a closed or merged MR without failing the request.

    If GitLab cannot provide or delete the source branch, the failure is logged and
    the request continues successfully.

    :param dict mr_details: Details of the merge request.
    :param str repo_url: Git repository URL.
    :param str git_token: GitLab access token.
    :param str mr_id: Merge request ID.
    """
    try:
        source_branch = mr_details.get('source_branch')
        if not source_branch:
            # The MR response normally includes source_branch. Fetch it for older or
            # incomplete MR details so cleanup still works when possible.
            source_branch = _get_gitlab_mr_source_branch(repo_url, git_token, mr_id)

        _delete_gitlab_branch(repo_url, git_token, source_branch)
    # Helpers convert expected GitLab failures to IIBError, but best-effort
    # cleanup also suppresses unexpected errors so it cannot fail the request.
    except Exception as e:
        # Do not use log.exception here: its traceback would include the original,
        # unsanitized exception text.
        log.error("Failed to delete source branch for MR %s: %s", mr_id, sanitize_log_text(str(e)))


def _get_gitlab_mr_source_branch(repo_url: str, git_token: str, mr_id: str) -> str:
    """
    Fetch an MR's source branch when it is missing from the local details.

    :param str repo_url: Git repository URL.
    :param str git_token: GitLab access token.
    :param str mr_id: Merge request ID.
    :return: The source branch name.
    :rtype: str
    :raises IIBError: If the MR cannot be retrieved or has no source branch.
    """
    # Branch cleanup is best effort. Keep its fallback lookup short.
    mr_data = _get_gitlab_mr(repo_url, git_token, mr_id, timeout=3)
    source_branch = mr_data.get('source_branch')
    if not source_branch:
        raise IIBError(f'Missing source_branch for merge request {mr_id}')
    return source_branch


def _get_gitlab_mr(repo_url: str, git_token: str, mr_id: str, timeout: float) -> Dict[str, Any]:
    """Retrieve the current details of a GitLab merge request."""
    api_url, project_path = _extract_gitlab_info(repo_url)
    mr_url = f"{api_url}/projects/{quote_plus(project_path)}/merge_requests/{mr_id}"
    headers = {'Authorization': f'Bearer {git_token}'}

    try:
        response = requests_session.get(mr_url, headers=headers, timeout=timeout)
        if not response.ok:
            raise IIBError(f'Failed to retrieve merge request {mr_id}: {response.status_code}')

        try:
            mr_data = response.json()
        except ValueError as e:
            raise IIBError(f'Invalid response retrieving merge request {mr_id}') from e

        if not isinstance(mr_data, dict):
            raise IIBError(f'Invalid response retrieving merge request {mr_id}')

        return mr_data
    except requests.RequestException as e:
        raise IIBError(f'GitLab API request failed: {sanitize_log_text(str(e))}') from e


def wait_for_mr_to_be_mergeable(mr_details: Dict[str, str], repo_url: str) -> None:
    """Wait for GitLab to confirm that a repair MR meets its merge checks."""
    mr_id = mr_details.get('mr_id')
    if not mr_id:
        raise IIBError('Missing mr_id in mr_details')

    _, git_token = get_git_token(repo_url)
    conf = get_worker_config()
    deadline = time.monotonic() + conf['iib_konflux_pipeline_timeout']
    pending = {
        'unchecked',
        'checking',
        'preparing',
        'approvals_syncing',
        'ci_still_running',
        'ci_must_pass',
        'status_checks_must_pass',
    }
    status: Optional[str] = 'unchecked'
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise IIBError(f'Timed out waiting for repair MR {mr_id} to be mergeable ({status})')
        mr = _get_gitlab_mr(
            repo_url, git_token, mr_id, timeout=min(remaining, conf['iib_gitlab_api_timeout'])
        )
        status = mr.get('detailed_merge_status')
        if status == 'mergeable':
            return
        if not isinstance(status, str) or status not in pending:
            raise IIBError(f'Repair MR {mr_id} cannot be merged ({status})')
        head_pipeline = mr.get('head_pipeline')
        if (
            status == 'ci_must_pass'
            and isinstance(head_pipeline, dict)
            and head_pipeline.get('status') in {'failed', 'canceled'}
        ):
            raise IIBError(f'Repair MR {mr_id} cannot be merged because its pipeline did not pass')
        time.sleep(min(5, max(0, deadline - time.monotonic())))


def _delete_gitlab_branch(repo_url: str, git_token: str, source_branch: str) -> None:
    """
    Delete a source branch through the GitLab API.

    A missing branch is considered successfully cleaned up, making this operation
    safe to retry.

    The manual HTTP retry loop handles 429, 5xx, and request exceptions, with one
    retry after a 2-second delay. A 404 is treated as successful cleanup.

    :param str repo_url: Git repository URL.
    :param str git_token: GitLab access token.
    :param str source_branch: Name of the source branch to delete.
    :raises IIBError: If GitLab does not delete the branch after retries.
    """
    api_url, project_path = _extract_gitlab_info(repo_url)
    branch_url = (
        f"{api_url}/projects/{quote_plus(project_path)}"
        f"/repository/branches/{quote(source_branch, safe='')}"
    )
    headers = {'Authorization': f'Bearer {git_token}'}

    # Cleanup runs inline after a successful MR operation, so keep its total
    # wait short: at most two 3-second requests plus the existing 2-second
    # retry delay.
    max_attempts = 2
    for attempt in range(max_attempts):
        try:
            log.info("Deleting source branch %s from %s", source_branch, project_path)
            response = requests_session.delete(branch_url, headers=headers, timeout=3)

            # GitLab returns 404 if a previous attempt or remove_source_branch
            # already deleted it. Treat that as success to make cleanup idempotent.
            if response.status_code == 404:
                log.info("Source branch %s is already deleted", source_branch)
                return

            if response.ok:
                log.info("Successfully deleted source branch %s", source_branch)
                return

            retryable = response.status_code == 429 or response.status_code >= 500
            if retryable and attempt < max_attempts - 1:
                wait_time = 2 * (attempt + 1)
                time.sleep(wait_time)
                continue

            raise IIBError(
                f'Failed to delete source branch {source_branch}: {response.status_code}'
            )
        except requests.RequestException as e:
            if attempt < max_attempts - 1:
                wait_time = 2 * (attempt + 1)
                time.sleep(wait_time)
                continue

            log.exception("Error deleting source branch via GitLab API")
            raise IIBError(f'GitLab API request failed: {sanitize_log_text(str(e))}')


def _close_gitlab_mr(repo_url: str, git_token: str, mr_id: str) -> None:
    """
    Close a merge request using GitLab API.

    :param str repo_url: Git repository URL.
    :param str git_token: GitLab access token.
    :param str mr_id: Merge request ID.
    :raises IIBError: If GitLab API call fails.
    """
    # Extract GitLab information from repository URL
    api_url, project_path = _extract_gitlab_info(repo_url)

    # GitLab API endpoint for updating merge requests
    api_url = f"{api_url}/projects/{quote_plus(project_path)}/merge_requests/{mr_id}"

    headers = {'Content-Type': 'application/json', 'Authorization': f'Bearer {git_token}'}

    payload = {'state_event': 'close'}

    try:
        log.info("Closing merge request %s via GitLab API", mr_id)
        response = requests_session.put(
            api_url,
            headers=headers,
            json=payload,
            timeout=get_worker_config()['iib_gitlab_api_timeout'],
        )

        if not response.ok:
            log.error(
                'Failed to close merge request. Status: %d, Response: %s',
                response.status_code,
                sanitize_log_text(response.text),
            )
            raise IIBError(f'Failed to close merge request: {response.status_code}')

        log.info("Successfully closed merge request %s", mr_id)

    except requests.RequestException as e:
        log.exception("Error closing merge request via GitLab API")
        raise IIBError(f'GitLab API request failed: {sanitize_log_text(str(e))}')


@instrument_tracing(span_name="workers.tasks.git_utils.merge_mr")
def merge_mr(mr_details: Dict[str, str], repo_url: str) -> str:
    """
    Merge a merge request on GitLab repository.

    :param dict mr_details: Dictionary containing MR details (mr_id, mr_url, source_branch).
    :param str repo_url: Git repository URL.
    :return: The SHA of the merge commit or the squash commit added to the target branch.
    :rtype: str
    :raises IIBError: If GitLab API call fails.
    """
    mr_id = mr_details.get('mr_id')
    if not mr_id:
        raise IIBError("Missing mr_id in mr_details")

    _, git_token = get_git_token(repo_url)

    merge_commit_sha = _merge_gitlab_mr(repo_url, git_token, mr_id)
    _cleanup_mr_source_branch(mr_details, repo_url, git_token, mr_id)

    return merge_commit_sha


def revert_merged_commit(repo_url: str, branch: str, merge_sha: str) -> None:
    """
    Revert the commit introduced by a merge request on its target branch.

    Target the commit reported by GitLab so later commits on the branch are preserved.
    This is used when this request has not published its new image. Reverting
    its precise commit avoids undoing unrelated changes made after the merge.

    :param str repo_url: Git repository URL.
    :param str branch: Target branch on which to create the revert commit.
    :param str merge_sha: SHA of the merge or squash commit.
    :raises IIBError: If GitLab rejects the revert.
    """
    api_url, project_path = _extract_gitlab_info(repo_url)
    _, token = get_git_token(repo_url)
    url = f'{api_url}/projects/{quote_plus(project_path)}/repository/commits/{merge_sha}/revert'
    response = requests_session.post(
        url,
        headers={'Authorization': f'Bearer {token}'},
        json={'branch': branch},
        timeout=get_worker_config()['iib_gitlab_api_timeout'],
    )
    if not response.ok:
        raise IIBError(f'Failed to revert {merge_sha} on {branch}: HTTP {response.status_code}')


def _merge_gitlab_mr(repo_url: str, git_token: str, mr_id: str, max_retries: int = 3) -> str:
    """
    Merge a merge request using GitLab API with retry for transient failures.

    Retryable status codes: 406 (not yet ready), 409 (merge in progress), 500, 502, 503, 504.
    Non-retryable: 401, 403, 405 (cannot be merged, e.g., conflict).
    The manual HTTP retry loop also retries request exceptions, with up to
    ``max_retries + 1`` attempts and waits increasing by 5 seconds.

    :param str repo_url: Git repository URL.
    :param str git_token: GitLab access token.
    :param str mr_id: Merge request ID.
    :param int max_retries: Maximum number of retry attempts for transient failures.
    :return: The SHA of the merge commit or the squash commit added to the target branch.
    :rtype: str
    :raises IIBError: If the API call fails permanently or GitLab cannot confirm the merge.
    """
    api_url, project_path = _extract_gitlab_info(repo_url)

    merge_url = f"{api_url}/projects/{quote_plus(project_path)}/merge_requests/{mr_id}/merge"

    headers = {'Content-Type': 'application/json', 'Authorization': f'Bearer {git_token}'}

    payload = {'squash': True, 'should_remove_source_branch': True}

    retryable_codes = {406, 409, 500, 502, 503, 504}

    for attempt in range(max_retries + 1):
        try:
            log.info("Merging merge request %s via GitLab API (attempt %d)", mr_id, attempt + 1)
            response = requests_session.put(
                merge_url,
                headers=headers,
                json=payload,
                timeout=get_worker_config()['iib_gitlab_api_timeout'],
            )

            if response.ok:
                mr_data = response.json()
                # GitLab may return merge_commit_sha for a merge commit or only
                # squash_commit_sha for a fast-forward squash. We need the commit
                # actually added to the target branch for a possible later revert.
                merge_commit_sha = mr_data.get('merge_commit_sha') or mr_data.get(
                    'squash_commit_sha'
                )
                if mr_data.get('state') != 'merged' or not merge_commit_sha:
                    raise IIBError(f'GitLab did not confirm a merged commit for MR {mr_id}')
                log.info(
                    "Successfully merged merge request %s, commit: %s", mr_id, merge_commit_sha
                )
                return merge_commit_sha

            if response.status_code in retryable_codes and attempt < max_retries:
                wait_time = 5 * (attempt + 1)
                log.warning(
                    'Transient error merging MR %s (HTTP %d). Retrying in %ds...',
                    mr_id,
                    response.status_code,
                    wait_time,
                )
                time.sleep(wait_time)
                continue

            log.error(
                'Failed to merge merge request. Status: %d, Response: %s',
                response.status_code,
                sanitize_log_text(response.text),
            )
            raise IIBError(f'Failed to merge merge request {mr_id}: HTTP {response.status_code}')

        except requests.RequestException as e:
            if attempt < max_retries:
                wait_time = 5 * (attempt + 1)
                log.warning(
                    'Network error merging MR %s: %s. Retrying in %ds...',
                    mr_id,
                    e,
                    wait_time,
                )
                time.sleep(wait_time)
                continue
            log.exception("Error merging merge request via GitLab API")
            raise IIBError(f'GitLab API request failed: {sanitize_log_text(str(e))}')

    raise IIBError(f'Failed to merge merge request {mr_id} after {max_retries + 1} attempts')
