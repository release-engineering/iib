# SPDX-License-Identifier: GPL-3.0-or-later
"""Git repository and GitLab merge request helpers for catalog builds."""

import logging
import os
import tempfile
import shutil
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, TypeVar

from operator_manifest.operator import ImageName
import requests
from requests.exceptions import ChunkedEncodingError
from tenacity import (
    Retrying,
    before_sleep_log,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_incrementing,
    wait_random,
)
from urllib.parse import quote, quote_plus, urlparse
from urllib3.exceptions import InvalidHeader
from urllib3.util.retry import Retry

from iib.common.tracing import instrument_tracing
from iib.exceptions import GitLabSourceBranchNotReadyError, IIBError, TransientGitError
from iib.workers.api_utils import get_requests_session
from iib.workers.config import get_worker_config
from iib.workers.tasks.utils import run_cmd, sanitize_log_text

log = logging.getLogger(__name__)


# Keep connect retries (including DNS) for all methods. Only reads can be
# replayed by the adapter after transmission. Writes check their outcome below.
requests_session = get_requests_session(retry_writes=False)
T = TypeVar('T')
_TRANSIENT_HTTP_STATUSES = {408, 500, 502, 503, 504}


def _gitlab_write(
    send: Callable[[], requests.Response],
    finish: Callable[[requests.Response], T],
    confirm: Callable[[], Optional[T]],
    *,
    retries: int,
    delay: int,
    retry_statuses: Set[int],
) -> T:
    """Recover the result of a GitLab write when its response is inconclusive.

    Each endpoint supplies two ways to obtain its result. ``finish`` handles
    the write response. ``confirm`` reads the current state and returns the
    same result if the change is visible, or None if it is still unconfirmed.
    """

    def check_outcome() -> Optional[T]:
        try:
            return confirm()
        except requests.RequestException as exc:
            raise IIBError(f'Could not verify GitLab write: {sanitize_log_text(str(exc))}') from exc

    for attempt in range(retries + 1):
        if attempt:
            # Check for completion during the delay before replaying a write.
            confirmed = check_outcome()
            if confirmed is not None:
                return confirmed

        failure = None
        last_attempt = attempt == retries
        try:
            response = send()
            if response.ok:
                return finish(response)
            if response.status_code == 429:
                # GitLab rejected the write. Defer even the verification GET until
                # the rate limit expires.
                if last_attempt:
                    return finish(response)
                wait_seconds: float = delay * (attempt + 1)
                retry_after = response.headers.get('Retry-After')
                if retry_after:
                    try:
                        wait_seconds = Retry().parse_retry_after(retry_after)
                    except (InvalidHeader, ValueError, OverflowError):
                        log.warning('Invalid GitLab Retry-After header, using default delay')
                log.warning('GitLab rate limit reached. Retrying in %s seconds', wait_seconds)
                time.sleep(wait_seconds)
                continue
            if response.status_code not in retry_statuses:
                if attempt == 0:
                    return finish(response)
                # GitLab can finish the original merge between our GET and the next
                # PUT, then reject that PUT with 405 because the MR is already merged.
                # End retries here and let the final read below recover the merge SHA.
                last_attempt = True
        except (
            requests.ConnectionError,
            requests.Timeout,
            ChunkedEncodingError,
            requests.exceptions.JSONDecodeError,
        ) as exc:
            failure = exc
        except requests.RequestException as exc:
            raise IIBError(f'GitLab API request failed: {sanitize_log_text(str(exc))}') from exc

        # A lost response can follow a successful write. Check immediately so
        # even the last allowed attempt can return the result GitLab recorded.
        confirmed = check_outcome()
        if confirmed is not None:
            return confirmed
        if last_attempt:
            if failure is not None:
                raise IIBError(
                    f'GitLab API request failed: {sanitize_log_text(str(failure))}'
                ) from failure
            return finish(response)
        wait = delay * (attempt + 1)
        log.warning(
            'GitLab write unconfirmed. Retrying in %ds (retry %d/%d)', wait, attempt + 1, retries
        )
        time.sleep(wait)
    raise ValueError('GitLab retry count must be nonnegative')


def _git_retry() -> Retrying:
    """Bound network retries and jitter their delay across workers."""
    conf = get_worker_config()
    return Retrying(
        retry=retry_if_exception_type(TransientGitError),
        stop=stop_after_attempt(1 + conf['iib_git_retry_times']),
        wait=wait_random(max=conf['iib_git_retry_delay']),
        before_sleep=before_sleep_log(log, logging.WARNING),
        reraise=True,
    )


def run_git_read(cmd: List[str], exc_msg: Optional[str] = None) -> str:
    """
    Run ls-remote or fetch, reusing the same arguments after a transient failure.

    :param cmd: Full Git command, including the executable and any repository options.
    :param exc_msg: Optional error message passed to the command runner.
    :return: Standard output from the successful command.
    :rtype: str
    :raises IIBError: If Git reports a permanent error or exhausts the configured retries.
    """
    return _git_retry()(run_cmd, cmd, exc_msg=exc_msg)


def push_git_commit(repo: str, sha: str, ref: str, *, force: bool = False) -> None:
    """
    Push a specific commit to origin and verify the remote ref after a transient error.

    :param repo: Path to the local Git checkout.
    :param sha: Full commit SHA to use for every push attempt.
    :param ref: Fully qualified destination ref, for example ``refs/heads/main``.
    :param force: Allow one force push. Its outcome is checked after a transient error.
    :return: None on a successful push or confirmation that the ref already points to sha.
    :rtype: None
    :raises IIBError: If the push fails permanently, runs out of retries, or its outcome
        cannot be verified.
    """
    options = ['--force'] if force else []

    def push() -> None:
        try:
            run_cmd(
                ['git', '-C', repo, 'push', *options, 'origin', f'{sha}:{ref}'],
                exc_msg=f'Error pushing commit to {ref}',
            )
        except TransientGitError:
            try:
                remote = run_git_read(['git', '-C', repo, 'ls-remote', 'origin', ref])
            except TransientGitError as exc:
                # ls-remote exhausted its own retries. Propagating TransientGitError
                # here would retry the push while its remote outcome is still unknown.
                raise IIBError(f'Could not verify remote ref {ref} after push') from exc
            if any(line.split() == [sha, ref] for line in remote.splitlines()):
                return
            if remote.strip() and ref.startswith('refs/tags/'):
                raise IIBError(f'Conflicting remote Git tag {ref}')
            raise

    # The legacy reset-based rollback needs a force push. Never replay it.
    if force:
        push()
    else:
        _git_retry()(push)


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
    if not remote_branch_exists(repo_url, branch):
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
    remote_branch_status = run_git_read(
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
    push_git_commit(local_repo_path, get_last_commit_sha(local_repo_path), f'refs/heads/{branch}')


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

    destination = Path(local_repo_path)
    destination.parent.mkdir(parents=True, exist_ok=True)

    def clone() -> None:
        with tempfile.TemporaryDirectory(dir=destination.parent) as attempt:
            checkout = Path(attempt) / 'checkout'
            # This directory becomes the final checkout, including the authenticated origin URL.
            checkout.mkdir(mode=0o700)
            run_cmd(
                ["git", "clone", "--depth", "1", "--branch", branch, remote_url, str(checkout)],
                exc_msg=f"Error cloning remote repository for {repo_url}",
            )
            # Atomic on the same filesystem. An existing nonempty destination is preserved.
            try:
                checkout.replace(destination)
            except OSError as exc:
                raise IIBError(f'Could not move cloned repository to {destination}') from exc

    _git_retry()(clone)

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
            push_git_commit(
                local_repo_dir,
                get_last_commit_sha(local_repo_dir),
                f'refs/heads/{branch}',
                force=True,
            )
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

    timeout = get_worker_config()['iib_gitlab_api_timeout']

    def existing_mr() -> Optional[Dict[str, str]]:
        response = requests_session.get(
            api_url,
            headers=headers,
            timeout=timeout,
            params={
                'state': 'opened',
                'source_branch': source_branch,
                'target_branch': target_branch,
            },
        )
        response.raise_for_status()
        matches = response.json()
        if not isinstance(matches, list):
            raise IIBError('Invalid response looking up existing merge requests')
        incomplete = False
        for mr in matches:
            if not isinstance(mr, dict):
                incomplete = True
                continue
            source = mr.get('source_branch')
            target = mr.get('target_branch')
            if isinstance(source, str) and source and source != source_branch:
                continue
            if isinstance(target, str) and target and target != target_branch:
                continue
            # A fork can open an MR with the same branch names. IIB creates both
            # branches in this project, so only a same-project MR belongs to this lookup.
            source_id = mr.get('source_project_id')
            target_id = mr.get('target_project_id')
            known_projects = all(
                type(project_id) is int and project_id > 0 for project_id in (source_id, target_id)
            )
            if known_projects and source_id != target_id:
                continue
            iid = mr.get('iid')
            url = mr.get('web_url')
            if (
                source == source_branch
                and target == target_branch
                and known_projects
                and type(iid) is int
                and iid > 0
                and isinstance(url, str)
                and url.strip()
            ):
                return {'mr_id': str(iid), 'mr_url': url, 'source_branch': source_branch}
            incomplete = True
        # A later entry can confirm the original POST. If none did, an unresolved
        # candidate prevents us from concluding that it is safe to POST again.
        if incomplete:
            raise IIBError('Incomplete candidate looking up existing merge requests')
        return None

    def finish(response: requests.Response) -> Dict[str, str]:
        if not response.ok:
            if response.status_code == 409:
                existing = existing_mr()
                if existing is not None:
                    return existing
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

    return _gitlab_write(
        lambda: requests_session.post(api_url, headers=headers, json=payload, timeout=timeout),
        finish,
        existing_mr,
        retries=1,
        delay=2,
        retry_statuses=_TRANSIENT_HTTP_STATUSES,
    )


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
    retry after a default delay of 2 seconds. A 404 means cleanup succeeded.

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

    def deleted() -> Optional[bool]:
        response = requests_session.get(branch_url, headers=headers, timeout=3)
        if response.status_code == 404:
            return True
        response.raise_for_status()
        return None

    def finish(response: requests.Response) -> bool:
        if response.status_code != 404 and not response.ok:
            raise IIBError(
                f'Failed to delete source branch {source_branch}: {response.status_code}'
            )
        return True

    _gitlab_write(
        lambda: requests_session.delete(branch_url, headers=headers, timeout=3),
        finish,
        deleted,
        retries=1,
        delay=2,
        retry_statuses={408, *range(500, 600)},
    )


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

    timeout = get_worker_config()['iib_gitlab_api_timeout']

    def closed() -> Optional[bool]:
        state = _get_gitlab_mr(repo_url, git_token, mr_id, timeout)['state']
        return True if state == 'closed' else None

    def finish(response: requests.Response) -> bool:
        if not response.ok:
            raise IIBError(f'Failed to close merge request: {response.status_code}')
        return True

    _gitlab_write(
        lambda: requests_session.put(api_url, headers=headers, json=payload, timeout=timeout),
        finish,
        closed,
        retries=3,
        delay=3,
        retry_statuses=_TRANSIENT_HTTP_STATUSES,
    )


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


def revert_merged_commit(
    repo_url: str, branch: str, merge_sha: str, mr_id: Optional[str] = None
) -> None:
    """
    Revert the commit introduced by a merge request on its target branch.

    Target the commit reported by GitLab so later commits on the branch are preserved.
    This is used when this request has not published its new image. Reverting
    its precise commit avoids undoing unrelated changes made after the merge.

    :param str repo_url: Git repository URL.
    :param str branch: Target branch on which to create the revert commit.
    :param str merge_sha: SHA of the merge or squash commit.
    :param str mr_id: Project-local IID of the merged MR, if known.
    :raises IIBError: If GitLab rejects the revert.
    """
    api_url, project_path = _extract_gitlab_info(repo_url)
    _, token = get_git_token(repo_url)
    commits_url = f'{api_url}/projects/{quote_plus(project_path)}/repository/commits'
    url = f'{commits_url}/{merge_sha}/revert'
    headers = {'Authorization': f'Bearer {token}'}
    timeout = get_worker_config()['iib_gitlab_api_timeout']

    # This checkpoint bounds verification even if another publisher advances the branch.
    # Failure to take it should not prevent the single rollback attempt.
    before = None
    try:
        head = requests_session.get(
            f"{commits_url}/{quote(branch, safe='')}",
            headers=headers,
            timeout=timeout,
        )
        head.raise_for_status()
        commit = head.json()
        if isinstance(commit, dict) and isinstance(commit.get('id'), str):
            before = commit['id']
    except requests.RequestException:
        pass
    if not before:
        log.warning('Could not record the tip of %s before reverting %s', branch, merge_sha)

    def reverted() -> Optional[bool]:
        if not before:
            raise IIBError(f'Cannot verify revert of {merge_sha} without the original branch tip')
        markers: Tuple[str, ...] = (f'\nThis reverts commit {merge_sha}',)
        if mr_id:
            markers += (f'\nThis reverts merge request !{mr_id}',)

        # Walk only the target branch's first-parent chain, newest first. The
        # next batch starts at a pinned parent so concurrent pushes cannot shift it.
        next_sha = None
        page_size = 100
        matched = False
        while True:
            history = requests_session.get(
                commits_url,
                params={
                    'ref_name': f'{before}..{next_sha or branch}',
                    'first_parent': 'true',
                    'order': 'topo',
                    'per_page': str(page_size),
                },
                headers=headers,
                timeout=timeout,
            )
            history.raise_for_status()
            batch = history.json()
            if not isinstance(batch, list):
                raise IIBError(f'Invalid commit history verifying revert of {merge_sha}')
            for entry in batch:
                message = entry.get('message') if isinstance(entry, dict) else None
                if not isinstance(message, str):
                    raise IIBError(
                        f'Cannot verify revert of {merge_sha}: expected a commit '
                        'with a string message'
                    )
                sha = entry.get('id')
                if not sha or sha == before or (next_sha and sha != next_sha):
                    return None
                parents = entry.get('parent_ids')
                if not isinstance(parents, list) or not parents or not isinstance(parents[0], str):
                    return None
                matched = matched or message.rstrip().removesuffix('.').endswith(markers)
                next_sha = parents[0]
                if next_sha == before:
                    return True if matched else None
            if len(batch) < page_size:
                # A rewritten or incomplete history cannot confirm this operation.
                return None

    def finish(response: requests.Response) -> bool:
        if not response.ok:
            raise IIBError(f'Failed to revert {merge_sha} on {branch}: HTTP {response.status_code}')
        return True

    _gitlab_write(
        lambda: requests_session.post(
            url, headers=headers, json={'branch': branch}, timeout=timeout
        ),
        finish,
        reverted,
        retries=0,
        delay=0,
        retry_statuses=_TRANSIENT_HTTP_STATUSES,
    )


def _merge_gitlab_mr(repo_url: str, git_token: str, mr_id: str, max_retries: int = 3) -> str:
    """
    Merge a merge request using GitLab API with retry for transient failures.

    Retryable status codes: 406 (not yet ready), 408, 409 (merge in progress), 429 (rate limit),
    500, 502, 503, 504. GitLab Retry-After takes precedence over the default delay for 429.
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

    timeout = get_worker_config()['iib_gitlab_api_timeout']

    def merged_sha(mr: Dict[str, Any]) -> str:
        sha = mr.get('merge_commit_sha') or mr.get('squash_commit_sha')
        if mr.get('state') != 'merged' or not sha:
            raise IIBError(f'GitLab did not confirm a merged commit for MR {mr_id}')
        return sha

    def merged() -> Optional[str]:
        mr = _get_gitlab_mr(repo_url, git_token, mr_id, timeout)
        return merged_sha(mr) if mr['state'] == 'merged' else None

    def finish(response: requests.Response) -> str:
        if not response.ok:
            raise IIBError(f'Failed to merge merge request {mr_id}: HTTP {response.status_code}')
        return merged_sha(response.json())

    return _gitlab_write(
        lambda: requests_session.put(merge_url, headers=headers, json=payload, timeout=timeout),
        finish,
        merged,
        retries=max_retries,
        delay=5,
        retry_statuses=_TRANSIENT_HTTP_STATUSES | {406, 409},
    )
