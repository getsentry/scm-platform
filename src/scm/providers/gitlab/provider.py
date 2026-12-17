import datetime
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from typing import Any
from urllib.parse import quote, urlparse

import requests

from scm.errors import (
    InvalidCheckRunStateTransition,
    MalformedExternalId,
    MissingRepositoryPath,
    PathIsNotDirectory,
    ReadmeNotFound,
    ResourceBadRequest,
    ResourceNotFound,
    SCMCodedError,
    StaleBranchHead,
    error_class_for_status,
)
from scm.helpers import iter_all_pages
from scm.types import (
    SHA,
    ActionResult,
    ApiClient,
    AppInstallation,
    ArchiveFormat,
    Author,
    BranchName,
    BuildConclusion,
    BuildStatus,
    CheckRun,
    CheckRunOutput,
    ChmodCommitAction,
    Comment,
    Commit,
    CommitAuthor,
    CommitAuthorParam,
    CommitComparison,
    CommitFile,
    CommitWithChanges,
    CoPilotChatExtension,
    CredentialsSet,
    DeleteCommitAction,
    DiffLine,
    Encoding,
    FileContent,
    FileContentType,
    FileStatus,
    GitCommitObject,
    GitCommitTree,
    GitRef,
    GitRemote,
    GitRepository,
    GitTree,
    Issue,
    IssueState,
    Label,
    MoveCommitAction,
    PaginatedActionResult,
    PaginatedResponseMeta,
    PaginationParams,
    PullRequest,
    PullRequestBranch,
    PullRequestCommit,
    PullRequestFile,
    PullRequestState,
    Reaction,
    ReactionResult,
    Repository,
    RequestOptions,
    ResourceId,
    Review,
    ReviewComment,
    ReviewCommentInput,
    ReviewEvent,
    ReviewSide,
    ReviewThread,
    ReviewThreadComment,
    TreeEntry,
    WriteCommitAction,
)

API_VERSION = "/api/v4"

VALID_README_FILES = {"readme", "readme.md", "readme.txt", "readme.rst"}

PULL_REQUEST_TEMPLATE_DIR = ".gitlab/merge_request_templates"


class GitLab:
    oauth_token = "/oauth/token"
    blame = "/projects/{project}/repository/files/{path}/blame"
    commit = "/projects/{project}/repository/commits/{sha}"
    commits = "/projects/{project}/repository/commits"
    commit_merge_requests = "/projects/{project}/repository/commits/{sha}/merge_requests"
    compare = "/projects/{project}/repository/compare"
    diff = "/projects/{project}/repository/commits/{sha}/diff"
    file = "/projects/{project}/repository/files/{path}"
    file_raw = "/projects/{project}/repository/files/{path}/raw"
    group = "/groups/{group}"
    group_projects = "/groups/{group}/projects"
    hooks = "/hooks"
    issue = "/projects/{project}/issues/{issue}"
    issues = "/projects/{project}/issues"
    project_users = "/projects/{project_id}/users"
    project_labels = "/projects/{project_id}/labels"
    issue_awards = "/projects/{project_id}/issues/{issue_id}/award_emoji"
    issue_award = "/projects/{project_id}/issues/{issue_id}/award_emoji/{award_id}"
    issue_notes = "/projects/{project_id}/issues/{issue_id}/notes"
    issue_note = "/projects/{project_id}/issues/{issue_id}/notes/{note_id}"
    issue_note_awards = "/projects/{project_id}/issues/{issue_id}/notes/{note_id}/award_emoji"
    issue_note_award = "/projects/{project_id}/issues/{issue_id}/notes/{note_id}/award_emoji/{award_id}"
    merge_requests = "/projects/{project_id}/merge_requests"
    merge_request = "/projects/{project_id}/merge_requests/{pr_key}"
    merge_request_commits = "/projects/{project_id}/merge_requests/{pr_key}/commits"
    merge_request_awards = "/projects/{project_id}/merge_requests/{pr_key}/award_emoji"
    merge_request_award = "/projects/{project_id}/merge_requests/{pr_key}/award_emoji/{award_id}"
    merge_request_notes = "/projects/{project_id}/merge_requests/{pr_key}/notes"
    merge_request_note = "/projects/{project_id}/merge_requests/{pr_key}/notes/{note_id}"
    merge_request_note_awards = "/projects/{project_id}/merge_requests/{pr_key}/notes/{note_id}/award_emoji"
    merge_request_note_award = "/projects/{project_id}/merge_requests/{pr_key}/notes/{note_id}/award_emoji/{award_id}"
    merge_request_versions = "/projects/{project_id}/merge_requests/{pr_key}/versions"
    merge_request_discussions = "/projects/{project_id}/merge_requests/{pr_key}/discussions"
    merge_request_discussion = "/projects/{project_id}/merge_requests/{pr_key}/discussions/{discussion_id}"
    merge_request_discussion_notes = "/projects/{project_id}/merge_requests/{pr_key}/discussions/{discussion_id}/notes"
    merge_request_discussion_note = (
        "/projects/{project_id}/merge_requests/{pr_key}/discussions/{discussion_id}/notes/{note_id}"
    )
    merge_request_approve = "/projects/{project_id}/merge_requests/{pr_key}/approve"
    pr_diffs = "/projects/{project}/merge_requests/{pr_key}/diffs"
    pr_raw_diffs = "/projects/{project}/merge_requests/{pr_key}/raw_diffs"
    project = "/projects/{project}"
    project_issues = "/projects/{project}/issues"
    project_hooks = "/projects/{project}/hooks"
    project_hook = "/projects/{project}/hooks/{hook_id}"
    projects = "/projects"
    statuses = "/projects/{project}/statuses/{sha}"
    commit_statuses = "/projects/{project}/repository/commits/{sha}/statuses"
    archive = "/projects/{project}/repository/archive{format}"
    tree = "/projects/{project}/repository/tree"
    branches = "/projects/{project_id}/repository/branches"
    branch = "/projects/{project_id}/repository/branches/{branch}"
    user = "/user"
    users = "/users"

    @staticmethod
    def build_api_url(base_url, path) -> str:
        return f"{base_url.rstrip('/')}{API_VERSION}{path}"


AWARD_NAME_BY_REACTION: dict[Reaction, str] = {
    "+1": "thumbsup",
    "-1": "thumbsdown",
    "laugh": "laughing",
    "confused": "confused",
    "heart": "heart",
    "hooray": "tada",
    "rocket": "rocket",
    "eyes": "eyes",
}

REACTION_BY_AWARD_NAME: dict[str, Reaction] = {award: reaction for reaction, award in AWARD_NAME_BY_REACTION.items()}

GITLAB_ARCHIVE_FORMAT_MAP: dict[ArchiveFormat, str] = {
    "tarball": ".tar.gz",
    "zip": ".zip",
}

GITLAB_ENCODING_MAP: dict[Encoding, str] = {
    "utf-8": "text",
    "base64": "base64",
}

PULL_REQUEST_STATE_RETRIEVE_MAP: dict[PullRequestState, list[str]] = {
    "open": ["opened"],
    "closed": ["closed", "merged"],
}

PULL_REQUEST_STATE_UPDATE_MAP: dict[PullRequestState, str] = {
    "open": "reopen",
    "closed": "close",
}

ISSUE_STATE_UPDATE_MAP: dict[IssueState, str] = {
    "open": "reopen",
    "closed": "close",
}

# GitLab description field length limit on the commit status API.
GITLAB_STATUS_DESCRIPTION_MAX_LENGTH = 255

# GitLab commit status states map to (BuildStatus, BuildConclusion).
# In-progress states (manual/scheduled/etc.) collapse to "pending" since the
# generic model has no finer-grained "waiting" representation.
GITLAB_STATUS_READ_MAP: dict[str, tuple[BuildStatus, BuildConclusion | None]] = {
    "created": ("pending", None),
    "pending": ("pending", None),
    "manual": ("pending", None),
    "scheduled": ("pending", None),
    "waiting_for_resource": ("pending", None),
    "preparing": ("pending", None),
    "running": ("running", None),
    "canceling": ("running", None),
    "success": ("completed", "success"),
    "failed": ("completed", "failure"),
    "canceled": ("completed", "cancelled"),
    "skipped": ("completed", "skipped"),
}

# Reverse map for writing: collapses (BuildStatus, BuildConclusion) into one of
# the six writable GitLab states (pending, running, success, failed, canceled,
# skipped). Conclusions without a direct equivalent ("timed_out",
# "action_required", "unknown") fall back to "failed"; "neutral" maps to
# "success" since GitLab has no neutral terminal state.
GITLAB_BUILD_CONCLUSION_WRITE_MAP: dict[BuildConclusion, str] = {
    "success": "success",
    "failure": "failed",
    "cancelled": "canceled",
    "skipped": "skipped",
    "timed_out": "failed",
    "neutral": "success",
    "action_required": "failed",
    "unknown": "failed",
}

# Max number of note fetches by `get_pull_request_review_threads`.
# Note that GitLab has 7,200 req/h, 3,600 req/s limit per user
# https://docs.gitlab.com/administration/settings/user_and_ip_rate_limits/#enable-authenticated-api-request-rate-limit
GITLAB_MAX_INCLUDE_REACTIONS_FETCHES = 10


class GitLabProvider:
    def __init__(self, client: ApiClient, organization_id: int, repository: Repository) -> None:
        self.client = client
        self.organization_id = organization_id
        self.repository = repository

        # External ID format is "{netloc}:{repo_id}", where netloc might contain a colon before a port number
        if repository["external_id"] is None or ":" not in repository["external_id"]:
            raise MalformedExternalId()

        netloc, self.project_id = repository["external_id"].rsplit(":", maxsplit=1)
        # Sentry sends the instance's URL with the scheme and any path prefix it is served under. The external ID
        # holds only the host, which is enough for an instance served at the root over https.
        self.web_base_url = repository["web_base_url"] or f"https://{netloc}"

    @property
    def web_repository_path(self) -> str:
        """The repository's path on the instance (e.g. "gitlab-org/gitlab-foss"), for web URLs.

        Sentry's name for a GitLab repository is its display name ("GitLab.org / GitLab FOSS"), which differs from
        the path in more than spaces, so the path has to come from the repository.
        """
        if not (path := self.repository.get("path")):
            raise MissingRepositoryPath(detail="The GitLab repository has no path.")
        return path

    def request(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | bytes | None = None,
        params: dict[str, str] | None = None,
        allow_redirects: bool | None = None,
        stream: bool = True,
        raw_response: bool = True,
        credentials_set: CredentialsSet = "installation",
        timeout: float | tuple[float, float] | None = None,
    ) -> requests.Response:
        response = self.client.request(
            method=method,
            path=path,
            headers=headers,
            data=data,
            params=params,
            raw_response=raw_response,
            allow_redirects=allow_redirects,
            stream=stream,
            credentials_set=credentials_set,
            timeout=timeout,
        )
        if response.status_code >= 400:
            error_cls = error_class_for_status(response.status_code)
            raise error_cls(
                detail=response.content.decode("utf-8"),
                status_code=response.status_code,
                response_content=response.content.decode("utf-8"),
                request_headers=response.request.headers,
                request_body=response.request.body,
                request_url=response.request.url,
                request_method=response.request.method,
            )

        return response

    def get(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
        extra_headers: dict[str, str] | None = None,
        allow_redirects: bool | None = None,
    ) -> requests.Response:
        headers = {}
        headers.update(extra_headers or {})

        options = request_options or {}

        params = params or {}
        if pagination:
            params["per_page"] = str(pagination["per_page"])
            params["page"] = str(pagination["cursor"])

        return self.request(
            "GET",
            path=path,
            params=params,
            headers=headers,
            allow_redirects=allow_redirects,
            timeout=options.get("timeout"),
        )

    def post(
        self,
        path: str,
        data: dict[str, Any],
        headers: dict[str, str] | None = None,
    ) -> requests.Response:
        return self.request("POST", path=path, data=data, headers=headers)

    def put(
        self,
        path: str,
        data: dict[str, Any],
        headers: dict[str, str] | None = None,
    ) -> requests.Response:
        return self.request("PUT", path=path, data=data, headers=headers)

    def delete(self, path: str) -> requests.Response:
        return self.request("DELETE", path=path)

    def get_app_installation(self) -> ActionResult[AppInstallation]:
        response = self.get(GitLab.project.format(project=self.project_id), params={"statistics": "true"})
        return make_result(map_app_installation, response.json())

    def get_authenticated_actor(self) -> ActionResult[Author]:
        response = self.get(GitLab.user)
        return make_result(map_author, response.json())

    def get_repository(self) -> ActionResult[GitRepository]:
        response = self.get(GitLab.project.format(project=self.project_id), params={"statistics": "true"})
        return make_result(map_repository, response.json())

    def get_repository_assignees(
        self,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Author]]:
        response = self.get(
            GitLab.project_users.format(project_id=self.project_id),
            pagination=pagination,
            request_options=request_options,
        )
        return make_paginated_result(map_author, response, response.json())

    def get_repository_labels(
        self,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Label]]:
        response = self.get(
            GitLab.project_labels.format(project_id=self.project_id),
            pagination=pagination,
            request_options=request_options,
        )
        return make_paginated_result(map_label, response, response.json())

    def get_repository_topics(
        self,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[list[str]]:
        response = self.get(
            GitLab.project.format(project=self.project_id),
            request_options=request_options,
        )
        raw = response.json()
        return ActionResult(
            data=list(raw.get("topics", [])),
            type="gitlab",
            raw={"data": raw, "headers": None},
            meta={},
        )

    def get_issue_comments(
        self,
        issue_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Comment]]:
        response = self.get(
            GitLab.issue_notes.format(project_id=self.project_id, issue_id=issue_id),
            pagination=pagination,
            request_options=request_options,
        )
        return make_paginated_result(map_comment, response, response.json())

    def create_issue_comment(self, issue_id: str, body: str) -> ActionResult[Comment]:
        response = self.post(
            GitLab.issue_notes.format(project_id=self.project_id, issue_id=issue_id),
            data={"body": body},
        )
        return make_result(map_comment, response.json())

    def delete_issue_comment(self, issue_id: str, comment_id: str) -> None:
        self.delete(
            GitLab.issue_note.format(project_id=self.project_id, issue_id=issue_id, note_id=comment_id),
        )

    def get_issue(
        self,
        issue_id: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[Issue]:
        response = self.get(
            GitLab.issue.format(project=self.project_id, issue=issue_id),
            request_options=request_options,
        )
        return make_result(map_issue, response.json())

    def create_issue(
        self,
        title: str,
        body: str,
        assignees: list[str] | None = None,
        labels: list[str] | None = None,
    ) -> ActionResult[Issue]:
        data: dict[str, Any] = {"title": title, "description": body}
        if assignees is not None:
            data["assignee_ids"] = [int(a) for a in assignees]
        if labels is not None:
            data["labels"] = labels
        response = self.post(
            GitLab.issues.format(project=self.project_id),
            data=data,
        )
        return make_result(map_issue, response.json())

    def update_issue(
        self,
        issue_id: str,
        state: IssueState | None = None,
        assignees: list[str] | None = None,
        labels: list[str] | None = None,
    ) -> ActionResult[Issue]:
        data: dict[str, Any] = {}
        if state is not None:
            data["state_event"] = ISSUE_STATE_UPDATE_MAP[state]
        if assignees is not None:
            data["assignee_ids"] = [int(a) for a in assignees]
        if labels is not None:
            data["labels"] = labels
        response = self.put(
            GitLab.issue.format(project=self.project_id, issue=issue_id),
            data=data,
        )
        return make_result(map_issue, response.json())

    def get_pull_request(
        self,
        pull_request_id: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[PullRequest]:
        response = self.get(
            GitLab.merge_request.format(project_id=self.project_id, pr_key=pull_request_id),
            request_options=request_options,
        )
        return make_result(map_pull_request, response.json())

    def get_pull_request_comments(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Comment]]:
        """
        To achieve a behavior consistent with GitHub, we filter out:

        1) GitLab's "system notes"
        They are auto-generated comments for events like "Someone resolved all threads".
        They don't exist on GitHub and have little use outside GitLab's UI.

        2) GitLab's review comments
        They correspond to GitHub's review comments, which are not returned by GitHub's
        "list review comments" endpoint, used to to implement `get_pull_request_comments`.
        """
        response = self.get(
            GitLab.merge_request_notes.format(project_id=self.project_id, pr_key=pull_request_id),
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        return make_paginated_result(
            map_comment,
            response,
            raw,
            raw_items=(
                note
                for note in raw
                if (
                    not note["system"]  # Filter out system notes
                    and note.get("position") is None  # Filter out review comments
                )
            ),
        )

    def create_pull_request_comment(
        self,
        pull_request_id: str,
        body: str,
        extensions: list[CoPilotChatExtension] | None = None,
    ) -> ActionResult[Comment]:
        response = self.post(
            GitLab.merge_request_notes.format(project_id=self.project_id, pr_key=pull_request_id),
            data={"body": body},
        )
        return make_result(map_comment, response.json())

    def delete_pull_request_comment(self, pull_request_id: str, comment_id: str) -> None:
        self.delete(
            GitLab.merge_request_note.format(project_id=self.project_id, pr_key=pull_request_id, note_id=comment_id),
        )

    def get_issue_comment_reactions(
        self,
        issue_id: str,
        comment_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[ReactionResult]]:
        response = self.get(
            GitLab.issue_note_awards.format(project_id=self.project_id, issue_id=issue_id, note_id=comment_id),
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        return make_paginated_result(
            map_reaction_result,
            response,
            raw,
            raw_items=(award for award in raw if award["name"] in REACTION_BY_AWARD_NAME),
        )

    def create_issue_comment_reaction(
        self,
        issue_id: str,
        comment_id: str,
        reaction: Reaction,
    ) -> ActionResult[ReactionResult]:
        response = self.post(
            GitLab.issue_note_awards.format(project_id=self.project_id, issue_id=issue_id, note_id=comment_id),
            data={"name": AWARD_NAME_BY_REACTION[reaction]},
        )
        return make_result(map_reaction_result, response.json())

    def delete_issue_comment_reaction(
        self,
        issue_id: str,
        comment_id: str,
        reaction_id: str,
    ) -> None:
        self.delete(
            GitLab.issue_note_award.format(
                project_id=self.project_id, issue_id=issue_id, note_id=comment_id, award_id=reaction_id
            ),
        )

    def get_pull_request_comment_reactions(
        self,
        pull_request_id: str,
        comment_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[ReactionResult]]:
        response = self.get(
            GitLab.merge_request_note_awards.format(
                project_id=self.project_id, pr_key=pull_request_id, note_id=comment_id
            ),
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        return make_paginated_result(
            map_reaction_result,
            response,
            raw,
            raw_items=(award for award in raw if award["name"] in REACTION_BY_AWARD_NAME),
        )

    def create_pull_request_comment_reaction(
        self,
        pull_request_id: str,
        comment_id: str,
        reaction: Reaction,
    ) -> ActionResult[ReactionResult]:
        response = self.post(
            GitLab.merge_request_note_awards.format(
                project_id=self.project_id, pr_key=pull_request_id, note_id=comment_id
            ),
            data={"name": AWARD_NAME_BY_REACTION[reaction]},
        )
        return make_result(map_reaction_result, response.json())

    def delete_pull_request_comment_reaction(self, pull_request_id: str, comment_id: str, reaction_id: str) -> None:
        self.delete(
            GitLab.merge_request_note_award.format(
                project_id=self.project_id, pr_key=pull_request_id, note_id=comment_id, award_id=reaction_id
            ),
        )

    def get_issue_reactions(
        self,
        issue_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[ReactionResult]]:
        response = self.get(
            GitLab.issue_awards.format(project_id=self.project_id, issue_id=issue_id),
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        return make_paginated_result(
            map_reaction_result,
            response,
            raw,
            raw_items=(award for award in raw if award["name"] in REACTION_BY_AWARD_NAME),
        )

    def create_issue_reaction(self, issue_id: str, reaction: Reaction) -> ActionResult[ReactionResult]:
        response = self.post(
            GitLab.issue_awards.format(project_id=self.project_id, issue_id=issue_id),
            data={"name": AWARD_NAME_BY_REACTION[reaction]},
        )
        return make_result(map_reaction_result, response.json())

    def delete_issue_reaction(self, issue_id: str, reaction_id: str) -> None:
        self.delete(
            GitLab.issue_award.format(project_id=self.project_id, issue_id=issue_id, award_id=reaction_id),
        )

    def get_pull_request_reactions(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[ReactionResult]]:
        response = self.get(
            GitLab.merge_request_awards.format(project_id=self.project_id, pr_key=pull_request_id),
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        return make_paginated_result(
            map_reaction_result,
            response,
            raw,
            raw_items=(award for award in raw if award["name"] in REACTION_BY_AWARD_NAME),
        )

    def create_pull_request_reaction(self, pull_request_id: str, reaction: Reaction) -> ActionResult[ReactionResult]:
        response = self.post(
            GitLab.merge_request_awards.format(project_id=self.project_id, pr_key=pull_request_id),
            data={"name": AWARD_NAME_BY_REACTION[reaction]},
        )
        return make_result(map_reaction_result, response.json())

    def delete_pull_request_reaction(self, pull_request_id: str, reaction_id: str) -> None:
        self.delete(
            GitLab.merge_request_award.format(project_id=self.project_id, pr_key=pull_request_id, award_id=reaction_id),
        )

    def get_branch(
        self,
        branch: BranchName,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitRef]:
        response = self.get(
            GitLab.branch.format(project_id=self.project_id, branch=quote(branch, safe="")),
            request_options=request_options,
        )
        return make_result(map_git_ref, response.json())

    def create_branch(self, branch: BranchName, sha: SHA) -> ActionResult[GitRef]:
        response = self.post(
            GitLab.branches.format(project_id=self.project_id),
            data={"branch": branch, "ref": sha},
        )
        return make_result(map_git_ref, response.json())

    def delete_branch(self, branch: BranchName) -> None:
        self.delete(GitLab.branch.format(project_id=self.project_id, branch=quote(branch, safe="")))

    def get_file_url(
        self,
        file_path: str,
        sha: SHA,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> str:
        url = f"{self.web_base_url}/{self.web_repository_path}/-/blob/{sha}/{file_path}"
        if start_line:
            url += f"#L{start_line}"
        if start_line and end_line:
            url += f"-L{end_line}"
        elif end_line:
            url += f"#L{end_line}"
        return url

    def get_commit_url(self, commit_sha: SHA) -> str:
        return f"{self.web_base_url}/{self.web_repository_path}/-/commit/{commit_sha}"

    def get_commits_url(
        self,
        commit_sha: SHA,
        *,
        file_path: str | None = None,
        since: datetime.date | None = None,
        until: datetime.date | None = None,
    ) -> str:
        url = f"{self.web_base_url}/{self.web_repository_path}/-/commits/{commit_sha}"
        if file_path is not None:
            url += f"/{file_path}"
        # GitLab's commits web page names its date filters differently from
        # GitHub's (?since/&until): committed_after / committed_before.
        params: list[str] = []
        if since is not None:
            params.append(f"committed_after={since.strftime('%Y-%m-%d')}")
        if until is not None:
            params.append(f"committed_before={until.strftime('%Y-%m-%d')}")
        if params:
            url += f"?{'&'.join(params)}"
        return url

    def get_pull_request_url(self, pull_request_id: str) -> str:
        return f"{self.web_base_url}/{self.web_repository_path}/-/merge_requests/{pull_request_id}"

    def get_git_remote(self) -> GitRemote:
        return GitRemote(url=f"{self.web_base_url}/{self.web_repository_path}.git", basic_auth_username="oauth2")

    def get_tree(
        self,
        tree_sha: SHA,
        recursive: bool = True,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[GitTree]:
        """List a single page of the repository tree at a given ref.

        GitLab's tree API takes a ref (commit SHA, branch, tag) rather than a
        tree-object SHA.  We treat ``tree_sha`` as a ref so callers can pass a
        commit SHA obtained from ``get_git_commit``.

        GitLab paginates the tree endpoint (default 20 entries, max 100 per
        page), so this returns just one page.  ``meta["next_cursor"]`` carries
        the next page for manual pagination, and ``truncated`` reflects whether
        more pages remain.  Use :meth:`get_full_tree` to fetch every page.
        """
        params: dict[str, str] = {"ref": tree_sha}
        if recursive:
            params["recursive"] = "true"
        response = self.get(
            GitLab.tree.format(project=self.project_id),
            params=params,
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        next_cursor = response.headers.get("X-Next-Page")
        return PaginatedActionResult(
            data=GitTree(
                sha=tree_sha,
                tree=[map_tree_entry(e) for e in raw],
                truncated=bool(next_cursor),
            ),
            type="gitlab",
            raw={"data": raw, "headers": None},
            meta=PaginatedResponseMeta(next_cursor=next_cursor),
        )

    def get_full_tree(
        self,
        tree_sha: SHA,
        recursive: bool = True,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitTree]:
        """List the complete repository tree, walking every page.

        This can be expensive on large repositories since GitLab paginates the
        tree endpoint and we follow ``X-Next-Page`` to exhaustion.  Prefer
        :meth:`get_tree` when manual pagination is acceptable.
        """
        entries: list[TreeEntry] = []
        raw_entries: list[dict[str, Any]] = []
        pagination: PaginationParams = {"per_page": 100, "cursor": "1"}
        while True:
            page = self.get_tree(
                tree_sha,
                recursive=recursive,
                pagination=pagination,
                request_options=request_options,
            )
            entries.extend(page["data"]["tree"])
            raw_entries.extend(page["raw"]["data"])

            next_cursor = page["meta"]["next_cursor"]
            if not next_cursor:
                break
            pagination = {"per_page": 100, "cursor": next_cursor}

        return ActionResult(
            data=GitTree(sha=tree_sha, tree=entries, truncated=False),
            type="gitlab",
            raw={"data": raw_entries, "headers": None},
            meta={},
        )

    def get_git_commit(
        self,
        sha: SHA,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitCommitObject]:
        """Get a commit as a git object.

        GitLab's commit endpoint does not expose the tree-object SHA.  We set
        ``tree.sha`` to the commit SHA so that downstream code can pass it to
        ``get_tree`` (which accepts any ref).
        """
        response = self.get(
            GitLab.commit.format(project=self.project_id, sha=sha),
            request_options=request_options,
        )
        return make_result(map_git_commit_object, response.json())

    def get_file_content(
        self,
        path: str,
        ref: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[FileContent]:
        response = self.get(
            GitLab.file.format(project=self.project_id, path=quote(path, safe="")),
            params={"ref": ref},
            request_options=request_options,
        )
        return make_result(map_file_content, response.json())

    def get_readme(
        self,
        ref: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[FileContent]:
        iter_kwargs: dict[str, Any] = {}
        if pagination is not None:
            if "per_page" in pagination:
                iter_kwargs["per_page"] = pagination["per_page"]
            if "cursor" in pagination:
                iter_kwargs["cursor"] = pagination["cursor"]

        for page in iter_all_pages(
            lambda p: self.get_directory_contents("/", ref, p, request_options),
            **iter_kwargs,
        ):
            for entry in page["data"]:
                if entry["type"] == "file" and entry["path"].lower() in VALID_README_FILES:
                    return self.get_file_content(entry["path"], ref=ref, request_options=request_options)
        raise ReadmeNotFound()

    def get_pull_request_template(
        self,
        ref: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> Iterator[ActionResult[FileContent]]:
        # The official endpoint (GET /projects/:id/templates/merge_requests to list, then GET
        # /projects/:id/templates/merge_requests/:name to fetch each) is cleaner and is GitLab's blessed path, but
        # it has two notable differences from the current behavior:
        #
        # 1. No ref support — the templates API always reads from the default branch, so the ref parameter on the
        # action would become advisory/ignored on GitLab.
        # 2. Response shape — it returns {name, content} only (no path, sha, size), so we'd need to synthesize a
        # FileContent (e.g. set path to .gitlab/merge_request_templates/{name}.md) or accept losing some fields.
        #
        # It's also still N+1 (1 list call + 1 per template), same order as today.
        iter_kwargs: dict[str, Any] = {}
        if pagination is not None:
            if "per_page" in pagination:
                iter_kwargs["per_page"] = pagination["per_page"]
            if "cursor" in pagination:
                iter_kwargs["cursor"] = pagination["cursor"]

        try:
            pages = iter_all_pages(
                lambda p: self.get_directory_contents(PULL_REQUEST_TEMPLATE_DIR, ref, p, request_options),
                **iter_kwargs,
            )
            for page in pages:
                for entry in page["data"]:
                    if entry["type"] == "file" and entry["path"].lower().endswith(".md"):
                        yield self.get_file_content(entry["path"], ref=ref, request_options=request_options)
        except SCMCodedError as e:
            if e.code in ("resource_not_found", "path_is_not_directory"):
                return
            raise

    def get_directory_contents(
        self,
        path: str,
        ref: str | None = None,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[FileContent]]:
        params: dict[str, str] = {"path": path}
        if ref:
            params["ref"] = ref
        try:
            response = self.get(
                GitLab.tree.format(project=self.project_id),
                params=params,
                pagination=pagination,
                request_options=request_options,
            )
        except SCMCodedError as e:
            # GitLab returns 404 "not treeish" when the path resolves to a file.
            if e.code == "resource_not_found" and e.detail and "not treeish" in e.detail:
                raise PathIsNotDirectory(detail=path) from e
            raise
        return make_paginated_result(map_tree_entry_to_file_content, response, response.json())

    def get_commit(
        self,
        sha: SHA,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[CommitWithChanges]:
        response = self.get(
            GitLab.commit.format(project=self.project_id, sha=sha),
            request_options=request_options,
        )
        return make_result(map_commit_with_changes, response.json())

    def get_commit_changes(
        self,
        sha: SHA,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[CommitFile]]:
        response = self.get(
            GitLab.diff.format(project=self.project_id, sha=sha),
            pagination=pagination,
            request_options=request_options,
        )
        return make_paginated_result(map_commit_diff, response, response.json())

    def get_commits(
        self,
        ref: str | None = None,
        pagination: PaginationParams | None = None,
        since: datetime.datetime | None = None,
        until: datetime.datetime | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Commit]]:
        params: dict[str, str] = {"with_stats": "true"}
        if ref:
            params["ref_name"] = ref
        if since:
            params["since"] = since.isoformat()
        if until:
            params["until"] = until.isoformat()
        response = self.get(
            GitLab.commits.format(project=self.project_id),
            params=params,
            pagination=pagination,
            request_options=request_options,
        )
        return make_paginated_result(map_commit, response, response.json())

    def get_commits_by_path(
        self,
        path: str,
        ref: str | None = None,
        pagination: PaginationParams | None = None,
        since: datetime.datetime | None = None,
        until: datetime.datetime | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Commit]]:
        params: dict[str, str] = {"path": path, "with_stats": "true"}
        if ref:
            params["ref_name"] = ref
        if since:
            params["since"] = since.isoformat()
        if until:
            params["until"] = until.isoformat()
        response = self.get(
            GitLab.commits.format(project=self.project_id),
            params=params,
            pagination=pagination,
            request_options=request_options,
        )
        return make_paginated_result(map_commit, response, response.json())

    def compare_commits(
        self,
        start_sha: SHA,
        end_sha: SHA,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
        *,
        include_behind: bool = False,
        include_diff: bool = True,
    ) -> PaginatedActionResult[CommitComparison]:
        """Compare two commits against their merge base.

        GitLab's compare response carries no ahead/behind counts, so both are
        derived from the length of the returned commit list. ``include_behind``
        buys the behind count with a second, reversed compare: with GitLab's
        default merge-base semantics, ``compare(from=end, to=start)`` returns
        exactly the commits reachable from ``start_sha`` but not from the merge
        base. It is opt-in because most callers only want the diff and would
        otherwise pay double.

        The reverse call is deliberately unpaginated: ``behind_by`` is a count
        over the whole range, and slicing it to the caller's page would
        under-report it. ``ahead_by`` has no such protection — it counts
        whatever page of ``commits`` GitLab returned — so ``include_behind``
        combined with ``pagination`` would hand back two numbers measured
        against different bases, and a wide divergence read a page at a time
        would look like a clean fast-forward. That combination raises
        ``resource_bad_request`` rather than answering wrongly.

        Both counts still saturate on a large divergence: GitLab's compare
        response caps its ``commits`` array, and ``compare_timeout`` in the
        response (currently unmapped) marks a comparison that gave up early.
        Callers that must distinguish "not behind" from "too far behind to
        count" cannot do so from this response alone.

        ``include_diff`` is a no-op: GitLab returns the diff in the same response.
        """
        if include_behind and pagination is not None:
            raise ResourceBadRequest(
                detail="'include_behind' cannot be combined with 'pagination': 'ahead_by' would count one page "
                "while 'behind_by' counts the whole range.",
            )
        response = self.get(
            GitLab.compare.format(project=self.project_id),
            params={"from": start_sha, "to": end_sha},
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        behind_by = None
        if include_behind:
            behind_by = self._count_commits_behind(start_sha, end_sha, request_options)
        return make_paginated_result_single(
            lambda r: map_commit_comparison(r, behind_by=behind_by),
            response,
            raw,
        )

    def _count_commits_behind(
        self,
        start_sha: SHA,
        end_sha: SHA,
        request_options: RequestOptions | None,
    ) -> int:
        response = self.get(
            GitLab.compare.format(project=self.project_id),
            params={"from": end_sha, "to": start_sha},
            request_options=request_options,
        )
        return len(response.json().get("commits") or [])

    def create_commit(
        self,
        branch: BranchName,
        parent_sha: SHA,
        message: str,
        actions: list[ChmodCommitAction | DeleteCommitAction | MoveCommitAction | WriteCommitAction],
        force: bool = False,
        create_branch: bool = False,
        author: CommitAuthorParam | None = None,
        *,
        expected_head_sha: SHA | None = None,
    ) -> ActionResult[Commit]:
        """Commit ``actions`` onto ``branch``. See :func:`scm.actions.create_commit`.

        ``expected_head_sha`` is **not atomic here**: GitLab offers no
        compare-and-swap anywhere on this path (the commits API takes no
        expected parent, the branches API has no update endpoint, and GraphQL's
        ``commitCreate`` matches the REST API). The strongest available check is
        therefore check-then-act — read the head, write, then verify the created
        commit's parents. A push landing inside that window wins, and
        ``stale_branch_head`` is raised *after* the commit exists.
        """
        if expected_head_sha is not None:
            if create_branch:
                raise ResourceBadRequest(
                    detail="'expected_head_sha' cannot be combined with 'create_branch': the branch has no head yet.",
                )
            if force:
                raise ResourceBadRequest(
                    detail="'expected_head_sha' cannot be combined with 'force': a forced update overwrites the "
                    "head unconditionally and cannot honor the lease.",
                )
            self._assert_branch_head(branch, expected_head_sha)

        data: dict[str, Any] = {
            "branch": branch,
            "commit_message": message,
            "force": force,
            "actions": [map_commit_action(a) for a in actions],
        }
        if create_branch:
            data["start_sha"] = parent_sha
        if author is not None:
            data["author_name"] = author["name"]
            data["author_email"] = author["email"]
        response = self.post(
            GitLab.commits.format(project=self.project_id),
            data=data,
        )
        raw = response.json()
        if expected_head_sha is not None:
            # Absent parents fail closed: an unverifiable write is reported as a
            # lost lease rather than silently accepted.
            parent_ids = raw.get("parent_ids") or []
            if expected_head_sha not in parent_ids:
                raise StaleBranchHead(
                    detail=(
                        f"Commit {raw.get('id')} on branch '{branch}' has parents {parent_ids}, "
                        f"expected {expected_head_sha}. The commit was created and the branch has moved."
                    ),
                )
        return make_result(map_commit, raw)

    def _assert_branch_head(self, branch: BranchName, expected_head_sha: SHA) -> None:
        head_sha = self.get_branch(branch)["data"]["sha"]
        if head_sha != expected_head_sha:
            raise StaleBranchHead(
                detail=f"Branch '{branch}' is at {head_sha}, expected {expected_head_sha}.",
            )

    def get_pull_request_files(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[PullRequestFile]]:
        response = self.get(
            GitLab.pr_diffs.format(project=self.project_id, pr_key=pull_request_id),
            pagination=pagination,
            request_options=request_options,
        )
        return make_paginated_result(map_pull_request_file, response, response.json())

    def get_pull_request_commits(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[PullRequestCommit]]:
        response = self.get(
            GitLab.merge_request_commits.format(project_id=self.project_id, pr_key=pull_request_id),
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        return make_paginated_result(map_pull_request_commit, response, raw, raw_items=reversed(raw))

    def get_pull_request_diff(
        self,
        pull_request_id: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[str]:
        response = self.get(
            GitLab.pr_raw_diffs.format(project=self.project_id, pr_key=pull_request_id),
            request_options=request_options,
        )
        return ActionResult(
            data=response.text,
            type="gitlab",
            raw={"data": response.text, "headers": None},
            meta={},
        )

    def get_pull_requests(
        self,
        state: PullRequestState | None = "open",
        # 'head' is GitHub-shaped (optional ``owner:`` prefix, optional
        # ``refs/heads/`` ref prefix). We map it to GitLab's ``source_branch``
        # filter so a single open-MR-for-this-branch lookup stays a server-side,
        # single-result query rather than a fetch-all-and-filter.
        head: BranchName | None = None,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[PullRequest]]:
        raw = []
        gitlab_states: list[str] | list[None]
        if state:
            gitlab_states = PULL_REQUEST_STATE_RETRIEVE_MAP[state]
        else:
            gitlab_states = [None]
        for gitlab_state in gitlab_states:
            params: dict[str, str] = {}
            if gitlab_state:
                params["state"] = gitlab_state
            if head:
                params["source_branch"] = _head_to_source_branch(head)
            response = self.get(
                GitLab.merge_requests.format(project_id=self.project_id),
                params=params,
                pagination=pagination,
                request_options=request_options,
            )
            raw.extend(response.json())
        return make_paginated_result(map_pull_request, response, raw)

    def create_pull_request(
        self,
        title: str,
        body: str,
        head: str,
        base: str,
    ) -> ActionResult[PullRequest]:
        data = {
            "title": title,
            "description": body,
            "source_branch": head,
            "target_branch": base,
        }
        response = self.post(
            GitLab.merge_requests.format(project_id=self.project_id),
            data=data,
        )
        return make_result(map_pull_request, response.json())

    def create_pull_request_draft(
        self,
        title: str,
        body: str,
        head: str,
        base: str,
    ) -> ActionResult[PullRequest]:
        # GitLab has no draft flag on the create-MR endpoint. The documented
        # mechanism is a "Draft:" (or "[Draft]" / "(Draft)") title prefix.
        # See https://docs.gitlab.com/user/project/merge_requests/drafts/.
        return self.create_pull_request(
            title=_with_draft_prefix(title),
            body=body,
            head=head,
            base=base,
        )

    def update_pull_request(
        self,
        pull_request_id: str,
        title: str | None = None,
        body: str | None = None,
        state: PullRequestState | None = None,
        base: str | None = None,
    ) -> ActionResult[PullRequest]:
        data = {}
        if title is not None:
            data["title"] = title
        if body is not None:
            data["description"] = body
        if state is not None:
            data["state_event"] = PULL_REQUEST_STATE_UPDATE_MAP[state]
        if base is not None:
            data["target_branch"] = base
        response = self.put(
            GitLab.merge_request.format(project_id=self.project_id, pr_key=pull_request_id),
            data=data,
        )
        return make_result(map_pull_request, response.json())

    def _fetch_mr_versions(self, pull_request_id: str) -> list[dict[str, Any]]:
        return self.get(
            GitLab.merge_request_versions.format(project_id=self.project_id, pr_key=pull_request_id),
        ).json()

    def _post_review_discussion(
        self,
        pull_request_id: str,
        body: str,
        path: str,
        versions: list[dict[str, Any]],
        *,
        position_type: str = "text",
        line: DiffLine | None = None,
        start_line: DiffLine | None = None,
    ) -> dict[str, Any]:
        position: dict[str, Any] = {
            "position_type": position_type,
            "base_sha": versions[0]["base_commit_sha"],
            "head_sha": versions[0]["head_commit_sha"],
            "start_sha": versions[0]["start_commit_sha"],
            "new_path": path,
            "old_path": path,
        }

        # GitLab derives a diff note's line_code from the position's line
        # numbers, using the GitLab-native keys old_line (base) / new_line
        # (head). An added line carries only new_line, a removed line only
        # old_line, and an unchanged/context line carries BOTH — otherwise the
        # API rejects the note with "line_code can't be blank". A DiffLine
        # already encodes exactly which sides are present, so we emit whichever
        # of base/head are set.
        def _position_lines(diff_line: DiffLine) -> dict[str, Any]:
            pos: dict[str, Any] = {}
            base = diff_line.get("base")
            head = diff_line.get("head")
            if base is not None:
                pos["old_line"] = base
            if head is not None:
                pos["new_line"] = head
            return pos

        if line is not None:
            position.update(_position_lines(line))

        if start_line is not None and line is not None:

            def _endpoint(diff_line: DiffLine) -> dict[str, Any]:
                endpoint = _position_lines(diff_line)
                # A context line (both sides set) is not "added by this commit",
                # so its range endpoint is typed "old"; a head-only (added) line
                # is "new".
                is_context = diff_line.get("base") is not None and diff_line.get("head") is not None
                endpoint["type"] = "new" if (diff_line.get("head") is not None and not is_context) else "old"
                return endpoint

            position["line_range"] = {
                "start": _endpoint(start_line),
                "end": _endpoint(line),
            }
        return self.post(
            GitLab.merge_request_discussions.format(project_id=self.project_id, pr_key=pull_request_id),
            data={"body": body, "position": position},
        ).json()

    def create_review_comment_file(
        self,
        pull_request_id: str,
        commit_id: SHA,
        body: str,
        path: str,
        side: ReviewSide,
    ) -> ActionResult[ReviewComment]:
        """
        GitLab's "notes" are similar to GitHub's "comments".
        Additionally, each note belongs to a "discussion".

        On GitLab, one replies to a discussion. On GitHub, one replies to a comment.

        To allow replying to review comments in a consistent way across providers,
        we build a comment ID made of the GitLab's discussion ID and comment ID.
        It can be passed to `create_review_comment_reply`, and uniquely identifies a note.
        """
        raw = self._post_review_discussion(
            pull_request_id,
            body,
            path,
            self._fetch_mr_versions(pull_request_id),
            position_type="file",
        )
        return make_result(
            map_review_comment(raw["id"]),
            raw,
            raw_item=raw["notes"][0],
        )

    def create_review_comment(
        self,
        pull_request_id: str,
        commit_id: SHA,
        body: str,
        path: str,
        line: DiffLine,
        start_line: DiffLine | None = None,
    ) -> ActionResult[ReviewComment]:
        """Leave an inline review comment on a diff line (or span of lines)."""
        raw = self._post_review_discussion(
            pull_request_id,
            body,
            path,
            self._fetch_mr_versions(pull_request_id),
            line=line,
            start_line=start_line,
        )
        return make_result(
            map_review_comment(raw["id"]),
            raw,
            raw_item=raw["notes"][0],
        )

    def create_review_comment_reply(
        self,
        pull_request_id: str,
        body: str,
        comment_id: str,
    ) -> ActionResult[ReviewComment]:
        """
        The comment_id must have the format returned by `create_review_comment_file`.
        The newly created comment's ID will have the same format.
        """
        discussion_id = comment_id.split(":")[0]
        response = self.post(
            GitLab.merge_request_discussion_notes.format(
                project_id=self.project_id, pr_key=pull_request_id, discussion_id=discussion_id
            ),
            data={"body": body},
        )
        raw = response.json()
        return make_result(
            map_review_comment(discussion_id),
            raw,
        )

    def update_review_comment(
        self,
        pull_request_id: str,
        comment_id: str,
        body: str,
    ) -> ActionResult[ReviewComment]:
        discussion_id, note_id = comment_id.split(":")
        response = self.put(
            GitLab.merge_request_discussion_note.format(
                project_id=self.project_id,
                pr_key=pull_request_id,
                discussion_id=discussion_id,
                note_id=note_id,
            ),
            data={"body": body},
        )
        raw = response.json()
        return make_result(
            map_review_comment(discussion_id),
            raw,
        )

    def create_review(
        self,
        pull_request_id: str,
        commit_sha: SHA,
        event: ReviewEvent,
        comments: list[ReviewCommentInput],
        body: str | None = None,
    ) -> ActionResult[Review]:
        """Create a review on a GitLab merge request.

        Unlike GitHub's atomic review API, GitLab has no single endpoint that
        bundles inline comments with an approval action.  This method emulates
        that by creating each inline comment as a separate MR discussion and,
        when *event* is ``"approve"``, calling the MR approve endpoint.  The
        operation is therefore **not atomic**: individual API calls may succeed
        independently.
        """
        versions = self._fetch_mr_versions(pull_request_id)

        def _create_review_comment(comment: ReviewCommentInput) -> str:
            raw = self._post_review_discussion(
                pull_request_id,
                comment["body"],
                comment["path"],
                versions,
                line=comment.get("line"),
                start_line=comment.get("start_line"),
            )
            return raw["id"]

        def _create_review_body() -> None:
            self.post(
                GitLab.merge_request_notes.format(project_id=self.project_id, pr_key=pull_request_id),
                data={"body": body},
            )

        def _approve_pull_request() -> None:
            self.post(
                GitLab.merge_request_approve.format(project_id=self.project_id, pr_key=pull_request_id),
                data={"sha": commit_sha},
            )

        discussion_ids: list[str | None] = [None] * len(comments)
        with ThreadPoolExecutor() as executor:
            comment_futures = {
                executor.submit(_create_review_comment, comment): idx for idx, comment in enumerate(comments)
            }
            action_futures: list[Future[None]] = []
            if body is not None:
                action_futures.append(executor.submit(_create_review_body))
            if event == "approve":
                action_futures.append(executor.submit(_approve_pull_request))

            for comment_future in as_completed(comment_futures):
                idx = comment_futures[comment_future]
                discussion_ids[idx] = comment_future.result()

            for action_future in action_futures:
                action_future.result()

        return ActionResult[Review](
            data=Review(
                id="unset",
                html_url=f"{self.web_base_url}/{self.web_repository_path}/-/merge_requests/{pull_request_id}",
            ),
            type="gitlab",
            raw={"data": {}, "headers": None},
            meta={},
        )

    def download_archive(
        self,
        ref: str,
        archive_format: ArchiveFormat = "tarball",
        request_options: RequestOptions | None = None,
    ) -> requests.Response:
        return self.get(
            GitLab.archive.format(project=self.project_id, format=GITLAB_ARCHIVE_FORMAT_MAP[archive_format]),
            params={"sha": ref},
            request_options=request_options,
        )

    def create_check_run(
        self,
        name: str,
        head_sha: SHA,
        status: BuildStatus | None = None,
        conclusion: BuildConclusion | None = None,
        external_id: str | None = None,
        started_at: str | None = None,
        completed_at: str | None = None,
        output: CheckRunOutput | None = None,
    ) -> ActionResult[CheckRun]:
        """Create a commit status on GitLab, mapped to a check run.

        GitLab's commit status API is simpler than GitHub's checks API:
        ``external_id``, ``started_at``, and ``completed_at`` are not
        accepted by the endpoint and are ignored. ``output.text`` (annotations)
        and Markdown-formatted summaries are likewise unsupported; only the
        title is forwarded as the status ``description`` (truncated to 255
        chars).

        Raises ``invalid_check_run_state_transition`` if GitLab's state machine
        rejects the (state, prior-state) combination — e.g. transitioning to
        ``skipped`` from ``running``.
        """
        data: dict[str, Any] = {
            "name": name,
            "state": _gitlab_state_for(status, conclusion),
        }
        description = _description_from_output(output)
        if description is not None:
            data["description"] = description
        response = self._post_check_run(head_sha, data)
        return make_result(_make_map_check_run(self, head_sha, name), response.json())

    def get_check_run(
        self,
        check_run_id: ResourceId,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[CheckRun]:
        """Get the latest commit status matching the given check run id.

        ``check_run_id`` is the ``"{sha}:{name}"`` value returned by
        ``create_check_run``. GitLab records every state transition as a
        separate row; this returns the most recent row for that ``(sha, name)``
        pair.
        """
        sha, name = _split_check_run_id(check_run_id)
        response = self.get(
            GitLab.commit_statuses.format(project=self.project_id, sha=sha),
            params={"name": name},
            request_options=request_options,
        )
        raw = response.json()
        latest = _latest_status(raw, name)
        if latest is None:
            raise ResourceNotFound(detail=f"No commit status named {name!r} on {sha}.")
        return make_result(_make_map_check_run(self, sha, name), raw, raw_item=latest)

    def update_check_run(
        self,
        check_run_id: ResourceId,
        status: BuildStatus | None = None,
        conclusion: BuildConclusion | None = None,
        output: CheckRunOutput | None = None,
    ) -> ActionResult[CheckRun]:
        """Append a new commit status row for the given check run id.

        GitLab's commit status API has no PATCH endpoint; an "update" is
        another POST with the same ``name`` on the same ``sha``, which
        appends a new transition row that becomes the latest state. The
        returned check run id is unchanged.

        Unlike GitHub, GitLab requires every POST to be a *state transition*:
        the API rejects same-state POSTs, so output cannot be updated without
        also changing state. Callers must therefore pass ``status`` or
        ``conclusion``; if both are omitted, ``resource_bad_request`` is
        raised.

        Raises ``invalid_check_run_state_transition`` if GitLab's state machine
        rejects the requested transition (e.g. ``skipped`` from ``running``).
        """
        sha, name = _split_check_run_id(check_run_id)
        if status is None and conclusion is None:
            raise ResourceBadRequest(
                detail="GitLab does not support output-only updates; pass 'status' or 'conclusion'.",
            )
        data: dict[str, Any] = {"name": name, "state": _gitlab_state_for(status, conclusion)}
        description = _description_from_output(output)
        if description is not None:
            data["description"] = description
        response = self._post_check_run(sha, data)
        return make_result(_make_map_check_run(self, sha, name), response.json())

    def _post_check_run(self, sha: SHA, data: dict[str, Any]) -> requests.Response:
        """POST a commit status, translating GitLab state-machine errors.

        GitLab rejects illegal state transitions (e.g. ``skipped`` from
        ``running``, or any same-state no-op) with a 400 whose body matches
        ``Cannot transition status``. We re-raise these as
        ``invalid_check_run_state_transition`` so callers can branch on a
        typed code instead of substring-matching error text.
        """
        try:
            return self.post(GitLab.statuses.format(project=self.project_id, sha=sha), data=data)
        except SCMCodedError as e:
            if e.detail and "Cannot transition status" in e.detail:
                raise InvalidCheckRunStateTransition(detail=e.detail) from e
            raise

    def resolve_review_thread(self, pull_request_id: str, thread_id: str) -> None:
        self.put(
            GitLab.merge_request_discussion.format(
                project_id=self.project_id, pr_key=pull_request_id, discussion_id=thread_id
            ),
            data={"resolved": True},
        )

    def collapse_pull_request_comment(
        self,
        pull_request_id: str,
        thread_id: str,
        comment_node_id: str,
        reason: str = "OUTDATED",
    ) -> None:
        self.resolve_review_thread(pull_request_id, thread_id)

    def update_and_collapse_pull_request_comment(
        self,
        pull_request_id: str,
        thread_id: str,
        comment_id: str,
        comment_node_id: str,
        body: str,
        reason: str = "OUTDATED",
    ) -> ActionResult[ReviewComment]:
        result = self.update_review_comment(pull_request_id, comment_id, body)
        self.collapse_pull_request_comment(pull_request_id, thread_id, comment_node_id, reason)
        return result

    def get_pull_request_review_threads(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
        *,
        include_reactions: bool = False,
    ) -> PaginatedActionResult[list[ReviewThread]]:
        """List merge request review threads (GitLab discussions with a diff position).

        GitLab returns discussions inline — non-positioned discussions are ordinary
        MR comments and are filtered out here. When ``include_reactions`` is True,
        reactions are fetched per note via award-emoji (up to
        ``GITLAB_MAX_INCLUDE_REACTIONS_FETCHES`` reactions per call).
        """
        response = self.get(
            GitLab.merge_request_discussions.format(project_id=self.project_id, pr_key=pull_request_id),
            pagination=pagination,
            request_options=request_options,
        )
        raw = response.json()
        result = make_paginated_result(
            map_review_thread,
            response,
            raw,
            raw_items=(d for d in raw if _is_review_thread_discussion(d)),
        )
        if include_reactions:
            self._attach_reactions_to_review_threads(pull_request_id, result["data"])
        return result

    def _attach_reactions_to_review_threads(
        self,
        pull_request_id: str,
        threads: list[ReviewThread],
        *,
        max_fetches: int = GITLAB_MAX_INCLUDE_REACTIONS_FETCHES,
    ) -> None:
        remaining = max_fetches
        for thread in threads:
            for comment in thread["comments"]:
                if remaining <= 0:
                    return

                _, _, note_id = comment["id"].partition(":")
                page = self.get_pull_request_comment_reactions(pull_request_id, note_id)
                if page["data"]:
                    comment["reactions"] = list(page["data"])
                remaining -= 1

    def get_thread_id_from_review_comment_unique_id(
        self, pull_request_id: str, review_comment_unique_id: str
    ) -> str | None:
        discussion_id, _, _ = review_comment_unique_id.partition(":")
        return discussion_id or None


def make_paginated_result[T](
    map_item: Callable[[dict[str, Any]], T],
    response: requests.Response,
    raw: Any,
    *,
    raw_items: Iterable[dict[str, Any]] | None = None,
) -> PaginatedActionResult[list[T]]:
    if raw_items is None:
        assert isinstance(raw, list)
        raw_items = raw

    next_cursor = response.headers.get("X-Next-Page")

    return PaginatedActionResult(
        data=[map_item(item) for item in raw_items],
        type="gitlab",
        raw={"data": raw, "headers": None},
        meta=PaginatedResponseMeta(next_cursor=next_cursor),
    )


def make_paginated_result_single[T](
    map_item: Callable[[dict[str, Any]], T],
    response: requests.Response,
    raw: Any,
) -> PaginatedActionResult[T]:
    next_cursor = response.headers.get("X-Next-Page")
    return PaginatedActionResult(
        data=map_item(raw),
        type="gitlab",
        raw={"data": raw, "headers": None},
        meta=PaginatedResponseMeta(next_cursor=next_cursor),
    )


def make_result[T](
    map_item: Callable[[dict[str, Any]], T],
    raw: Any,
    *,
    raw_item: dict[str, Any] | None = None,
) -> ActionResult[T]:
    if raw_item is None:
        assert isinstance(raw, dict)
        raw_item = raw
    return ActionResult(
        data=map_item(raw_item),
        type="gitlab",
        raw={"data": raw, "headers": None},
        meta={},
    )


def map_author(raw: dict[str, Any]) -> Author:
    return Author(
        id=str(raw["id"]),
        username=raw["username"],
    )


def map_comment(raw: dict[str, Any]) -> Comment:
    return Comment(
        id=str(raw["id"]),
        body=raw["body"],
        author=map_author(raw["author"]),
        created_at=raw.get("created_at"),
        # GitLab has no author-association concept, and award-emoji reactions are
        # not surfaced inline on notes — mirroring map_review_thread_comment.
        author_association=None,
    )


def map_commit_action(
    action: ChmodCommitAction | DeleteCommitAction | MoveCommitAction | WriteCommitAction,
) -> dict[str, Any]:
    if isinstance(action, ChmodCommitAction):
        return {
            "action": "chmod",
            "file_path": action.filename,
            "execute_filemode": action.executable,
        }
    if isinstance(action, DeleteCommitAction):
        return {
            "action": "delete",
            "file_path": action.filename,
        }
    if isinstance(action, MoveCommitAction):
        return {
            "action": "move",
            "file_path": action.new_filename,
            "previous_path": action.old_filename,
        }
    return {
        "action": action.action,
        "file_path": action.filename,
        "content": action.content,
        "encoding": GITLAB_ENCODING_MAP[action.encoding],
    }


def map_commit_comparison(raw: dict[str, Any], *, behind_by: int | None = None) -> CommitComparison:
    """Map a GitLab compare response. ``behind_by`` comes from a separate call, so it is passed in."""
    mapped = CommitComparison(
        ahead_by=len(raw.get("commits", [])),
        commits=[map_commit(c) for c in raw.get("commits", [])],
        diff=[map_commit_diff(d) for d in raw.get("diffs", [])],
    )
    if behind_by is not None:
        mapped["behind_by"] = behind_by
    return mapped


def map_commit(raw: dict[str, Any]) -> Commit:
    stats = raw.get("stats") or {}
    return Commit(
        id=str(raw["id"]),
        message=raw["message"],
        author=CommitAuthor(
            name=raw["author_name"],
            email=raw["author_email"],
            date=datetime.datetime.fromisoformat(raw["created_at"]),
        ),
        additions=stats.get("additions"),
        deletions=stats.get("deletions"),
    )


def map_commit_with_changes(raw: dict[str, Any]) -> CommitWithChanges:
    stats = raw.get("stats") or {}
    return CommitWithChanges(
        id=str(raw["id"]),
        message=raw["message"],
        author=CommitAuthor(
            name=raw["author_name"],
            email=raw["author_email"],
            date=datetime.datetime.fromisoformat(raw["created_at"]),
        ),
        files=None,
        additions=stats.get("additions"),
        deletions=stats.get("deletions"),
    )


def map_file_content(raw: dict[str, Any]) -> FileContent:
    return FileContent(
        path=raw["file_path"],
        sha=raw["blob_id"],
        content=raw["content"],
        encoding=raw["encoding"],
        size=raw["size"],
        type="file",
    )


_GITLAB_TREE_ENTRY_TYPES: dict[str, FileContentType] = {
    "blob": "file",
    "tree": "directory",
    "commit": "submodule",
}


def map_tree_entry_to_file_content(raw: dict[str, Any]) -> FileContent:
    return FileContent(
        path=raw["path"],
        sha=raw["id"],
        content="",
        encoding="",
        size=0,
        type=_GITLAB_TREE_ENTRY_TYPES.get(raw["type"], "file"),
    )


def map_git_ref(raw: dict[str, Any]) -> GitRef:
    return GitRef(ref=raw["name"], sha=raw["commit"]["id"])


# Prefixes GitLab recognizes as marking a merge request as draft.
# Reference: https://docs.gitlab.com/user/project/merge_requests/drafts/
_DRAFT_TITLE_PREFIXES = ("draft:", "[draft]", "(draft)")


def _head_to_source_branch(head: str) -> str:
    """Normalize a GitHub-style ``head`` filter to a GitLab ``source_branch``.

    Callers pass ``head`` in GitHub's shape — an optional ``owner:`` prefix and
    sometimes a ``refs/heads/`` ref prefix (e.g. ``"acme:refs/heads/feature"``).
    GitLab's ``source_branch`` query filter wants the bare branch name.
    """
    branch = head.split(":", 1)[-1]
    return branch.removeprefix("refs/heads/")


def _with_draft_prefix(title: str) -> str:
    if title.lstrip().lower().startswith(_DRAFT_TITLE_PREFIXES):
        return title
    return f"Draft: {title}"


def map_pull_request(raw: dict[str, Any]) -> PullRequest:
    diff_refs = raw.get("diff_refs") or {}
    base_sha = diff_refs.get("start_sha") or diff_refs.get("base_sha")
    return PullRequest(
        internal_id=str(raw["id"]),
        id=str(raw["iid"]),
        title=raw["title"],
        body=raw["description"] or None,
        state="open" if raw["state"] == "opened" else "closed",
        base=PullRequestBranch(ref=raw["target_branch"], sha=base_sha),
        head=PullRequestBranch(
            ref=raw["source_branch"],
            sha=raw["sha"],
        ),
        merged=raw["merged_at"] is not None,
        html_url=raw["web_url"],
        author=map_author(raw["author"]),
    )


def map_issue(raw: dict[str, Any]) -> Issue:
    return Issue(
        id=str(raw["iid"]),
        title=raw["title"],
        body=raw.get("description") or None,
        state="open" if raw["state"] == "opened" else "closed",
        html_url=raw["web_url"],
    )


def map_pull_request_commit(raw: dict[str, Any]) -> PullRequestCommit:
    return PullRequestCommit(
        sha=raw["id"],
        message=raw["message"],
        author=CommitAuthor(
            name=raw["author_name"],
            email=raw["author_email"],
            date=datetime.datetime.fromisoformat(raw["authored_date"]),
        ),
    )


def map_commit_diff(raw: dict[str, Any]) -> CommitFile:
    status: FileStatus
    if raw.get("new_file"):
        status = "added"
    elif raw.get("deleted_file"):
        status = "removed"
    elif raw.get("renamed_file"):
        status = "renamed"
    else:
        status = "modified"
    old_path = raw.get("old_path")
    new_path = raw.get("new_path") or old_path or ""
    additions, deletions = _count_unified_diff_lines(raw.get("diff"))
    return CommitFile(
        filename=new_path,
        status=status,
        patch=raw.get("diff"),
        additions=additions,
        deletions=deletions,
        previous_filename=old_path if raw.get("renamed_file") else None,
    )


def _count_unified_diff_lines(patch: str | None) -> tuple[int, int]:
    """Count added/removed lines in a unified diff patch.

    GitLab's diff API does not provide per-file additions/deletions counts, so we
    derive them from the patch the same way we derive the total ``changes`` count.
    Returns ``(additions, deletions)``.
    """
    if not patch:
        return (0, 0)

    additions = 0
    deletions = 0
    in_hunk = False
    for line in patch.splitlines():
        if line.startswith("@@"):
            in_hunk = True
            continue
        if not in_hunk and line.startswith(("+++ ", "--- ")):
            # Skip file headers only before the first hunk
            continue
        if line.startswith("+"):
            additions += 1
        elif line.startswith("-"):
            deletions += 1
    return (additions, deletions)


def _count_unified_diff_changes(patch: str | None) -> int:
    additions, deletions = _count_unified_diff_lines(patch)
    return additions + deletions


def map_pull_request_file(raw: dict[str, Any]) -> PullRequestFile:
    old_path = raw.get("old_path")
    new_path = raw.get("new_path") or old_path or ""
    patch = raw.get("diff")
    filename = (old_path or new_path) if raw.get("deleted_file") else new_path
    previous_filename = old_path if old_path != new_path else None

    status: FileStatus = "modified"
    if raw.get("new_file"):
        status = "added"
    elif raw.get("deleted_file"):
        status = "removed"
    elif raw.get("renamed_file"):
        status = "renamed"

    return PullRequestFile(
        filename=filename,
        previous_filename=previous_filename,
        status=status,
        changes=_count_unified_diff_changes(patch),
        patch=patch,
        sha="",
    )


def map_app_installation(raw: dict[str, Any]) -> AppInstallation:
    permissions = raw.get("permissions", {})
    project_access_level = (permissions.get("project_access") or {}).get("access_level", 0)
    group_access_level = (permissions.get("group_access") or {}).get("access_level", 0)
    access_level = max(project_access_level, group_access_level)
    # Numerical levels are described e.g. in https://docs.gitlab.com/api/access_requests/#approve-an-access-request
    # Roles associated to levels are described in https://docs.gitlab.com/user/permissions/#default-roles
    has_developer_access = access_level >= 30  # Developer
    return AppInstallation(
        has_read_access=access_level >= 15,  # Planner
        has_write_access=has_developer_access,
        has_check_run_write_access=has_developer_access,
    )


def map_repository(raw: dict[str, Any]) -> GitRepository:
    statistics = raw.get("statistics")
    repo_size = statistics.get("repository_size", 0) if statistics else 0
    return GitRepository(
        # Matches the "{netloc}:{project id}" form that `GitLabProvider` reads from `Repository.external_id`.
        external_id=f"{urlparse(raw['web_url']).netloc}:{raw['id']}",
        full_name=raw["path_with_namespace"],
        default_branch=raw["default_branch"],
        clone_url=raw["http_url_to_repo"],
        private=raw["visibility"] != "public",
        # GitLab returns size in bytes. We convert to kB to match GitHub
        size=repo_size // 1000,
        description=raw.get("description"),
        topics=list(raw.get("topics", [])),
    )


def map_label(raw: dict[str, Any]) -> Label:
    color = raw["color"]
    assert isinstance(color, str)
    return Label(
        id=str(raw["id"]),
        name=raw["name"],
        color=color.removeprefix("#"),
        description=raw.get("description"),
    )


def map_reaction_result(raw: dict[str, Any]) -> ReactionResult:
    return ReactionResult(
        id=str(raw["id"]),
        content=REACTION_BY_AWARD_NAME[raw["name"]],
        author=map_author(raw["user"]),
    )


def map_git_commit_object(raw: dict[str, Any]) -> GitCommitObject:
    return GitCommitObject(
        sha=raw["id"],
        # GitLab's commit API does not return a tree-object SHA.  We use the
        # commit SHA so callers can pass it to get_tree (which accepts any ref).
        tree=GitCommitTree(sha=raw["id"]),
        message=raw["message"],
    )


def map_tree_entry(raw: dict[str, Any]) -> TreeEntry:
    return TreeEntry(
        path=raw["path"],
        mode=raw["mode"],
        type=raw["type"],
        sha=raw["id"],
        size=None,
    )


def _split_check_run_id(check_run_id: ResourceId) -> tuple[str, str]:
    """Parse a ``"{sha}:{name}"`` check run id. ``name`` may contain colons."""
    sha, sep, name = check_run_id.partition(":")
    if not sep or not sha or not name:
        raise ResourceBadRequest(detail=f"Expected '<sha>:<name>', got {check_run_id!r}.")
    return sha, name


def _gitlab_state_for(status: BuildStatus | None, conclusion: BuildConclusion | None) -> str:
    if conclusion is not None:
        return GITLAB_BUILD_CONCLUSION_WRITE_MAP[conclusion]
    if status == "completed":
        raise ResourceBadRequest(
            detail="A 'conclusion' is required when 'status' is 'completed'.",
        )
    if status == "running":
        return "running"
    return "pending"


def _description_from_output(output: CheckRunOutput | None) -> str | None:
    """Reduce a check run output to a single description string.

    GitLab commit statuses have no equivalent of GitHub's rich Markdown summary
    or annotations; only the title is forwarded, truncated to GitLab's 255-char
    description limit.
    """
    if output is None:
        return None
    title = output.get("title")
    if not title:
        return None
    return title[:GITLAB_STATUS_DESCRIPTION_MAX_LENGTH]


def _latest_status(raw: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    """Pick the most recent commit status row for ``name``.

    GitLab's API returns rows in reverse-chronological order (latest first), but
    we filter and pick the first match defensively in case ordering changes or
    the caller supplied unfiltered data.
    """
    for entry in raw:
        if entry.get("name") == name:
            return entry
    return None


def _make_map_check_run(provider: "GitLabProvider", sha: SHA, name: str) -> Callable[[dict[str, Any]], CheckRun]:
    def _map(raw: dict[str, Any]) -> CheckRun:
        gitlab_state = raw.get("status", "")
        status, conclusion = GITLAB_STATUS_READ_MAP.get(gitlab_state, ("pending", None))
        target_url = raw.get("target_url")
        return CheckRun(
            id=f"{sha}:{name}",
            name=raw.get("name") or name,
            status=status,
            conclusion=conclusion,
            html_url=target_url or provider.get_commit_url(sha),
        )

    return _map


def _is_review_thread_discussion(discussion: dict[str, Any]) -> bool:
    """A GitLab discussion is a review thread iff its first note has a ``position`` —
    those are inline diff notes. Plain MR comments come back with ``position`` unset."""
    notes = discussion.get("notes") or []
    return bool(notes) and notes[0].get("position") is not None


def map_review_thread_comment(
    raw: dict[str, Any],
    discussion_id: str,
    *,
    thread_head_sha: str | None = None,
) -> ReviewThreadComment:
    """Map a GitLab discussion note to an scm ReviewThreadComment.

    ``id`` and ``unique_id`` use ``{discussion_id}:{note_id}`` so they match
    ``map_review_comment`` and work with ``update_review_comment`` /
    ``get_thread_id_from_review_comment_unique_id``.

    Only the first note in a thread populates ``position.head_sha``; use ``thread_head_sha`` from
    the discussion's first (anchored) note when the note has no SHA of its own.
    """
    composite_id = f"{discussion_id}:{raw['id']}"
    author_raw = raw.get("author") or {}
    if author_raw:
        author: Author | None = Author(id=str(author_raw["id"]), username=author_raw["username"])
    else:
        author = None

    note_head_sha = (raw.get("position") or {}).get("head_sha")
    commit_sha = note_head_sha if note_head_sha is not None else thread_head_sha or ""

    return ReviewThreadComment(
        id=composite_id,
        unique_id=composite_id,
        body=raw.get("body", ""),
        author=author,
        # GitLab marks system actors via ``bot`` on the user object.
        is_bot=bool(author_raw.get("bot")),
        created_at=raw.get("created_at"),
        updated_at=raw.get("updated_at"),
        # GitLab does not have a concept of minimized ReviewThreadComment (you can only resolve the parent ReviewThread)
        is_minimized=False,
        commit_sha=commit_sha,
        url=None,
        diff_hunk=None,
        author_association=None,
        review_id=None,
    )


def _position_diff_line(p: dict[str, Any]) -> DiffLine | None:
    """Build a ``DiffLine`` from a GitLab position (or line_range endpoint).

    GitLab names its sides ``old_line`` (base/pre-image) and ``new_line``
    (head/post-image); a context line carries both. Returns ``None`` when
    neither side is set (e.g. a file-level note)."""
    base = p.get("old_line")
    head = p.get("new_line")
    diff_line: DiffLine = {}
    if base is not None:
        diff_line["base"] = base
    if head is not None:
        diff_line["head"] = head
    return diff_line or None


def _position_diff_line_anchor(position: dict[str, Any]) -> tuple[DiffLine | None, DiffLine | None]:
    """Resolve (line, start_line) as ``DiffLine``s from a GitLab diff-note
    position, preferring the line_range endpoints (multiline notes) and falling
    back to the top-level position (single-line notes)."""
    line_range = position.get("line_range") or {}
    end_pos = line_range.get("end") or {}
    start_pos = line_range.get("start") or {}
    line = _position_diff_line(end_pos) if end_pos else _position_diff_line(position)
    start_line = _position_diff_line(start_pos) if start_pos else None
    return line, start_line


def _diff_line_to_int(diff_line: DiffLine | None) -> int | None:
    """Collapse a ``DiffLine`` to a single line number, preferring the head
    (post-image) side, for the int-typed ``ReviewThread`` anchor."""
    if diff_line is None:
        return None
    return diff_line.get("head") or diff_line.get("base")


def _position_line_anchor(position: dict[str, Any]) -> tuple[int | None, int | None]:
    """Resolve (line, start_line) as ints from a GitLab diff-note position,
    reusing the ``DiffLine`` anchor resolution and collapsing to a single side."""
    line, start_line = _position_diff_line_anchor(position)
    return _diff_line_to_int(line), _diff_line_to_int(start_line)


def _position_path(position: dict[str, Any]) -> str | None:
    """Resolve the file path from a GitLab diff-note position, falling back to
    old_path so comments on deleted files still resolve a path."""
    return position.get("new_path") or position.get("old_path")


def map_review_thread(raw: dict[str, Any]) -> ReviewThread:
    notes = raw.get("notes") or []
    head_note = notes[0] if notes else {}
    position = head_note.get("position") or {}
    line, start_line = _position_line_anchor(position)

    discussion_id = str(raw["id"])
    thread_head_sha = position.get("head_sha")
    return ReviewThread(
        id=discussion_id,
        is_resolved=bool(head_note.get("resolved", False)),
        # GitLab does not expose an "outdated" flag on discussions; an outdated
        # discussion can be inferred from position.line_range vs the latest diff
        # but the API surfaces no boolean. Report False conservatively.
        is_outdated=False,
        file_path=_position_path(position),
        line=line,
        start_line=start_line,
        comments=[map_review_thread_comment(n, discussion_id, thread_head_sha=thread_head_sha) for n in notes],
    )


def map_review_comment(discussion_id: str) -> Callable[[dict[str, Any]], ReviewComment]:
    def _map_review_comment(raw: dict[str, Any]) -> ReviewComment:
        author_raw = raw.get("author")
        position = raw.get("position") or {}
        line, start_line = _position_diff_line_anchor(position)
        return ReviewComment(
            id=f"{discussion_id}:{raw['id']}",
            unique_id=f"{discussion_id}:{raw['id']}",
            url=None,
            file_path=_position_path(position),
            body=raw["body"],
            author=Author(id=str(author_raw["id"]), username=author_raw["username"]) if author_raw else None,
            created_at=raw.get("created_at"),
            diff_hunk=None,
            line=line,
            start_line=start_line,
            review_id=None,
            author_association=None,
            commit_sha=None,
            head=None,
            thread_id=discussion_id,
        )

    return _map_review_comment
