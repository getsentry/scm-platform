import base64
import binascii
import hashlib
import json
import math
import posixpath
import re
import time
from collections.abc import Callable, Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import UTC, date, datetime
from typing import Any, Literal, cast, get_args
from urllib.parse import parse_qs, quote, unquote, urlparse

import requests
from urllib3 import encode_multipart_formdata

from scm.errors import (
    PathIsDirectory,
    PathIsNotDirectory,
    ReadmeNotFound,
    ResourceBadRequest,
    ResourceConflict,
    ResourceForbidden,
    ResourceNotFound,
    SCMCodedError,
    StaleBranchHead,
    UnexpectedResponseFormat,
    error_class_for_status,
)
from scm.helpers import iter_all_pages
from scm.types import (
    SHA,
    ActionResult,
    ApiClient,
    AppInstallation,
    Author,
    BranchName,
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
    FileContent,
    FileContentType,
    FileStatus,
    GitCommitObject,
    GitCommitTree,
    GitRef,
    GitRemote,
    GitRepository,
    GitTree,
    MoveCommitAction,
    PaginatedActionResult,
    PaginationParams,
    ProviderName,
    PullRequest,
    PullRequestBranch,
    PullRequestCommit,
    PullRequestFile,
    PullRequestState,
    Repository,
    RepositoryListing,
    RepositoryWebhook,
    RequestOptions,
    ResourceId,
    ReviewThread,
    ReviewThreadComment,
    TreeEntry,
    TreeEntryMode,
    TreeEntryType,
    WriteCommitAction,
)

PROVIDER_TYPE: ProviderName = "bitbucket"
BITBUCKET_WEB_BASE_URL = "https://bitbucket.org"
# The cursor `iter_all_pages` sends for the first page. Endpoints that page by an opaque
# token reject `page=1`, so the first page takes no `page` at all.
FIRST_PAGE_CURSOR = "1"
MAX_PAGE_SIZE = 100

# Granted scopes come back in the `x-oauth-scopes` response header. Connect apps and OAuth
# consumers use the short names; API tokens use the `<action>:<resource>:bitbucket` names.
# A write scope also grants its read scope.
_REPOSITORY_READ_SCOPES = {
    "repository",
    "repository:write",
    "repository:admin",
    "read:repository:bitbucket",
    "write:repository:bitbucket",
    "admin:repository:bitbucket",
}
_REPOSITORY_WRITE_SCOPES = {
    "repository:write",
    "repository:admin",
    "write:repository:bitbucket",
    "admin:repository:bitbucket",
}
_PULL_REQUEST_WRITE_SCOPES = {"pullrequest:write", "write:pullrequest:bitbucket"}

VALID_README_FILES = {"readme", "readme.md", "readme.txt", "readme.rst"}
# Bitbucket has no pull request template file of its own, so follow GitHub's layout.
PULL_REQUEST_TEMPLATE_PARENT_DIRS = (".github", "", "docs")
PULL_REQUEST_TEMPLATE_FILENAME = "pull_request_template.md"
PULL_REQUEST_TEMPLATE_DIRNAME = "pull_request_template"
_RAW_AUTHOR = re.compile(r"^(?P<name>.*?)\s*<(?P<email>[^>]*)>\s*$")
_PULL_REQUEST_STATE_QUERIES: dict[PullRequestState | None, str] = {
    "open": 'state="OPEN"',
    "closed": '(state="MERGED" OR state="DECLINED" OR state="SUPERSEDED")',
    None: '(state="OPEN" OR state="MERGED" OR state="DECLINED" OR state="SUPERSEDED")',
}
_REF_KINDS = {"heads": "branches", "tags": "tags"}


_MAX_TREE_DEPTH = str(2**31 - 1)
_TREE_FIELDS = "next,values.path,values.type,values.size,values.attributes,values.commit.hash"
# Full repository objects make a 100-repo page take about 2s; these fields take about 0.3s.
_REPOSITORY_LIST_FIELDS = (
    "next,values.uuid,values.full_name,values.mainbranch.name,values.is_private,values.size,values.description"
)
_REPOSITORY_LIST_WORKERS = 5


def _unique_repositories(pages: dict[int, list[dict[str, Any]]]) -> dict[str, dict[str, Any]]:
    # A repository deleted during the listing can move another one onto two pages.
    values: dict[str, dict[str, Any]] = {}
    for page in sorted(pages):
        for value in pages[page]:
            values.setdefault(value["uuid"], value)
    return values


class BitbucketInstallationProvider:
    def __init__(
        self,
        client: ApiClient,
        organization_id: int,
        workspace: str,
        web_base_url: str = BITBUCKET_WEB_BASE_URL,
    ) -> None:
        """`workspace` is the workspace's slug or `{uuid}`."""
        self.client = client
        self.organization_id = organization_id
        self.workspace = workspace
        self._web_base_url = web_base_url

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
        # `requests` collapses dot segments, which could point the call at another repository.
        if any(unquote(segment) in {".", ".."} for segment in path.split("/")):
            raise ResourceBadRequest(detail=path)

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
        allow_redirects: bool | None = None,
        cursor_param: str = "page",
    ) -> requests.Response:
        options = request_options or {}
        params = dict(params or {})
        if pagination is not None:
            if per_page := pagination.get("per_page"):
                params["pagelen"] = str(min(per_page, MAX_PAGE_SIZE))
            cursor = pagination.get("cursor")
            if cursor and cursor != FIRST_PAGE_CURSOR:
                params[cursor_param] = cursor

        return self.request(
            "GET",
            path=path,
            params=params,
            allow_redirects=allow_redirects,
            timeout=options.get("timeout"),
        )

    def post(self, path: str, data: dict[str, Any]) -> requests.Response:
        return self.request("POST", path=path, data=data)

    def put(self, path: str, data: dict[str, Any]) -> requests.Response:
        return self.request("PUT", path=path, data=data)

    def delete(self, path: str) -> requests.Response:
        return self.request("DELETE", path=path)

    def list_repositories(
        self,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[GitRepository]]:
        return self._list_repositories({}, pagination, request_options)

    def list_all_repositories(
        self,
        max_pages: int,
        time_limit: float,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[RepositoryListing]:
        """List the workspace's repositories, reading pages from the newest back.

        Sorted oldest first, a repository created during the listing goes on the last page and the
        others don't move, so pages can be read in parallel. When a limit stops the listing, it has
        the first page and the newest pages.
        """
        deadline = time.monotonic() + time_limit
        path = f"/2.0/repositories/{quote(self.workspace, safe='')}"

        def get_page(page: int, fields: str = _REPOSITORY_LIST_FIELDS) -> requests.Response:
            return self.get(
                path,
                params={"sort": "created_on", "fields": fields},
                pagination={"per_page": MAX_PAGE_SIZE, "cursor": str(page)},
                request_options=request_options,
            )

        # Bitbucket counts the repositories only when asked, so ask once.
        first = get_page(1, f"size,{_REPOSITORY_LIST_FIELDS}")
        first_raw = first.json()
        pages = {1: first_raw.get("values", [])}
        if "size" not in first_raw:
            raw = first_raw
            while next_cursor(raw) and len(pages) < max_pages and time.monotonic() < deadline:
                raw = get_page(len(pages) + 1).json()
                pages[len(pages) + 1] = raw.get("values", [])
            return self._repository_listing(pages, truncated=bool(next_cursor(raw)), headers=first.headers)

        page_count = max(1, math.ceil(first_raw["size"] / MAX_PAGE_SIZE))
        to_read = iter(range(page_count, 1, -1)[: max(0, max_pages - 1)])
        with ThreadPoolExecutor(max_workers=_REPOSITORY_LIST_WORKERS) as executor:
            running: dict[Future[requests.Response], int] = {}

            def start_next() -> None:
                if time.monotonic() < deadline and (page := next(to_read, None)) is not None:
                    running[executor.submit(get_page, page)] = page

            for _ in range(_REPOSITORY_LIST_WORKERS):
                start_next()
            while running:
                done, _ = wait(running, return_when=FIRST_COMPLETED)
                for future in done:
                    pages[running.pop(future)] = future.result().json().get("values", [])
                    start_next()
        # A repository deleted during the listing moves the later pages up, which can leave
        # another one on no page we read.
        truncated = len(pages) < page_count or len(_unique_repositories(pages)) < first_raw["size"]
        return self._repository_listing(pages, truncated=truncated, headers=first.headers)

    def _repository_listing(
        self, pages: dict[int, list[dict[str, Any]]], truncated: bool, headers: Any
    ) -> ActionResult[RepositoryListing]:
        values = _unique_repositories(pages)
        return {
            "data": {
                "repositories": [map_repository(value) for value in values.values()],
                "truncated": truncated,
            },
            "type": PROVIDER_TYPE,
            "raw": {"data": list(values.values()), "headers": dict(headers)},
            "meta": {},
        }

    def search_repositories(
        self,
        query: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[GitRepository]]:
        params = {"q": f"name~{json.dumps(query, ensure_ascii=False)}"}
        return self._list_repositories(params, pagination, request_options)

    def get_repository_by_name(
        self,
        full_name: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitRepository]:
        workspace, _, slug = full_name.partition("/")
        if not workspace or not slug or "/" in slug:
            raise ResourceBadRequest(detail=f"'{full_name}' is not a '<workspace>/<repo_slug>' name.")
        response = self.get(
            f"/2.0/repositories/{quote(workspace, safe='')}/{quote(slug, safe='')}",
            request_options=request_options,
        )
        result = map_action(response, map_repository)
        owner = result["raw"]["data"]["workspace"]
        # Any token can read a public repository, so keep to the installation's workspace.
        if self.workspace not in (owner["slug"], owner["uuid"]):
            raise ResourceNotFound(detail=full_name)
        return result

    def _list_repositories(
        self,
        params: dict[str, str],
        pagination: PaginationParams | None,
        request_options: RequestOptions | None,
    ) -> PaginatedActionResult[list[GitRepository]]:
        response = self.get(
            f"/2.0/repositories/{quote(self.workspace, safe='')}",
            params={**params, "fields": _REPOSITORY_LIST_FIELDS},
            pagination=pagination,
            request_options=request_options,
        )
        return map_paginated_action(response, map_repository)


class BitbucketProvider(BitbucketInstallationProvider):
    def __init__(
        self,
        client: ApiClient,
        organization_id: int,
        repository: Repository,
        web_base_url: str = BITBUCKET_WEB_BASE_URL,
    ) -> None:
        workspace, _, _ = repository["name"].partition("/")
        super().__init__(client, organization_id, workspace, web_base_url)
        self.repository = repository

    @property
    def repository_path(self) -> str:
        """The repository's `{workspace}/{repo_slug}`."""
        return self.repository["name"]

    def get_repository(self) -> ActionResult[GitRepository]:
        response = self.get(f"/2.0/repositories/{self.repository_path}")
        return map_action(response, map_repository)

    def get_app_installation(self) -> ActionResult[AppInstallation]:
        """Report the access the integration's credentials were granted on this repository.

        Bitbucket has no installation resource, so read the scopes off a repository request.
        """
        response = self.get(f"/2.0/repositories/{self.repository_path}")
        scopes = parse_scopes(response.headers.get("x-oauth-scopes", ""))
        return map_action(response, lambda _: map_app_installation(scopes))

    def list_repository_webhooks(
        self,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[RepositoryWebhook]]:
        # Bitbucket pages hooks with an opaque `next` token and ignores `page`.
        response = self.get(
            self._hooks_path(), pagination=pagination, request_options=request_options, cursor_param="next"
        )
        return map_paginated_action(response, map_webhook, cursor_param="next")

    def create_repository_webhook(
        self,
        url: str,
        events: list[str],
        secret: str | None = None,
        name: str | None = None,
    ) -> ActionResult[RepositoryWebhook]:
        data: dict[str, Any] = {"url": url, "events": events, "active": True}
        if secret is not None:
            data["secret"] = secret
        # Bitbucket calls a webhook's label its description.
        if name is not None:
            data["description"] = name
        return map_action(self.post(self._hooks_path(), data=data), map_webhook)

    def delete_repository_webhook(self, webhook_id: ResourceId) -> None:
        self.delete(f"{self._hooks_path()}/{quote(webhook_id, safe='')}")

    def _hooks_path(self) -> str:
        return f"/2.0/repositories/{self.repository_path}/hooks"

    def get_git_remote(self) -> GitRemote:
        return GitRemote(url=f"{self._web_base_url}/{self.repository_path}.git", basic_auth_username="x-token-auth")

    def get_file_url(
        self,
        file_path: str,
        sha: SHA,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> str:
        url = f"{self._web_base_url}/{self.repository_path}/src/{sha}/{quote(file_path)}"
        if start_line and end_line:
            url += f"#lines-{start_line}:{end_line}"
        elif start_line or end_line:
            url += f"#lines-{start_line or end_line}"
        return url

    def file_exists(
        self,
        path: str,
        ref: str,
        request_options: RequestOptions | None = None,
    ) -> bool:
        # A HEAD on `src` answers like a GET without the body: 404 for a missing path or ref,
        # and a listing's content type for a directory or submodule.
        try:
            commit = self._resolve_ref(ref, request_options)
            response = self.request(
                "HEAD", self._src_path(commit, path), timeout=(request_options or {}).get("timeout")
            )
        except ResourceNotFound:
            return False
        return not _is_listing(response)

    def get_file_content(
        self,
        path: str,
        ref: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[FileContent]:
        commit = self._resolve_ref(ref, request_options)
        response = self.get(self._src_path(commit, path), request_options=request_options)
        if _is_listing(response):
            raise PathIsDirectory(detail=path)
        return {
            "data": map_file_content(path, response.content),
            "type": PROVIDER_TYPE,
            "raw": {"data": None, "headers": dict(response.headers)},
            "meta": {},
        }

    def get_directory_contents(
        self,
        path: str,
        ref: str | None = None,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[FileContent]]:
        commit = self._resolve_ref(ref, request_options) if ref else "HEAD"
        response = self.get(
            self._src_path(commit, path).rstrip("/") + "/",
            pagination=pagination,
            request_options=request_options,
        )
        if not _is_listing(response):
            raise PathIsNotDirectory(detail=path)
        return map_paginated_action(response, map_directory_entry)

    def get_readme(
        self,
        ref: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[FileContent]:
        commit = self._resolve_ref(ref, request_options)
        for entry in self._walk_directory("", commit, pagination, request_options):
            if entry["type"] == "file" and entry["path"].lower() in VALID_README_FILES:
                return self.get_file_content(entry["path"], commit, request_options)
        raise ReadmeNotFound()

    def get_pull_request_template(
        self,
        ref: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> Iterator[ActionResult[FileContent]]:
        commit = self._resolve_ref(ref, request_options)
        for parent in PULL_REQUEST_TEMPLATE_PARENT_DIRS:
            for entry in self._walk_directory(parent, commit, pagination, request_options):
                basename = entry["path"].rsplit("/", 1)[-1].lower()
                if entry["type"] == "file" and basename == PULL_REQUEST_TEMPLATE_FILENAME:
                    yield self.get_file_content(entry["path"], commit, request_options)
                elif entry["type"] == "directory" and basename == PULL_REQUEST_TEMPLATE_DIRNAME:
                    for child in self._walk_directory(entry["path"], commit, pagination, request_options):
                        if child["type"] == "file" and child["path"].lower().endswith(".md"):
                            yield self.get_file_content(child["path"], commit, request_options)

    def _walk_directory(
        self,
        path: str,
        commit: str,
        pagination: PaginationParams | None,
        request_options: RequestOptions | None,
    ) -> Iterator[FileContent]:
        try:
            for page in iter_all_pages(
                lambda p: self.get_directory_contents(path, commit, p, request_options),
                **(pagination or {}),
            ):
                yield from page["data"]
        except SCMCodedError as e:
            if e.code not in ("resource_not_found", "path_is_not_directory"):
                raise

    def _resolve_ref(self, ref: str, request_options: RequestOptions | None) -> str:
        """Look up the commit for a ref with a slash, since `src` takes everything after the first slash as the path."""
        if "/" not in ref:
            return ref
        response = self.get(
            f"/2.0/repositories/{self.repository_path}/commits/{quote(ref)}",
            params={"pagelen": "1", "fields": "values.hash"},
            request_options=request_options,
        )
        if not (values := response.json()["values"]):
            raise ResourceNotFound(detail=ref)
        return values[0]["hash"]

    def _src_path(self, commit: str, path: str) -> str:
        return f"/2.0/repositories/{self.repository_path}/src/{quote(commit, safe='')}/{quote(path.strip('/'))}"

    def get_commit_url(self, commit_sha: SHA) -> str:
        return f"{self._web_base_url}/{self.repository_path}/commits/{commit_sha}"

    def get_commits_url(
        self,
        commit_sha: SHA,
        *,
        file_path: str | None = None,
        since: date | None = None,
        until: date | None = None,
    ) -> str:
        """Link to a file's history at the commit, or else the repository's commits page.

        Bitbucket's history pages take no dates, and its commits page can't start at a commit.
        """
        if file_path is None:
            return f"{self._web_base_url}/{self.repository_path}/commits"
        return f"{self._web_base_url}/{self.repository_path}/history-node/{commit_sha}/{quote(file_path)}"

    def get_commit(
        self,
        sha: SHA,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[CommitWithChanges]:
        """Return a commit with its changed files."""
        response = self.get(f"/2.0/repositories/{self.repository_path}/commit/{sha}", request_options=request_options)
        files = self.get_commit_changes(sha, request_options=request_options)["data"]
        additions = sum(f["additions"] or 0 for f in files)
        deletions = sum(f["deletions"] or 0 for f in files)
        return map_action(response, lambda raw: CommitWithChanges(**map_commit(raw, additions, deletions), files=files))

    def get_commit_changes(
        self,
        sha: SHA,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[CommitFile]]:
        """Read every file a commit changes from its full diff, in one page."""
        # The diff isn't paged, so `pagination` has no effect.
        response = self.get(f"/2.0/repositories/{self.repository_path}/diff/{sha}", request_options=request_options)
        diff = diff_text(response)
        return {
            "data": parse_diff(diff),
            "type": PROVIDER_TYPE,
            "raw": {"data": diff, "headers": dict(response.headers)},
            "meta": {"next_cursor": None},
        }

    def get_commits(
        self,
        ref: str | None = None,
        pagination: PaginationParams | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Commit]]:
        return self._get_commits(ref, {}, pagination, since, until, request_options)

    def get_commits_by_path(
        self,
        path: str,
        ref: str | None = None,
        pagination: PaginationParams | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Commit]]:
        return self._get_commits(ref, {"path": path}, pagination, since, until, request_options)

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

        Bitbucket returns no counts, so they're the length of a commit list and cap at one page.
        `behind_by` takes a second request and is only counted when the commits aren't paged.
        The diff takes at least two more, which `include_diff=False` skips.
        """
        if include_behind and pagination is not None:
            raise ResourceBadRequest(
                detail="'include_behind' cannot be combined with 'pagination': 'ahead_by' would count one page "
                "while 'behind_by' counts the whole range.",
            )
        commits_path = f"/2.0/repositories/{self.repository_path}/commits"
        response = self.get(
            commits_path,
            params={"include": end_sha, "exclude": start_sha},
            pagination={"per_page": MAX_PAGE_SIZE, **(pagination or {})},
            request_options=request_options,
        )
        raw = response.json()
        commits = [map_commit(commit) for commit in raw["values"]]
        comparison = CommitComparison(ahead_by=len(commits), commits=commits, diff=[])
        raw_data = raw
        if include_diff:
            # A range spec diffs the first commit against the merge base, so the head goes first.
            spec = f"{end_sha}..{start_sha}"
            repository_api = f"/2.0/repositories/{self.repository_path}"
            patches = split_patches(
                diff_text(self.get(f"{repository_api}/diff/{spec}", request_options=request_options))
            )
            diffstats = list(
                iter_all_pages(
                    lambda page: map_paginated_action(
                        self.get(f"{repository_api}/diffstat/{spec}", pagination=page, request_options=request_options),
                        lambda file: map_commit_file(file, patches),
                    ),
                    per_page=MAX_PAGE_SIZE,
                )
            )
            comparison["diff"] = [file for page in diffstats for file in page["data"]]
            raw_data = {**raw, "diffstat": [file for page in diffstats for file in page["raw"]["data"]["values"]]}
        if pagination is None:
            behind = self.get(
                commits_path,
                params={"include": start_sha, "exclude": end_sha},
                pagination={"per_page": MAX_PAGE_SIZE},
                request_options=request_options,
            )
            comparison["behind_by"] = len(behind.json()["values"])
        return {
            "data": comparison,
            "type": PROVIDER_TYPE,
            "raw": {"data": raw_data, "headers": dict(response.headers)},
            "meta": {"next_cursor": next_cursor(raw)},
        }

    def _get_commits(
        self,
        ref: str | None,
        params: dict[str, str],
        pagination: PaginationParams | None,
        since: datetime | None,
        until: datetime | None,
        request_options: RequestOptions | None,
    ) -> PaginatedActionResult[list[Commit]]:
        # Without a revision Bitbucket lists commits on every branch; HEAD is the main branch.
        revision = quote(ref or "HEAD", safe="/")
        while True:
            response = self.get(
                f"/2.0/repositories/{self.repository_path}/commits/{revision}",
                params=params,
                pagination=pagination,
                request_options=request_options,
            )
            result = map_paginated_action(response, map_commit)
            if since is None and until is None:
                return result
            # Commits aren't strictly date-ordered, so only a page that's entirely past `since` ends the walk.
            # Bitbucket's commit `date` is the committer date; the API has no author date.
            dates = [datetime.fromisoformat(raw["date"]) for raw in result["raw"]["data"].get("values", [])]
            start, end = as_utc(since or datetime.min), as_utc(until or datetime.max)
            result["data"] = [commit for commit, d in zip(result["data"], dates, strict=True) if start <= d <= end]
            if dates and all(d < start for d in dates):
                result["meta"]["next_cursor"] = None
            # Callers stop at an empty page, so skip the ones that only hold commits after `until`.
            if result["data"] or not (cursor := result["meta"]["next_cursor"]):
                return result
            pagination = {**(pagination or {}), "cursor": cursor}

    def get_pull_request(
        self,
        pull_request_id: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[PullRequest]:
        response = self.get(self._pull_request_path(pull_request_id), request_options=request_options)
        result = map_action(response, map_pull_request)
        raw = result["raw"]["data"]
        for side, branch in (("source", result["data"]["head"]), ("destination", result["data"]["base"])):
            if branch["sha"] and (repository := raw[side].get("repository")):
                branch["sha"] = self._full_hash(repository["full_name"], branch["sha"], request_options)
        return result

    def get_pull_requests(
        self,
        state: PullRequestState | None = "open",
        head: BranchName | None = None,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[PullRequest]]:
        # Without a `state` term, Bitbucket lists only open pull requests.
        query = _PULL_REQUEST_STATE_QUERIES[state]
        if head:
            branch = head.split(":", 1)[-1].removeprefix("refs/heads/")
            query = f"source.branch.name={json.dumps(branch, ensure_ascii=False)} AND {query}"
        response = self.get(
            f"/2.0/repositories/{self.repository_path}/pullrequests",
            params={"q": query},
            pagination=pagination,
            request_options=request_options,
        )
        return map_paginated_action(response, map_pull_request)

    def get_pull_request_files(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[PullRequestFile]]:
        response = self.get(
            f"{self._pull_request_path(pull_request_id)}/diffstat",
            pagination=pagination,
            request_options=request_options,
            allow_redirects=True,
        )
        diff = self.get(
            f"{self._pull_request_path(pull_request_id)}/diff",
            request_options=request_options,
            allow_redirects=True,
        )
        patches = split_patches(diff_text(diff))
        return map_paginated_action(response, lambda raw: map_pull_request_file(raw, patches))

    def get_pull_request_commits(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[PullRequestCommit]]:
        """Read every page, since Bitbucket lists newest first and callers expect oldest first.

        ``pagination`` is unused.
        """
        values, response = self._get_every_page(
            f"{self._pull_request_path(pull_request_id)}/commits", request_options=request_options
        )
        # Once merged, Bitbucket lists its own merge commit first; other providers leave it out.
        # A squash commit has one parent, so it stays.
        if values and len(values[0]["parents"]) > 1:
            pull_request = self.get(self._pull_request_path(pull_request_id), request_options=request_options).json()
            merge_hash = (pull_request.get("merge_commit") or {}).get("hash")
            if merge_hash and values[0]["hash"].startswith(merge_hash):
                values.pop(0)
        return {
            "data": [map_pull_request_commit(value) for value in reversed(values)],
            "type": PROVIDER_TYPE,
            "raw": {"data": values, "headers": dict(response.headers)},
            "meta": {"next_cursor": None},
        }

    def get_pull_request_url(self, pull_request_id: str) -> str:
        return f"{self._web_base_url}/{self.repository_path}/pull-requests/{pull_request_id}"

    def _pull_request_path(self, pull_request_id: str) -> str:
        return f"/2.0/repositories/{self.repository_path}/pullrequests/{pull_request_id}"

    def _full_hash(self, repository_path: str, short_hash: str, request_options: RequestOptions | None) -> str:
        try:
            response = self.get(
                f"/2.0/repositories/{repository_path}/commit/{short_hash}",
                params={"fields": "hash"},
                request_options=request_options,
            )
        except (ResourceForbidden, ResourceNotFound):
            # The commit can live in a fork we can't read, or be gone with a deleted branch.
            return short_hash
        return response.json()["hash"]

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
        """Commit `actions` onto `branch`. See :func:`scm.actions.create_commit`.

        Bitbucket only commits at the branch head, so `parent_sha` must match it.
        """
        if force:
            raise ResourceBadRequest(detail="Bitbucket cannot force a branch to a new commit.")
        if expected_head_sha is not None:
            if create_branch:
                raise ResourceBadRequest(
                    detail="'expected_head_sha' cannot be combined with 'create_branch': the branch has no head yet.",
                )
            if expected_head_sha != parent_sha:
                raise ResourceBadRequest(detail="Bitbucket commits onto the branch head, so it must be 'parent_sha'.")

        # Bitbucket creates a missing branch from `parents` rather than failing.
        exists = self._branch_exists(branch)
        if create_branch and exists:
            raise ResourceConflict(detail=f"Branch '{branch}' already exists.")
        if not create_branch and not exists:
            raise ResourceNotFound(detail=f"Branch '{branch}' does not exist.")

        fields: list[tuple[str, str | tuple[str, bytes, str]]] = [
            ("message", message),
            ("branch", branch),
            ("parents", parent_sha),
        ]
        if author is not None:
            fields.append(("author", f"{author['name']} <{author['email']}>"))
        for action in actions:
            if isinstance(action, WriteCommitAction):
                fields.append(file_part(action.filename, decode_content(action)))
            elif isinstance(action, DeleteCommitAction):
                fields.append(delete_part(action.filename))
            elif isinstance(action, MoveCommitAction):
                fields.append(delete_part(action.old_filename))
                fields.append(file_part(action.new_filename, self._file_content(action.old_filename, parent_sha)))
            else:
                raise ResourceBadRequest(detail="Bitbucket cannot change a file's mode through its commit API.")

        body, content_type = encode_multipart_formdata(fields)
        try:
            response = self.request(
                "POST",
                f"/2.0/repositories/{self.repository_path}/src",
                headers={"Content-Type": content_type},
                data=body,
            )
        except ResourceBadRequest as e:
            if "is not the head of branch" not in e.detail:
                raise
            raise StaleBranchHead(detail=f"Branch '{branch}' is not at {parent_sha}.") from e

        sha = response.headers["Location"].rstrip("/").rsplit("/", 1)[-1]
        commit_author = CommitAuthor(name=author["name"], email=author["email"], date=None) if author else None
        return {
            "data": Commit(id=sha, message=message, author=commit_author, additions=None, deletions=None),
            "type": PROVIDER_TYPE,
            "raw": {"data": None, "headers": dict(response.headers)},
            "meta": {},
        }

    def _branch_exists(self, branch: BranchName) -> bool:
        try:
            self.get(f"/2.0/repositories/{self.repository_path}/refs/branches/{quote(branch)}")
        except ResourceNotFound:
            return False
        return True

    def _file_content(self, path: str, ref: SHA) -> bytes:
        """Read a file to rewrite it elsewhere, refusing what an upload can't recreate."""
        file_path = self._src_path(ref, path)
        meta = self.get(file_path, params={"format": "meta"}).json()
        if meta["type"] != "commit_file":
            raise ResourceBadRequest(detail=f"Bitbucket can only move files, and '{path}' is a directory.")
        # An upload can't set attributes, so a moved executable or symlink would lose them.
        # `binary` only describes the content, which the upload keeps.
        attributes = set(meta.get("attributes") or []) - {"binary"}
        if attributes:
            raise ResourceBadRequest(
                detail=f"Bitbucket cannot move '{path}' and keep its {', '.join(sorted(attributes))} attribute."
            )
        return self.get(file_path).content

    def get_branch(
        self,
        branch: BranchName,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitRef]:
        response = self.get(
            f"/2.0/repositories/{self.repository_path}/refs/branches/{quote(branch)}",
            request_options=request_options,
        )
        return map_action(response, map_branch)

    def create_branch(self, branch: BranchName, sha: SHA) -> ActionResult[GitRef]:
        response = self.post(
            f"/2.0/repositories/{self.repository_path}/refs/branches",
            data={"name": branch, "target": {"hash": sha}},
        )
        return map_action(response, map_branch)

    def delete_branch(self, branch: BranchName) -> None:
        self.delete(f"/2.0/repositories/{self.repository_path}/refs/branches/{quote(branch)}")

    def get_git_ref(
        self,
        ref: str,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitRef]:
        """Get a `heads/<branch>` or `tags/<tag>` ref."""
        kind, _, name = ref.partition("/")
        if kind not in _REF_KINDS or not name:
            raise ResourceNotFound(detail=f"Unsupported ref '{ref}'.")
        response = self.get(
            f"/2.0/repositories/{self.repository_path}/refs/{_REF_KINDS[kind]}/{quote(name)}",
            request_options=request_options,
        )
        return map_action(response, lambda raw: GitRef(ref=f"refs/{kind}/{raw['name']}", sha=raw["target"]["hash"]))

    def get_git_commit(
        self,
        sha: SHA,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitCommitObject]:
        """Get a commit as a git object.

        Bitbucket doesn't expose tree SHAs, so the tree is named by the commit SHA, which `get_tree` takes.
        """
        response = self.get(f"/2.0/repositories/{self.repository_path}/commit/{sha}", request_options=request_options)
        return map_action(response, map_git_commit_object)

    def get_tree(
        self,
        tree_sha: SHA,
        recursive: bool = True,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[GitTree]:
        """List one page of the tree named by `<commit>` or `<commit>:<path>`.

        Bitbucket has no tree SHAs, so each entry's `sha` is its `<commit>:<path>` git revision.
        """
        commit, path = self._split_tree_sha(tree_sha, request_options)
        return self._get_tree_page(commit, path, tree_sha, recursive, pagination, request_options)

    def get_full_tree(
        self,
        tree_sha: SHA,
        recursive: bool = True,
        request_options: RequestOptions | None = None,
    ) -> ActionResult[GitTree]:
        """List a whole tree, walking every page."""
        commit, path = self._split_tree_sha(tree_sha, request_options)
        entries: list[TreeEntry] = []
        raw_entries: list[dict[str, Any]] = []
        for page in iter_all_pages(
            lambda pagination: self._get_tree_page(commit, path, tree_sha, recursive, pagination, request_options),
            per_page=MAX_PAGE_SIZE,
        ):
            entries.extend(page["data"]["tree"])
            raw_entries.extend(page["raw"]["data"]["values"])
        return {
            "data": GitTree(sha=tree_sha, tree=entries, truncated=False),
            "type": PROVIDER_TYPE,
            "raw": {"data": raw_entries, "headers": None},
            "meta": {},
        }

    def _split_tree_sha(self, tree_sha: SHA, request_options: RequestOptions | None) -> tuple[SHA, str]:
        ref, _, path = tree_sha.partition(":")
        return self._resolve_ref(ref, request_options), path.strip("/")

    def _get_tree_page(
        self,
        commit: SHA,
        path: str,
        tree_sha: SHA,
        recursive: bool,
        pagination: PaginationParams | None,
        request_options: RequestOptions | None,
    ) -> PaginatedActionResult[GitTree]:
        params = {"fields": _TREE_FIELDS}
        if recursive:
            params["max_depth"] = _MAX_TREE_DEPTH
        response = self.get(
            self._src_path(commit, path).rstrip("/") + "/",
            params=params,
            pagination={"per_page": MAX_PAGE_SIZE, **(pagination or {})},
            request_options=request_options,
        )
        if not _is_listing(response):
            raise PathIsNotDirectory(detail=path)
        raw = response.json()
        cursor = next_cursor(raw)
        return {
            "data": GitTree(
                sha=tree_sha,
                tree=[map_tree_entry(entry, path) for entry in raw["values"]],
                truncated=cursor is not None,
            ),
            "type": PROVIDER_TYPE,
            "raw": {"data": raw, "headers": dict(response.headers)},
            "meta": {"next_cursor": cursor},
        }

    def create_pull_request(
        self, title: str, body: str, head: BranchName, base: BranchName
    ) -> ActionResult[PullRequest]:
        return self._create_pull_request(title, body, head, base, draft=False)

    def create_pull_request_draft(
        self, title: str, body: str, head: BranchName, base: BranchName
    ) -> ActionResult[PullRequest]:
        return self._create_pull_request(title, body, head, base, draft=True)

    def _create_pull_request(
        self, title: str, body: str, head: BranchName, base: BranchName, draft: bool
    ) -> ActionResult[PullRequest]:
        # Bitbucket silently overwrites an open pull request between the same branches,
        # so check first.
        query = (
            f"source.branch.name={json.dumps(head, ensure_ascii=False)}"
            f' AND destination.branch.name={json.dumps(base, ensure_ascii=False)} AND state="OPEN"'
        )
        existing = self.get(
            f"/2.0/repositories/{self.repository_path}/pullrequests",
            params={"q": query},
            pagination={"per_page": 1},
        ).json()
        if existing["values"]:
            raise ResourceConflict(detail=f"A pull request already exists for {head}.")
        response = self.post(
            f"/2.0/repositories/{self.repository_path}/pullrequests",
            data={
                "title": title,
                "description": body,
                "source": {"branch": {"name": head}},
                "destination": {"branch": {"name": base}},
                "draft": draft,
            },
        )
        return map_action(response, map_pull_request)

    def mark_pull_request_ready_for_review(self, pull_request_id: str) -> None:
        self._set_draft(pull_request_id, False)

    def mark_pull_request_as_draft(self, pull_request_id: str) -> None:
        self._set_draft(pull_request_id, True)

    def _set_draft(self, pull_request_id: str, draft: bool) -> None:
        current = self.get(self._pull_request_path(pull_request_id)).json()
        if current["draft"] is not draft:
            self._put_pull_request(pull_request_id, current, {"draft": draft})

    def update_pull_request(
        self,
        pull_request_id: str,
        title: str | None = None,
        body: str | None = None,
        state: PullRequestState | None = None,
        base: BranchName | None = None,
    ) -> ActionResult[PullRequest]:
        data: dict[str, Any] = {}
        if title is not None:
            data["title"] = title
        if body is not None:
            data["description"] = body
        if base is not None:
            data["destination"] = {"branch": {"name": base}}
        response = self.get(self._pull_request_path(pull_request_id))
        current = response.json()
        # Bitbucket can't reopen a declined pull request, so let the PUT fail with its error.
        if data or (state == "open" and current["state"] != "OPEN"):
            response = self._put_pull_request(pull_request_id, current, data)
        if state == "closed" and response.json()["state"] == "OPEN":
            response = self.post(f"{self._pull_request_path(pull_request_id)}/decline", data={})
        return map_action(response, map_pull_request)

    def request_review(self, pull_request_id: str, reviewers: list[str]) -> None:
        """Add reviewers by account UUID, keeping the ones already on the pull request."""
        current = self.get(self._pull_request_path(pull_request_id)).json()
        existing = [reviewer["uuid"] for reviewer in current["reviewers"]]
        # Bitbucket accepts a UUID with or without braces but always returns them.
        requested = dict.fromkeys(f"{{{uuid.strip('{}')}}}" for uuid in reviewers)
        added = [uuid for uuid in requested if uuid not in existing]
        if added:
            self._put_pull_request(pull_request_id, current, {}, reviewers=existing + added)

    def _put_pull_request(
        self,
        pull_request_id: str,
        current: dict[str, Any],
        data: dict[str, Any],
        reviewers: list[str] | None = None,
    ) -> requests.Response:
        # A PUT without `reviewers` can clear them, so always send the full list.
        if reviewers is None:
            reviewers = [reviewer["uuid"] for reviewer in current["reviewers"]]
        data = {**data, "reviewers": [{"uuid": uuid} for uuid in reviewers]}
        return self.put(self._pull_request_path(pull_request_id), data=data)

    def get_authenticated_actor(self) -> ActionResult[Author]:
        response = self.get("/2.0/user")
        return map_action(response, map_authenticated_actor)

    def get_pull_request_comments(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
    ) -> PaginatedActionResult[list[Comment]]:
        """Return the general comments, leaving out inline ones."""
        response = self.get(
            self._comments_path(pull_request_id),
            # Filter on the server so a page of inline comments doesn't come back empty.
            params={"q": "inline.path = null AND deleted = false"},
            pagination=pagination,
            request_options=request_options,
        )
        # Pending comments are the caller's own unpublished drafts, and Bitbucket can't filter on them.
        return map_paginated_action(response, map_comment, keep=lambda raw: not raw.get("pending"))

    def create_pull_request_comment(
        self,
        pull_request_id: str,
        body: str,
        extensions: list[CoPilotChatExtension] | None = None,
    ) -> ActionResult[Comment]:
        response = self.post(self._comments_path(pull_request_id), data={"content": {"raw": body}})
        return map_action(response, map_comment)

    def get_pull_request_review_threads(
        self,
        pull_request_id: str,
        pagination: PaginationParams | None = None,
        request_options: RequestOptions | None = None,
        *,
        include_reactions: bool = False,
    ) -> PaginatedActionResult[list[ReviewThread]]:
        """Return the inline comment threads, reading every page since a thread can span pages.

        ``pagination`` and ``include_reactions`` are unused; Bitbucket has no comment reactions.
        """
        comments, response = self._get_every_page(
            self._comments_path(pull_request_id),
            # The list leaves out resolution and outdated unless asked for.
            params={"q": "inline.path != null", "fields": "+values.resolution.type,+values.inline.*"},
            request_options=request_options,
        )
        return {
            "data": map_review_threads(comments),
            "type": PROVIDER_TYPE,
            "raw": {"data": comments, "headers": dict(response.headers)},
            "meta": {"next_cursor": None},
        }

    def _get_every_page(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        request_options: RequestOptions | None = None,
    ) -> tuple[list[dict[str, Any]], requests.Response]:
        """Return the values from every page, and the last page's response."""
        values: list[dict[str, Any]] = []
        page: PaginationParams = {"per_page": MAX_PAGE_SIZE}
        while True:
            response = self.get(path, params=params, pagination=page, request_options=request_options)
            raw = response.json()
            values.extend(raw.get("values", []))
            if not (cursor := next_cursor(raw)):
                return values, response
            page = {"per_page": MAX_PAGE_SIZE, "cursor": cursor}

    def _comments_path(self, pull_request_id: str) -> str:
        return f"{self._pull_request_path(pull_request_id)}/comments"


def parse_scopes(header: str) -> set[str]:
    return {scope.strip() for scope in header.split(",") if scope.strip()}


def map_app_installation(scopes: set[str]) -> AppInstallation:
    can_write_repository = bool(scopes & _REPOSITORY_WRITE_SCOPES)
    return AppInstallation(
        has_read_access=bool(scopes & _REPOSITORY_READ_SCOPES),
        has_write_access=can_write_repository and bool(scopes & _PULL_REQUEST_WRITE_SCOPES),
        has_check_run_write_access=can_write_repository,
    )


def map_repository(raw: dict[str, Any]) -> GitRepository:
    return GitRepository(
        external_id=raw["uuid"],
        full_name=raw["full_name"],
        # Empty repositories have no main branch.
        default_branch=(raw.get("mainbranch") or {}).get("name", ""),
        # The `clone` links carry the requesting user's name, so don't use them.
        clone_url=f"{BITBUCKET_WEB_BASE_URL}/{raw['full_name']}.git",
        private=raw["is_private"],
        # Bitbucket reports bytes; GitHub reports kB.
        size=raw["size"] // 1000,
        description=raw.get("description") or None,
        topics=[],
    )


def map_webhook(raw: dict[str, Any]) -> RepositoryWebhook:
    return RepositoryWebhook(id=raw["uuid"], url=raw["url"], events=raw["events"], active=raw["active"])


def _is_listing(response: requests.Response) -> bool:
    # File bodies come back as text/plain or their own media type, even for JSON files.
    return response.headers.get("content-type", "").startswith("application/json")


def map_file_content(path: str, content: bytes) -> FileContent:
    """Bitbucket doesn't expose blob ids, so hash the content the way git does."""
    return FileContent(
        path=path,
        sha=hashlib.sha1(b"blob %d\0" % len(content) + content).hexdigest(),
        content=base64.b64encode(content).decode("ascii"),
        encoding="base64",
        size=len(content),
        type="file",
    )


def map_directory_entry(raw: dict[str, Any]) -> FileContent:
    """Listings carry no blob ids or contents, so `sha` and `content` are empty."""
    attributes = raw.get("attributes") or []
    file_type: FileContentType = "file"
    if raw["type"] == "commit_directory":
        file_type = "directory"
    elif "subrepository" in attributes:
        file_type = "submodule"
    elif "link" in attributes:
        file_type = "symlink"
    return FileContent(
        path=raw["path"],
        sha="",
        content="",
        encoding="",
        size=raw.get("size", 0),
        type=file_type,
    )


def map_commit_author(raw: dict[str, Any], raw_date: str) -> CommitAuthor:
    """Parse the git author, which is a raw `Name <email>` string whether or not it links to a Bitbucket user."""
    if match := _RAW_AUTHOR.match(raw["raw"]):
        name, email = match["name"], match["email"]
    else:
        name, email = raw["raw"], ""
    return CommitAuthor(name=name, email=email, date=datetime.fromisoformat(raw_date))


def as_utc(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=UTC)


def map_commit(raw: dict[str, Any], additions: int | None = None, deletions: int | None = None) -> Commit:
    return Commit(
        id=raw["hash"],
        message=raw["message"],
        author=map_commit_author(raw["author"], raw["date"]),
        additions=additions,
        deletions=deletions,
    )


def map_file_status(raw: str) -> FileStatus:
    return cast(FileStatus, raw) if raw in get_args(FileStatus.__value__) else "unknown"


def map_commit_file(raw: dict[str, Any], patches: dict[str, str]) -> CommitFile:
    old, new = raw["old"], raw["new"]
    filename = (new or old)["path"]
    return CommitFile(
        filename=filename,
        status=map_file_status(raw["status"]),
        patch=patches.get(filename),
        additions=raw["lines_added"],
        deletions=raw["lines_removed"],
        previous_filename=old["path"] if raw["status"] == "renamed" else None,
    )


def diff_text(response: requests.Response) -> str:
    # Bitbucket sends diffs as text/plain with no charset, which `requests` would read as Latin-1.
    return response.content.decode("utf-8", errors="replace")


# Git quotes a path with special characters, like "b/r\303\251sum\303\251.txt".
_QUOTED = r'"(?:[^"\\]|\\.)*"'
_NEW_PATH = re.compile(rf"^\+\+\+ (b/.*?|{_QUOTED})\t?$", re.MULTILINE)
_OLD_PATH = re.compile(rf"^--- (a/.*?|{_QUOTED})\t?$", re.MULTILINE)
_C_ESCAPES = {"a": b"\a", "b": b"\b", "t": b"\t", "n": b"\n", "v": b"\v", "f": b"\f", "r": b"\r"}


def unquote_git_path(path: str) -> str:
    if not path.startswith('"'):
        return path
    raw = bytearray()
    for octal, escaped, plain in re.findall(r"\\([0-7]{3})|\\(.)|([^\\]+)", path[1:-1]):
        if octal:
            raw.append(int(octal, 8))
        elif escaped:
            raw += _C_ESCAPES.get(escaped, escaped.encode())
        else:
            raw += plain.encode()
    return raw.decode("utf-8", errors="replace")


def split_patches(diff: str) -> dict[str, str]:
    """Split a unified diff into each file's hunks, keyed by the file's new path."""
    return {file["filename"]: file["patch"] for file in parse_diff(diff) if file["patch"] is not None}


def parse_diff(diff: str) -> list[CommitFile]:
    """Read each file's paths, status, line counts and hunks out of a unified diff."""
    files = []
    for section in re.split(r"^(?=diff --git )", diff, flags=re.MULTILINE):
        if not section.startswith("diff --git "):
            continue
        hunks = re.search(r"^@@", section, flags=re.MULTILINE)
        header = section[: hunks.start()] if hunks else section
        patch = section[hunks.start() :] if hunks else None
        old = header_path(header, _OLD_PATH, "from")
        new = header_path(header, _NEW_PATH, "to")
        if re.search(r"^new file mode ", header, flags=re.MULTILINE):
            status: FileStatus = "added"
        elif re.search(r"^deleted file mode ", header, flags=re.MULTILINE):
            status = "removed"
        elif re.search(r"^rename from ", header, flags=re.MULTILINE):
            status = "renamed"
        else:
            status = "modified"
        lines = patch.split("\n") if patch else []
        files.append(
            CommitFile(
                filename=new or old or diff_git_path(section),
                status=status,
                patch=patch,
                additions=sum(line.startswith("+") for line in lines),
                deletions=sum(line.startswith("-") for line in lines),
                previous_filename=old if status == "renamed" else None,
            )
        )
    return files


def header_path(header: str, pattern: re.Pattern[str], rename: Literal["from", "to"]) -> str | None:
    # The `diff --git` line is ambiguous when a path contains " b/". Git ends a path with spaces in a tab.
    if match := pattern.search(header):
        return unquote_git_path(match[1])[2:]
    if match := re.search(rf"^rename {rename} (.*)$", header, flags=re.MULTILINE):
        return unquote_git_path(match[1])
    return None


def diff_git_path(section: str) -> str:
    """Read the path from a `diff --git` line whose sides match, as in a binary or mode-only change."""
    line = section.split("\n", 1)[0].removeprefix("diff --git ")
    if quoted := re.match(_QUOTED, line):
        return unquote_git_path(quoted[0])[2:]
    return line[2 : (len(line) - 3) // 2 + 1]


def map_author(raw: dict[str, Any]) -> Author:
    # App users have no nickname.
    return Author(id=raw["uuid"], username=raw.get("nickname") or raw.get("display_name") or "")


def map_pull_request_branch(raw: dict[str, Any]) -> PullRequestBranch:
    # Bitbucket abbreviates these hashes to 12 characters. Only get_pull_request expands them.
    return PullRequestBranch(ref=raw["branch"]["name"], sha=(raw.get("commit") or {}).get("hash"))


def map_pull_request(raw: dict[str, Any]) -> PullRequest:
    return PullRequest(
        id=str(raw["id"]),
        internal_id=str(raw["id"]),
        title=raw["title"],
        body=raw["description"] or None,
        state="open" if raw["state"] == "OPEN" else "closed",
        merged=raw["state"] == "MERGED",
        html_url=raw["links"]["html"]["href"],
        head=map_pull_request_branch(raw["source"]),
        base=map_pull_request_branch(raw["destination"]),
        author=map_author(raw["author"]),
    )


def map_pull_request_file(raw: dict[str, Any], patches: dict[str, str]) -> PullRequestFile:
    status = map_file_status(raw["status"])
    filename = (raw["new"] or raw["old"])["path"]
    return PullRequestFile(
        filename=filename,
        status=status,
        patch=patches.get(filename),
        changes=raw["lines_added"] + raw["lines_removed"],
        sha="",
        previous_filename=raw["old"]["path"] if status == "renamed" else None,
    )


def map_pull_request_commit(raw: dict[str, Any]) -> PullRequestCommit:
    return PullRequestCommit(
        sha=raw["hash"],
        message=raw["message"],
        author=map_commit_author(raw["author"], raw["date"]),
    )


def decode_content(action: WriteCommitAction) -> bytes:
    if action.encoding == "base64":
        try:
            # GitHub wraps its base64 file content in newlines.
            return base64.b64decode("".join(action.content.split()), validate=True)
        except binascii.Error as e:
            raise ResourceBadRequest(detail=f"'{action.filename}' is not valid base64.") from e
    return action.content.encode("utf-8")


def file_part(path: str, content: bytes) -> tuple[str, tuple[str, bytes, str]]:
    """A form part that Bitbucket writes to `path`.

    The leading slash keeps a file named like a form field, such as `message`, from being read as that field.
    """
    check_commit_path(path)
    # urllib3 escapes these in the part's name, and Bitbucket doesn't unescape them.
    if any(char in path for char in '"\r\n'):
        raise ResourceBadRequest(detail=f"Bitbucket cannot write a file named {path!r}.")
    # Bitbucket decodes a part without a filename as text, which mangles binary content.
    return f"/{path.lstrip('/')}", (posixpath.basename(path), content, "application/octet-stream")


def delete_part(path: str) -> tuple[str, str]:
    """A form part that Bitbucket deletes `path` for."""
    check_commit_path(path)
    return "files", path.lstrip("/")


def check_commit_path(path: str) -> None:
    # Bitbucket resolves dot segments, so the commit would change a different path.
    if any(segment in {".", ".."} for segment in path.split("/")):
        raise ResourceBadRequest(detail=f"'{path}' has a '.' or '..' segment.")


def map_branch(raw: dict[str, Any]) -> GitRef:
    return GitRef(ref=raw["name"], sha=raw["target"]["hash"])


def map_git_commit_object(raw: dict[str, Any]) -> GitCommitObject:
    return GitCommitObject(sha=raw["hash"], tree=GitCommitTree(sha=raw["hash"]), message=raw["message"])


def map_tree_entry(raw: dict[str, Any], tree_path: str) -> TreeEntry:
    """Map a `src` listing entry, with its path relative to the listed directory."""
    mode, entry_type = tree_entry_kind(raw)
    return TreeEntry(
        path=raw["path"].removeprefix(f"{tree_path}/") if tree_path else raw["path"],
        mode=mode,
        type=entry_type,
        sha=f"{raw['commit']['hash']}:{raw['path']}",
        # A submodule's size is the length of its commit SHA.
        size=raw["size"] if entry_type == "blob" else None,
    )


def tree_entry_kind(raw: dict[str, Any]) -> tuple[TreeEntryMode, TreeEntryType]:
    if raw["type"] == "commit_directory":
        return "040000", "tree"
    attributes = raw.get("attributes") or []
    if "subrepository" in attributes:
        return "160000", "commit"
    if "link" in attributes:
        return "120000", "blob"
    if "executable" in attributes:
        return "100755", "blob"
    return "100644", "blob"


def map_user(raw: dict[str, Any] | None) -> Author | None:
    return map_author(raw) if raw and raw.get("uuid") else None


def map_authenticated_actor(raw: dict[str, Any]) -> Author:
    if not (author := map_user(raw)):
        raise UnexpectedResponseFormat(detail="Bitbucket /2.0/user response has no uuid")
    return author


def map_comment(raw: dict[str, Any]) -> Comment:
    return Comment(
        id=str(raw["id"]),
        body=raw["content"]["raw"],
        author=map_user(raw.get("user")),
        created_at=raw["created_on"],
        author_association=None,
    )


def map_review_thread_comment(raw: dict[str, Any]) -> ReviewThreadComment:
    return ReviewThreadComment(
        id=str(raw["id"]),
        unique_id=str(raw["id"]),
        body=raw["content"]["raw"],
        author=map_user(raw.get("user")),
        is_bot=(raw.get("user") or {}).get("type") == "app_user",
        created_at=raw["created_on"],
        updated_at=raw["updated_on"],
        is_minimized=False,
        commit_sha=raw["inline"].get("src_rev") or "",
    )


def map_review_threads(comments: list[dict[str, Any]]) -> list[ReviewThread]:
    """Group inline comments under their top-level comment, which holds the thread's state."""
    by_id = {raw["id"]: raw for raw in comments}

    def root(raw: dict[str, Any]) -> dict[str, Any]:
        while (parent := raw.get("parent")) and parent["id"] in by_id:
            raw = by_id[parent["id"]]
        return raw

    # A deleted top-level comment still anchors the replies under it.
    grouped: dict[int, list[dict[str, Any]]] = {}
    for raw in comments:
        if not raw.get("deleted") and not raw.get("pending"):
            grouped.setdefault(root(raw)["id"], []).append(raw)

    threads = []
    for root_id, thread_comments in grouped.items():
        head = by_id[root_id]
        inline = head["inline"]
        threads.append(
            ReviewThread(
                id=str(root_id),
                is_resolved=bool(head.get("resolution")),
                is_outdated=bool(inline.get("outdated")),
                file_path=inline["path"],
                line=inline.get("to") or inline.get("from"),
                start_line=inline.get("start_to") or inline.get("start_from"),
                comments=[map_review_thread_comment(raw) for raw in thread_comments],
            )
        )
    return threads


def next_cursor(raw: dict[str, Any], cursor_param: str = "page") -> str | None:
    """Read the cursor out of the `next` link, which is a page number or an opaque token."""
    if not (next_url := raw.get("next")):
        return None
    page = parse_qs(urlparse(next_url).query).get(cursor_param)
    return page[0] if page else None


def map_action[T](response: requests.Response, fn: Callable[[dict[str, Any]], T]) -> ActionResult[T]:
    raw = response.json()
    return {
        "data": fn(raw),
        "type": PROVIDER_TYPE,
        "raw": {"data": raw, "headers": dict(response.headers)},
        "meta": {},
    }


def map_paginated_action[T](
    response: requests.Response,
    fn: Callable[[dict[str, Any]], T],
    keep: Callable[[dict[str, Any]], bool] = lambda _: True,
    cursor_param: str = "page",
) -> PaginatedActionResult[list[T]]:
    raw = response.json()
    return {
        "data": [fn(item) for item in raw.get("values", []) if keep(item)],
        "type": PROVIDER_TYPE,
        "raw": {"data": raw, "headers": dict(response.headers)},
        "meta": {"next_cursor": next_cursor(raw, cursor_param)},
    }
