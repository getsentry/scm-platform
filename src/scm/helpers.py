from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator

import requests

from scm.errors import (
    ProviderNotFound,
    RepositoryInactive,
    RepositoryNotFound,
    RepositoryOrganizationMismatch,
    SCMError,
    UnhandledException,
)
from scm.types import ApiClient, PaginatedActionResult, PaginationParams, Provider, Referrer, Repository, RepositoryId


class RetriesCutOffBodies(ABC):
    """An API client that re-sends a read whose body arrives cut off after a successful status."""

    @abstractmethod
    def retry_cut_off_body(
        self,
        method: str,
        send: Callable[[], requests.Response],
        read: Callable[[requests.Response], object],
    ) -> requests.Response:
        """Send a request with ``send`` and read its body with ``read``, re-sending it while the read fails."""


def send_read(client: ApiClient, send: Callable[[], requests.Response]) -> requests.Response:
    """Send a provider's GET with ``send``, re-sending it while its JSON body arrives cut off, if ``client`` can."""
    if isinstance(client, RetriesCutOffBodies):
        return client.retry_cut_off_body("GET", send, read_json_body)
    return send()


def read_json_body(response: requests.Response) -> None:
    """Read and parse a successful JSON body, so a cut-off one fails where the read can still be re-sent.

    The caller parses the body again. Bodies that aren't JSON, like archives, logs, diffs and file contents, stay
    streaming, so we never buffer a download.
    """
    media_type = response.headers.get("Content-Type", "").partition(";")[0].strip().lower()
    is_json = media_type == "application/json" or media_type.endswith("+json")
    if is_json and 200 <= response.status_code < 300 and response.status_code != 204:
        response.json()


def iter_all_pages[T](
    action_fn: Callable[[PaginationParams], PaginatedActionResult[T]],
    per_page: int = 50,
    cursor: str = "1",
) -> Iterator[PaginatedActionResult[T]]:
    while True:
        result = action_fn({"per_page": per_page, "cursor": cursor})

        # If page is empty exit the loop.
        if isinstance(result["data"], list) and len(result["data"]) == 0:
            return None

        yield result

        # If the next-cursor value is empty exit the loop. GitLab's X-Next-Page
        # header is an empty string (not None) on the final page, so guard
        # against any falsy cursor rather than `is None`.
        next_cursor = result["meta"]["next_cursor"]
        if not next_cursor:
            return None

        cursor = next_cursor


def initialize_provider(
    organization_id: int,
    repository_id: RepositoryId,
    *,
    fetch_repository: Callable[[int, RepositoryId], Repository | None],
    fetch_provider: Callable[[int, Repository], Provider | None],
) -> Provider:
    repository = fetch_repository(organization_id, repository_id)
    if not repository:
        raise RepositoryNotFound(organization_id=organization_id, repository_id=repository_id)
    if not repository["is_active"]:
        raise RepositoryInactive(organization_id=organization_id, repository_id=repository_id)
    if repository["organization_id"] != organization_id:
        raise RepositoryOrganizationMismatch(organization_id=organization_id, repository_id=repository_id)

    provider = fetch_provider(organization_id, repository)
    if provider is None:
        raise ProviderNotFound()

    return provider


def exec_provider_fn[T](
    provider: Provider,
    *,
    referrer: Referrer = "shared",
    provider_fn: Callable[[], T],
    record_count: Callable[[str, int, dict[str, str]], None],
) -> T:
    provider_name = provider.__class__.__name__

    try:
        result = provider_fn()
        record_count("sentry.scm.actions.success_by_provider", 1, {"provider": provider_name})
        record_count("sentry.scm.actions.success_by_referrer", 1, {"referrer": referrer})
        return result
    except SCMError:
        record_count("sentry.scm.actions.failed_by_provider", 1, {"provider": provider_name})
        record_count("sentry.scm.actions.failed_by_referrer", 1, {"referrer": referrer})
        raise
    except Exception as e:
        record_count("sentry.scm.actions.failed_by_provider", 1, {"provider": provider_name})
        record_count("sentry.scm.actions.failed_by_referrer", 1, {"referrer": referrer})
        # The cause is chained for server-side Sentry, but exception chains do not survive the RPC
        # boundary. Surface the type and message as `detail` so a client sees what actually failed
        # instead of an opaque "unhandled_exception".
        raise UnhandledException(detail=f"{type(e).__name__}: {e}") from e
