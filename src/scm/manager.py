from collections.abc import Callable

from scm.facade import Facade, InstallationFacade
from scm.helpers import initialize_installation_provider, initialize_provider
from scm.rpc.client import (
    SCM_API_URL,
    RequestsSession,
    RetryConfig,
    RpcApiClient,
)
from scm.rpc.client import fetch_provider as fetch_proxy_provider
from scm.rpc.client import fetch_repository as fetch_proxy_repository
from scm.secret import Secret
from scm.types import Installation, InstallationProvider, Provider, Referrer, Repository, RepositoryId


class SourceCodeManager(Facade):
    @classmethod
    def make_client(
        cls,
        organization_id: int,
        repository_id: RepositoryId,
        *,
        referrer: Referrer = "shared",
        fetch_repository: Callable[[int, RepositoryId], Repository | None],
        fetch_provider: Callable[[int, Repository], Provider | None],
        record_count: Callable[[str, int, dict[str, str]], None],
    ) -> "SourceCodeManager":
        return cls(
            initialize_provider(
                organization_id,
                repository_id,
                fetch_repository=fetch_repository,
                fetch_provider=fetch_provider,
            ),
            referrer=referrer,
            record_count=record_count,
        )

    @classmethod
    def make_installation_client(
        cls,
        organization_id: int,
        integration_id: int,
        *,
        referrer: Referrer = "shared",
        fetch_installation: Callable[[int, int], Installation | None],
        fetch_installation_provider: Callable[[int, Installation], InstallationProvider | None],
        record_count: Callable[[str, int, dict[str, str]], None],
    ) -> InstallationFacade:
        """Make a client for an integration's operations that don't need a repository."""
        return InstallationFacade(
            initialize_installation_provider(
                organization_id,
                integration_id,
                fetch_installation=fetch_installation,
                fetch_installation_provider=fetch_installation_provider,
            ),
            referrer=referrer,
            record_count=record_count,
        )

    @classmethod
    def make_proxy_client(
        cls,
        organization_id: int,
        repository_id: RepositoryId,
        *,
        referrer: Referrer = "shared",
        base_url: str,
        signing_secret: Secret,
        record_count: Callable[[str, int, dict[str, str]], None] = lambda name, value, tags: None,
        retry: RetryConfig | None = None,
    ):
        full_url = SCM_API_URL.format(base_url=base_url)

        # A specialized RpcApiClient is initialized. It will proxy the service-provider requests through Sentry. This
        # forces clients to obey Sentry's strict access control requirements. Transport retries are opt-in: they stay
        # off unless the consumer passes a ``retry`` policy.
        client = RpcApiClient(
            full_url=full_url,
            signing_secret=signing_secret,
            organization_id=organization_id,
            referrer=referrer,
            repository_id=repository_id,
            session=RequestsSession,
            retry=retry,
            record_count=record_count,
        )

        return cls.make_client(
            organization_id,
            repository_id,
            referrer=referrer,
            fetch_repository=lambda oid, rid: fetch_proxy_repository(
                full_url, signing_secret, oid, rid, RequestsSession
            ),
            fetch_provider=lambda oid, repo: fetch_proxy_provider(client, oid, repo),
            record_count=record_count,
        )


__all__ = ("SourceCodeManager",)
