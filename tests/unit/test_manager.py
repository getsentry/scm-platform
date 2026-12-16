import pytest

from scm import actions
from scm.errors import SCMCodedError
from scm.facade import Facade, InstallationFacade
from scm.manager import SourceCodeManager
from scm.test_fixtures import BaseTestInstallationProvider, BaseTestProvider
from scm.types import (
    GetBranchProtocol,
    GetRepositoryByNameProtocol,
    Installation,
    ListAllRepositoriesProtocol,
    ListRepositoriesProtocol,
    Repository,
    SearchRepositoriesProtocol,
)


def make_repository(**overrides) -> Repository:
    defaults: Repository = {
        "id": 1,
        "external_id": "abc123",
        "integration_id": 1,
        "is_active": True,
        "name": "test-repo",
        "organization_id": 1,
        "provider_name": "github",
        "web_base_url": None,
        "installation_id": None,
    }
    return {**defaults, **overrides}  # type: ignore[typeddict-item]


def mock_record_count(a, b, c):
    return None


class TestMakeFromRepositoryId:
    def test_make_client(self):
        repo = make_repository()
        provider = BaseTestProvider()

        result = SourceCodeManager.make_client(
            organization_id=1,
            repository_id=1,
            referrer="test-referrer",
            fetch_repository=lambda org, rid: repo,
            fetch_provider=lambda org, r: provider,
            record_count=mock_record_count,
        )

        assert isinstance(result, Facade)
        assert result.provider is provider
        assert result.referrer == "test-referrer"
        assert result.record_count is mock_record_count
        assert hasattr(result, "get_branch")
        assert hasattr(result, "create_pull_request_comment")

    def test_default_referrer_is_shared(self):
        repo = make_repository()
        provider = BaseTestProvider()

        result = SourceCodeManager.make_client(
            organization_id=1,
            repository_id=1,
            fetch_repository=lambda org, rid: repo,
            fetch_provider=lambda org, r: provider,
            record_count=mock_record_count,
        )

        assert result.referrer == "shared"

    def test_repository_not_found_raises(self):

        with pytest.raises(SCMCodedError, check=lambda e: e.code == "repository_not_found"):
            SourceCodeManager.make_client(
                organization_id=1,
                repository_id=1,
                fetch_repository=lambda org, rid: None,
                fetch_provider=lambda org, r: BaseTestProvider(),
                record_count=mock_record_count,
            )

    def test_inactive_repository_raises(self):
        repo = make_repository(is_active=False)

        with pytest.raises(SCMCodedError, check=lambda e: e.code == "repository_inactive"):
            SourceCodeManager.make_client(
                organization_id=1,
                repository_id=1,
                fetch_repository=lambda org, rid: repo,
                fetch_provider=lambda org, r: BaseTestProvider(),
                record_count=mock_record_count,
            )

    def test_organization_mismatch_raises(self):
        repo = make_repository(organization_id=999)

        with pytest.raises(SCMCodedError, check=lambda e: e.code == "repository_organization_mismatch"):
            SourceCodeManager.make_client(
                organization_id=1,
                repository_id=1,
                fetch_repository=lambda org, rid: repo,
                fetch_provider=lambda org, r: BaseTestProvider(),
                record_count=mock_record_count,
            )

    def test_provider_not_found_raises(self):
        repo = make_repository()

        with pytest.raises(SCMCodedError, check=lambda e: e.code == "provider_not_found"):
            SourceCodeManager.make_client(
                organization_id=1,
                repository_id=1,
                fetch_repository=lambda org, rid: repo,
                fetch_provider=lambda org, r: None,
                record_count=mock_record_count,
            )

    def test_with_tuple_repository_id(self):
        repo = make_repository()
        provider = BaseTestProvider()

        result = SourceCodeManager.make_client(
            organization_id=1,
            repository_id=("github", "abc123"),
            fetch_repository=lambda org, rid: repo,
            fetch_provider=lambda org, r: provider,
            record_count=mock_record_count,
        )

        assert isinstance(result, Facade)


def make_installation(**overrides) -> Installation:
    defaults: Installation = {"id": 1, "is_active": True, "provider_name": "github"}
    return {**defaults, **overrides}  # type: ignore[typeddict-item]


class TestMakeInstallationClient:
    def test_make_installation_client(self):
        installation = make_installation()
        provider = BaseTestInstallationProvider()
        fetched = []

        result = SourceCodeManager.make_installation_client(
            organization_id=1,
            integration_id=1,
            referrer="test-referrer",
            fetch_installation=lambda org, iid: fetched.append((org, iid)) or installation,
            fetch_installation_provider=lambda org, i: provider if i is installation else None,
            record_count=mock_record_count,
        )

        assert fetched == [(1, 1)]
        assert isinstance(result, InstallationFacade)
        assert result.provider is provider
        assert result.referrer == "test-referrer"
        assert isinstance(result, ListRepositoriesProtocol)
        assert isinstance(result, SearchRepositoriesProtocol)
        assert isinstance(result, GetRepositoryByNameProtocol)
        assert not isinstance(result, GetBranchProtocol)

    def test_dispatches_actions_and_records_counts(self):
        counts = []
        scm = SourceCodeManager.make_installation_client(
            organization_id=1,
            integration_id=1,
            fetch_installation=lambda org, iid: make_installation(),
            fetch_installation_provider=lambda org, i: BaseTestInstallationProvider(),
            record_count=lambda name, value, tags: counts.append((name, tags)),
        )
        assert isinstance(scm, SearchRepositoriesProtocol)
        assert isinstance(scm, GetRepositoryByNameProtocol)
        assert isinstance(scm, ListAllRepositoriesProtocol)

        listing = actions.list_all_repositories(scm, max_pages=10, time_limit=60)["data"]
        assert [r["full_name"] for r in listing["repositories"]] == ["test-org/test-repo"]
        assert listing["truncated"] is False
        assert [r["full_name"] for r in actions.search_repositories(scm, "test-repo")["data"]] == ["test-org/test-repo"]
        assert actions.search_repositories(scm, "missing")["data"] == []
        assert actions.get_repository_by_name(scm, "test-org/other")["data"]["full_name"] == "test-org/other"
        assert ("sentry.scm.actions.success_by_provider", {"provider": "BaseTestInstallationProvider"}) in counts

    def test_repository_client_omits_installation_methods_its_provider_lacks(self):
        scm = SourceCodeManager.make_client(
            organization_id=1,
            repository_id=1,
            fetch_repository=lambda org, rid: make_repository(),
            fetch_provider=lambda org, r: BaseTestProvider(),
            record_count=mock_record_count,
        )
        assert not isinstance(scm, SearchRepositoriesProtocol)
        assert not isinstance(scm, GetRepositoryByNameProtocol)

    def test_installation_not_found_raises(self):
        with pytest.raises(SCMCodedError, check=lambda e: e.code == "installation_not_found"):
            SourceCodeManager.make_installation_client(
                organization_id=1,
                integration_id=1,
                fetch_installation=lambda org, iid: None,
                fetch_installation_provider=lambda org, i: BaseTestInstallationProvider(),
                record_count=mock_record_count,
            )

    def test_inactive_installation_raises(self):
        with pytest.raises(SCMCodedError, check=lambda e: e.code == "installation_inactive"):
            SourceCodeManager.make_installation_client(
                organization_id=1,
                integration_id=1,
                fetch_installation=lambda org, iid: make_installation(is_active=False),
                fetch_installation_provider=lambda org, i: BaseTestInstallationProvider(),
                record_count=mock_record_count,
            )

    def test_provider_not_found_raises(self):
        with pytest.raises(SCMCodedError, check=lambda e: e.code == "provider_not_found"):
            SourceCodeManager.make_installation_client(
                organization_id=1,
                integration_id=1,
                fetch_installation=lambda org, iid: make_installation(),
                fetch_installation_provider=lambda org, i: None,
                record_count=mock_record_count,
            )
