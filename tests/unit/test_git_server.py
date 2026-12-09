import contextlib
import gzip
import io
import re
import ssl
import time
from collections.abc import Generator
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import urlsplit

import jwt
import pytest

from scm.errors import (
    ClientClosedRequest,
    GitGrantKeyError,
    GitOperationNotGranted,
    GitRemoteRefused,
    GitRepositoryNotGranted,
    GitRouteNotSupported,
    RateLimitExceeded,
    ResourceGatewayTimeout,
    ResourceServiceUnavailable,
)
from scm.git.fetch import refs_request
from scm.git.grant import key_id, sign_grant
from scm.git.relay import GitRelay, RelayResponse, ResponseBody
from scm.git.server import _STATUS, GitServer, _authorize
from scm.git.types import GRANT_HEADER, FetchRule, GitOperation, PushRule, Readable
from scm.rpc.types import StreamResponse
from scm.secret import Secret
from scm.types import GitRemote, Provider, Repository, RepositoryId
from tests.unit.error_reports import assert_not_in_frames, assert_not_reported, reported_local
from tests.unit.git_builders import (
    NEW_ID,
    OLD_ID,
    SERVICE_HEADER,
    VERSION_1_PUSH_CLAIMS,
    make_fetch_body,
    make_grant,
    make_key_pair,
    make_provider,
    make_push_body,
    make_repository,
    pkt,
    pkt_lines,
)
from tests.unit.git_upstream import (
    ClosingAdapter,
    HostRefused,
    RefusingAdapter,
    UpstreamHandler,
    basic_auth,
    running_upstream,
)

KEY = make_key_pair()
TOKEN = Secret("ghs_secrettoken")
REFERRER = make_grant().referrer
# A constant, not a test's local, since the test's own frame is in the traceback.
PARTIAL_PACK = b"PACK-partial-repository-contents" * 64


def signed_grant(**overrides) -> str:
    return sign_grant(KEY.private, make_grant(**overrides))


class Recorder:
    def __init__(
        self, repository: Repository | None = None, token: Secret | None = TOKEN, token_error: Exception | None = None
    ) -> None:
        self.repository = make_repository() if repository is None else repository
        self.token = token
        self.token_error = token_error
        self.repository_lookups: list[tuple[int, RepositoryId]] = []
        self.provider_lookups: list[tuple[int, Repository]] = []
        self.token_lookups: list[tuple[Repository, GitOperation]] = []
        self.counts: list[tuple[str, dict[str, str]]] = []
        self.errors: list[tuple[Exception, dict[str, str]]] = []
        self.bytes: dict[tuple[str, str], int] = {}

    def fetch_repository(self, organization_id: int, repository_id: RepositoryId) -> Repository | None:
        self.repository_lookups.append((organization_id, repository_id))
        return self.repository

    def fetch_provider(self, organization_id: int, repository: Repository) -> Provider | None:
        self.provider_lookups.append((organization_id, repository))
        return make_provider(organization_id, repository)

    def get_token(self, repository: Repository, operation: GitOperation) -> Secret | None:
        self.token_lookups.append((repository, operation))
        if self.token_error is not None:
            raise self.token_error
        return self.token

    def record_count(self, name: str, value: int, tags: dict[str, str]) -> None:
        if name.endswith("_size"):
            key = (name, tags["operation"])
            self.bytes[key] = self.bytes.get(key, 0) + value
        else:
            self.counts.append((name, tags))

    def emit_error(self, error: Exception, context: dict[str, str]) -> None:
        self.errors.append((error, context))

    @property
    def error_codes(self) -> list[str]:
        return [getattr(error, "code", "") for error, _ in self.errors]


def chunks(*parts: bytes) -> Generator[bytes]:
    """A provider response body, which, like the relay's, can be closed."""
    yield from parts


def relay_returning(content: ResponseBody, status_code: int = 200) -> GitRelay:
    """A stand-in relay whose every forward returns ``content`` as the provider's response."""
    relay = MagicMock(spec=GitRelay)
    relay.forward.return_value = RelayResponse(status_code=status_code, headers={}, content=content)
    return relay


def make_server(recorder: Recorder, relay: GitRelay | None = None) -> GitServer:
    if relay is None:
        relay = relay_returning(chunks(b"refs"))
    return GitServer(
        public_keys=[KEY.public],
        fetch_repository=recorder.fetch_repository,
        fetch_provider=recorder.fetch_provider,
        get_token=recorder.get_token,
        record_count=recorder.record_count,
        emit_error=recorder.emit_error,
        relay=relay,
    )


def request(
    server: GitServer,
    grant: str | None,
    *,
    method: str = "GET",
    route: str = "info/refs",
    query: str = "service=git-upload-pack",
    repository_id: RepositoryId = 5,
    headers: dict[str, str] | None = None,
    body: Readable | None = None,
) -> StreamResponse:
    """Send a request to the server, an info/refs fetch unless told otherwise."""
    grant_headers = {GRANT_HEADER: grant} if grant is not None else {}
    return server.handle(
        method=method,
        repository_id=repository_id,
        route=route,
        query=query,
        headers=grant_headers | (headers or {}),
        body=body,
    )


def push(server: GitServer, grant: str) -> StreamResponse:
    return request(server, grant, method="POST", route="git-receive-pack", query="", body=io.BytesIO(b"0000"))


def assert_refused(response: StreamResponse, status: int, detail: str) -> None:
    assert response.status_code == status
    assert response.headers["Content-Type"] == "text/plain; charset=utf-8"
    body = b"".join(response.content).decode()
    assert detail in body
    assert int(response.headers["Content-Length"]) == len(body.encode())


def test_requires_a_relay():
    # A default relay would connect to internal addresses, so the caller has to choose its adapter.
    with pytest.raises(TypeError, match="relay"):
        GitServer(  # type: ignore[call-arg]
            public_keys=[KEY.public],
            fetch_repository=lambda organization_id, repository_id: None,
            fetch_provider=lambda organization_id, repository: None,
            get_token=lambda repository, operation: None,
            record_count=lambda name, value, tags: None,
            emit_error=lambda error, context: None,
        )


@pytest.mark.parametrize(
    "public_keys,message",
    [
        ([], "no git grant public keys"),
        ([KEY.public, "not a key"], r"^public_keys\[1\] is not a public key in PEM"),
        ([KEY.private.reveal()], r"^public_keys\[0\] is a private key\."),
        ([KEY.private], r"^public_keys\[0\] must be a PEM string, not Secret\."),
    ],
    ids=["empty", "not-a-key", "private-key", "secret"],
)
def test_requires_public_keys(public_keys, message):
    # Checked when the server is built, since no grant could verify against them. Not a coded error, so a caller
    # that answers those as refusals does not blame the client for the server's keys.
    with pytest.raises(GitGrantKeyError, match=message):
        GitServer(
            public_keys=public_keys,
            fetch_repository=lambda organization_id, repository_id: None,
            fetch_provider=lambda organization_id, repository: None,
            get_token=lambda repository, operation: None,
            record_count=lambda name, value, tags: None,
            emit_error=lambda error, context: None,
            relay=MagicMock(spec=GitRelay),
        )


class TestRefusedBeforeTheProvider:
    """Nothing the grant does not allow may look up a repository or a token."""

    @pytest.mark.parametrize(
        "grant,detail,code",
        [
            (None, "missing", "git_invalid_grant"),
            ("garbage", "malformed", "git_invalid_grant"),
            (sign_grant(make_key_pair().private, make_grant()), "not signed with a known key", "git_invalid_grant"),
            (signed_grant(expires_at=int(time.time()) - 1), "expired", "git_grant_expired"),
        ],
    )
    def test_invalid_grant(self, grant, detail, code):
        recorder = Recorder()
        server = make_server(recorder)
        assert_refused(request(server, grant), 403, detail)
        assert recorder.repository_lookups == []
        assert recorder.provider_lookups == []
        assert recorder.token_lookups == []
        server.relay.forward.assert_not_called()  # type: ignore[attr-defined]
        assert recorder.counts == [("sentry.scm.git.request.failed", {"code": code})]
        assert recorder.error_codes == [code]
        # Only the requested repository is known before the grant is verified.
        assert recorder.errors[0][1] == {"repository_id": "5"}

    def test_route_that_is_not_git(self):
        recorder = Recorder()
        response = request(
            make_server(recorder), signed_grant(), method="POST", route="info/lfs/objects/batch", query=""
        )
        assert_refused(response, 404, "not a git fetch or push route")
        assert recorder.repository_lookups == []
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_route_not_supported"})
        ]

    def test_operation_the_grant_does_not_allow(self):
        recorder = Recorder()
        assert_refused(push(make_server(recorder), signed_grant()), 403, "allows fetch on this repository, not push")
        assert recorder.repository_lookups == []
        assert recorder.token_lookups == []
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_operation_not_granted"})
        ]
        assert recorder.errors[0][1] == {"repository_id": "5", "organization_id": "1", "referrer": REFERRER}

    def test_fetch_rule_that_lists_branches_needs_protocol_version_2(self):
        recorder = Recorder()
        grant = signed_grant(rules=[FetchRule(repository=5, branches=["main"])])
        assert_refused(request(make_server(recorder), grant), 403, "only in git protocol version 2")
        assert recorder.repository_lookups == []
        assert recorder.token_lookups == []

    def test_repository_the_grant_does_not_list(self):
        recorder = Recorder()
        assert_refused(request(make_server(recorder), signed_grant(), repository_id=6), 403, "does not cover")
        assert recorder.repository_lookups == []
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_repository_not_granted"})
        ]

    def test_grant_header_name_is_case_insensitive(self):
        response = request(make_server(Recorder()), None, headers={GRANT_HEADER.lower(): signed_grant()})
        assert response.status_code == 200


class TestRepository:
    def test_looked_up_under_the_grants_organization(self):
        recorder = Recorder()
        request(make_server(recorder), signed_grant(organization_id=1))
        assert recorder.repository_lookups == [(1, 5)]
        assert recorder.provider_lookups == [(1, make_repository())]

    def test_provider_without_a_git_remote(self):
        recorder = Recorder()
        recorder.fetch_provider = lambda organization_id, repository: SimpleNamespace(  # type: ignore[method-assign]
            organization_id=organization_id, repository=repository
        )
        assert_refused(request(make_server(recorder), signed_grant()), 404, "github provider has no git remote")
        assert recorder.token_lookups == []

    def test_remote_comes_from_the_provider(self):
        repository = make_repository(provider_name="gitlab", external_id="gitlab.example.com:7", path="group/project")
        recorder = Recorder(repository=repository)
        server = make_server(recorder)
        request(server, signed_grant())
        remote = server.relay.forward.call_args.args[0]  # type: ignore[attr-defined]
        assert remote == GitRemote(url="https://gitlab.example.com/group/project.git", basic_auth_username="oauth2")

    @pytest.mark.parametrize(
        "repository,status,detail",
        [
            (None, 404, "could not be found"),
            (make_repository(organization_id=2), 404, "did not belong"),
            (make_repository(is_active=False), 404, "inactive"),
            (make_repository(provider_name="bitbucket"), 404, "unsupported integration provider"),
            (make_repository(provider_name="gitlab", external_id="gitlab.com:7"), 500, "has no path"),
        ],
    )
    def test_refused_before_the_token(self, repository, status, detail):
        recorder = Recorder()
        recorder.repository = repository
        assert_refused(request(make_server(recorder), signed_grant()), status, detail)
        assert recorder.token_lookups == []


class TestRelay:
    def test_no_token(self):
        recorder = Recorder(token=None)
        response = request(make_server(recorder), signed_grant())
        assert_refused(response, 502, "could not get a github token")
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_token_unavailable"})
        ]

    def test_token_asked_for_the_requests_operation(self):
        recorder = Recorder()
        request(make_server(recorder), signed_grant())
        assert recorder.token_lookups == [(make_repository(), "fetch")]

    def test_forwards_with_remote_and_token(self):
        recorder = Recorder()
        server = make_server(recorder)
        response = request(server, signed_grant(), headers={"Git-Protocol": "version=2"})
        assert b"".join(response.content) == b"refs"
        server.relay.forward.assert_called_once_with(  # type: ignore[attr-defined]
            GitRemote(url="https://github.com/getsentry/sentry.git", basic_auth_username="x-access-token"),
            TOKEN,
            method="GET",
            route="info/refs",
            query="service=git-upload-pack",
            # Without the grant, which the relay has no use for and would otherwise hold in its frame.
            headers={"Git-Protocol": "version=2"},
            body=None,
        )
        assert recorder.counts == [
            (
                "sentry.scm.git.request.succeeded",
                {"referrer": REFERRER, "operation": "fetch", "provider": "github", "status": "200"},
            )
        ]

    def test_counted_when_the_response_ends_not_when_it_starts(self):
        recorder = Recorder()
        response = request(make_server(recorder), signed_grant())
        assert recorder.counts == []
        assert b"".join(response.content) == b"refs"
        response.content.close()  # type: ignore[attr-defined]
        assert recorder.counts == [
            (
                "sentry.scm.git.request.succeeded",
                {"referrer": REFERRER, "operation": "fetch", "provider": "github", "status": "200"},
            )
        ]
        assert recorder.bytes == {("sentry.scm.git.response_size", "fetch"): 4}

    def test_provider_stream_breaking_is_a_failure(self):
        def broken_stream():
            yield b"half a pack"
            raise ConnectionError("provider went away")

        recorder = Recorder()
        content = request(make_server(recorder, relay_returning(broken_stream())), signed_grant()).content
        assert next(content) == b"half a pack"
        with pytest.raises(ConnectionError):
            next(content)
        assert recorder.counts == [
            (
                "sentry.scm.git.request.failed",
                {
                    "referrer": REFERRER,
                    "operation": "fetch",
                    "provider": "github",
                    "status": "200",
                    "code": "stream_interrupted",
                },
            )
        ]
        assert recorder.bytes == {("sentry.scm.git.response_size", "fetch"): 11}
        # Not coded, so the caller reports it.
        assert recorder.errors == []

    def test_provider_stream_breaking_with_a_coded_error_is_reported_and_raised(self):
        error = ResourceGatewayTimeout()

        def broken_stream():
            yield b"half a pack"
            raise error

        recorder = Recorder()
        content = request(make_server(recorder, relay_returning(broken_stream())), signed_grant()).content
        assert next(content) == b"half a pack"
        assert recorder.errors == []
        # Raised, so the WSGI server drops the connection.
        with pytest.raises(ResourceGatewayTimeout) as exc_info:
            next(content)
        assert exc_info.value is error
        assert recorder.errors == [
            (
                error,
                {
                    "repository_id": "5",
                    "organization_id": "1",
                    "referrer": REFERRER,
                    "operation": "fetch",
                    "provider": "github",
                    "remote_host": "github.com",
                },
            )
        ]
        assert recorder.counts == [
            (
                "sentry.scm.git.request.failed",
                {
                    "referrer": REFERRER,
                    "operation": "fetch",
                    "provider": "github",
                    "status": "200",
                    "code": "stream_interrupted",
                },
            )
        ]
        # Reported once, however the caller goes on to close the stream.
        content.close()  # type: ignore[attr-defined]
        assert len(recorder.errors) == 1
        assert len(recorder.counts) == 1

    def test_client_leaving_early_is_a_failure_and_closes_the_provider_stream(self):
        closed = []

        def provider_stream():
            try:
                yield b"first"
                yield b"second"
            finally:
                closed.append(True)

        recorder = Recorder()
        content = request(make_server(recorder, relay_returning(provider_stream())), signed_grant()).content
        assert next(content) == b"first"
        content.close()  # type: ignore[attr-defined]
        assert closed == [True]
        assert recorder.counts == [
            (
                "sentry.scm.git.request.failed",
                {
                    "referrer": REFERRER,
                    "operation": "fetch",
                    "provider": "github",
                    "status": "200",
                    "code": "client_closed_request",
                },
            )
        ]

    def test_upstream_unavailable(self):
        recorder = Recorder(
            repository=make_repository(provider_name="github_enterprise", web_base_url="https://127.0.0.1:1")
        )
        response = request(make_server(recorder, GitRelay(timeout=(1, 1))), signed_grant())
        assert_refused(response, 503, "temporarily unavailable")
        assert "127.0.0.1" not in b"".join(response.content).decode()
        assert TOKEN.reveal() not in b"".join(response.content).decode()

    def test_reported_remote_host_leaves_out_credentials_in_the_url(self):
        recorder = Recorder(
            repository=make_repository(provider_name="github_enterprise", web_base_url="https://user:pw@127.0.0.1:1")
        )
        request(make_server(recorder, GitRelay(timeout=(1, 1))), signed_grant())
        assert recorder.error_codes == ["resource_service_unavailable"]
        assert recorder.errors[0][1]["remote_host"] == "127.0.0.1:1"

    def test_plain_http_remote(self):
        # A self-managed instance served over http; the token must not cross the network in the clear.
        recorder = Recorder(
            repository=make_repository(provider_name="github_enterprise", web_base_url="http://127.0.0.1:1")
        )
        response = request(make_server(recorder, GitRelay()), signed_grant())
        # Retrying cannot change the remote's scheme, so this is the server's error rather than a 502.
        assert_refused(response, 500, "not an https URL")
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_remote_not_https"})
        ]

    def test_adapter_refusing_the_host(self):
        # e.g. Sentry's BlacklistAdapter refusing a GitHub Enterprise host that resolves to an internal address.
        recorder = Recorder(
            repository=make_repository(provider_name="github_enterprise", web_base_url="https://127.0.0.1:1")
        )
        relay = GitRelay(
            adapter=RefusingAdapter,
            map_error=lambda error: GitRemoteRefused() if isinstance(error, HostRefused) else None,
        )
        response = request(make_server(recorder, relay), signed_grant())
        assert_refused(response, 500, "at an address Sentry does not connect to")
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_remote_refused"})
        ]
        assert recorder.error_codes == ["git_remote_refused"]

    def test_untrusted_certificate(self):
        # A self-managed instance whose certificate Sentry does not trust. Retrying cannot fix it.
        with running_upstream() as upstream:
            recorder = Recorder(
                repository=make_repository(provider_name="github_enterprise", web_base_url=upstream.url)
            )
            response = request(make_server(recorder, GitRelay()), signed_grant())
        assert_refused(response, 500, "TLS certificate")
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "resource_certificate_invalid"})
        ]
        assert upstream.requests == []

    def test_token_supplier_raising_a_coded_error(self):
        # e.g. Sentry failing to reach the control silo for a token: the supplier says the failure may pass, and
        # GitServer answers with a 503, which the client retries.
        recorder = Recorder(token_error=ResourceServiceUnavailable())
        server = make_server(recorder)
        assert_refused(request(server, signed_grant()), 503, "temporarily unavailable")
        server.relay.forward.assert_not_called()  # type: ignore[attr-defined]
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "resource_service_unavailable"})
        ]
        assert recorder.error_codes == ["resource_service_unavailable"]
        assert recorder.errors[0][1] == {
            "repository_id": "5",
            "organization_id": "1",
            "referrer": REFERRER,
            "operation": "fetch",
            "provider": "github",
            "remote_host": "github.com",
        }

    def test_token_supplier_raising_another_error(self):
        recorder = Recorder(token_error=ConnectionError("control silo unreachable"))
        with pytest.raises(ConnectionError):
            request(make_server(recorder), signed_grant())
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "unhandled_exception"})
        ]
        assert recorder.errors == []

    def test_provider_rejecting_the_token(self):
        # Passed on, a 401 would make git ask the sandboxed client for credentials.
        adapters: list[ClosingAdapter] = []

        def adapter() -> ClosingAdapter:
            adapters.append(ClosingAdapter())
            return adapters[-1]

        with running_upstream() as upstream:
            upstream.handler = lambda h: h.respond(401, b"Bad credentials")
            recorder = Recorder(
                repository=make_repository(provider_name="github_enterprise", web_base_url=upstream.url)
            )
            relay = GitRelay(adapter=adapter, ca_bundle=upstream.ca_bundle)
            response = request(make_server(recorder, relay), signed_grant())
        assert_refused(response, 502, "rejected Sentry's credentials")
        # The provider's unread response is closed with its connection.
        assert [a.closed for a in adapters] == [True]
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_token_rejected"})
        ]
        assert recorder.error_codes == ["git_token_rejected"]
        assert recorder.errors[0][1] == {
            "repository_id": "5",
            "organization_id": "1",
            "referrer": REFERRER,
            "operation": "fetch",
            "provider": "github_enterprise",
            "remote_host": urlsplit(upstream.url).netloc,
        }

    @pytest.mark.parametrize("status", [301, 403, 404, 500])
    def test_provider_refusing_the_request_is_passed_on_and_counted_as_failed(self, status):
        # e.g. GitHub's 404 for a repository the installation cannot see; git shows the client its message.
        recorder = Recorder()
        response = request(
            make_server(recorder, relay_returning(chunks(b"Repository not found."), status)), signed_grant()
        )
        assert response.status_code == status
        assert b"".join(response.content) == b"Repository not found."
        response.content.close()  # type: ignore[attr-defined]
        assert recorder.counts == [
            (
                "sentry.scm.git.request.failed",
                {
                    "referrer": REFERRER,
                    "operation": "fetch",
                    "provider": "github",
                    "status": str(status),
                    "code": "provider_error",
                },
            )
        ]

    def test_client_closing_its_request_is_counted_but_not_reported(self):
        relay = MagicMock(spec=GitRelay)
        relay.forward.side_effect = ClientClosedRequest()
        recorder = Recorder()
        assert_refused(request(make_server(recorder, relay), signed_grant()), 499, "")
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "client_closed_request"})
        ]
        assert recorder.errors == []

    def test_unexpected_error_code_is_a_server_error(self):
        relay = MagicMock(spec=GitRelay)
        relay.forward.side_effect = RateLimitExceeded()
        assert_refused(request(make_server(Recorder(), relay), signed_grant()), 500, "")

    def test_no_refusal_is_a_401(self):
        # On a 401 git asks the sandboxed client for credentials.
        assert 401 not in _STATUS.values()

    def test_other_errors_reach_the_caller(self):
        # Sentry's view answers these the way it answers them elsewhere, e.g. an adapter's error that the relay's
        # map_error leaves alone.
        relay = MagicMock(spec=GitRelay)
        relay.forward.side_effect = HostRefused()
        recorder = Recorder()
        with pytest.raises(HostRefused):
            request(make_server(recorder, relay), signed_grant())
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "unhandled_exception"})
        ]
        # The caller reports it.
        assert recorder.errors == []

    def test_counts_bytes_each_way_end_to_end(self):
        with running_upstream() as upstream:
            recorder = Recorder(
                repository=make_repository(provider_name="github_enterprise", web_base_url=upstream.url)
            )
            relay = GitRelay(ca_bundle=upstream.ca_bundle)
            response = request(
                make_server(recorder, relay),
                signed_grant(),
                method="POST",
                route="git-upload-pack",
                query="",
                headers={"Content-Length": "8"},
                body=io.BytesIO(b"00000000"),
            )
            assert b"".join(response.content) == b"00000000"  # The fake upstream echoes the body.
        assert recorder.bytes == {
            ("sentry.scm.git.request_size", "fetch"): 8,
            ("sentry.scm.git.response_size", "fetch"): 8,
        }

    def test_relays_end_to_end(self):
        with running_upstream() as upstream:
            recorder = Recorder(
                repository=make_repository(provider_name="github_enterprise", web_base_url=upstream.url)
            )
            relay = GitRelay(ca_bundle=upstream.ca_bundle)
            response = request(make_server(recorder, relay), signed_grant())
            assert response.status_code == 200
            b"".join(response.content)
        [received] = upstream.requests
        assert received.path == "/getsentry/sentry.git/info/refs?service=git-upload-pack"
        assert received.headers["Authorization"] == basic_auth("x-access-token", TOKEN.reveal())
        assert GRANT_HEADER not in received.headers

    def test_provider_cutting_off_the_body_end_to_end(self):
        def handler(h: UpstreamHandler) -> None:
            h.start_chunked(200)
            h.write_chunk(b"first")
            h.wfile.write(b"%x\r\n" % (2 * len(PARTIAL_PACK)) + PARTIAL_PACK)
            h.wfile.flush()
            # See test_git_relay's test_provider_cutting_off_the_body.
            with contextlib.suppress(ssl.SSLError):
                h.connection.unwrap()  # type: ignore[attr-defined]
            h.close_connection = True

        with running_upstream() as upstream:
            upstream.handler = handler
            recorder = Recorder(
                repository=make_repository(provider_name="github_enterprise", web_base_url=upstream.url)
            )
            content = request(make_server(recorder, GitRelay(ca_bundle=upstream.ca_bundle)), signed_grant()).content
            assert next(content) == b"first"
            with pytest.raises(ResourceServiceUnavailable) as exc_info:
                next(content)
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__suppress_context__
        assert_not_reported(exc_info.value, PARTIAL_PACK[:32])
        [(error, context)] = recorder.errors
        assert error is exc_info.value
        assert set(context) == {"repository_id", "organization_id", "referrer", "operation", "provider", "remote_host"}
        assert [tags["code"] for _, tags in recorder.counts] == ["stream_interrupted"]


class TestKeptOutOfErrorReports:
    """What GitServer passes to emit_error or raises is reported to Sentry, with every frame's local variables."""

    @pytest.mark.parametrize("header", [GRANT_HEADER, GRANT_HEADER.lower()])
    def test_relay_failure_leaves_out_the_grant(self, header):
        recorder = Recorder(
            repository=make_repository(provider_name="github_enterprise", web_base_url="https://127.0.0.1:1")
        )
        grant = signed_grant()
        request(make_server(recorder, GitRelay(timeout=(1, 1))), None, headers={header: grant})
        [(error, _)] = recorder.errors
        # Failed after the grant check, in the relay.
        assert error.code != "git_invalid_grant"  # type: ignore[attr-defined]
        assert_not_in_frames(error, grant)

    def test_relay_failure_leaves_out_the_provider_token(self):
        recorder = Recorder(
            repository=make_repository(provider_name="github_enterprise", web_base_url="https://127.0.0.1:1")
        )
        request(make_server(recorder, GitRelay(timeout=(1, 1))), signed_grant())
        [(error, _)] = recorder.errors
        assert error.code == "resource_service_unavailable"  # type: ignore[attr-defined]
        assert_not_in_frames(error, TOKEN.reveal())
        # Not because the frames dropped it: both hold it, masked.
        assert reported_local(error, "handle", "token") == "[Filtered]"
        assert reported_local(error, "forward", "token") == "[Filtered]"

    def test_rejected_token_is_left_out(self):
        recorder = Recorder()
        request(make_server(recorder, relay_returning(chunks(b"Bad credentials"), 401)), signed_grant())
        [(error, _)] = recorder.errors
        assert error.code == "git_token_rejected"  # type: ignore[attr-defined]
        assert_not_in_frames(error, TOKEN.reveal())
        assert reported_local(error, "handle", "token") == "[Filtered]"

    def test_token_that_is_not_a_secret_is_refused_and_left_out(self):
        # A plain string from code the type checker does not see, which the caller would report with its frames.
        recorder = Recorder(token=TOKEN.reveal())  # type: ignore[arg-type]
        server = make_server(recorder)
        with pytest.raises(TypeError, match=r"^get_token must return an scm\.Secret, not str\.") as exc_info:
            request(server, signed_grant())
        assert TOKEN.reveal() not in str(exc_info.value)
        assert_not_in_frames(exc_info.value, TOKEN.reveal())
        server.relay.forward.assert_not_called()  # type: ignore[attr-defined]
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "unhandled_exception"})
        ]


PUSH_GRANT = sign_grant(KEY.private, make_grant(rules=[PushRule(repository=5, branches=["seer/fix"])]))


def push_body(ref: str, capabilities: str = "report-status side-band-64k") -> bytes:
    return make_push_body((OLD_ID, NEW_ID, ref), capabilities=capabilities)


class Unreliable(io.BytesIO):
    def read(self, size: int | None = -1, /) -> bytes:
        raise ConnectionResetError()


class TestPushRules:
    """A push under a push rule reaches the provider only if the rule allows every ref it updates."""

    def send(self, server: GitServer, body: Readable, headers: dict[str, str] | None = None) -> StreamResponse:
        return request(
            server, PUSH_GRANT, method="POST", route="git-receive-pack", query="", headers=headers, body=body
        )

    @pytest.mark.parametrize("sized", [True, False], ids=["content-length", "chunked"])
    def test_listed_branch_end_to_end(self, sized):
        body = push_body("refs/heads/seer/fix")
        with running_upstream() as upstream:
            recorder = Recorder(
                repository=make_repository(provider_name="github_enterprise", web_base_url=upstream.url)
            )
            response = self.send(
                make_server(recorder, GitRelay(ca_bundle=upstream.ca_bundle)),
                io.BytesIO(body),
                headers={"Content-Length": str(len(body))} if sized else None,
            )
            # The fake upstream echoes the body, so the provider got the updates the server read and the pack after.
            assert b"".join(response.content) == body
        assert recorder.token_lookups == [(recorder.repository, "push")]
        assert recorder.bytes[("sentry.scm.git.request_size", "push")] == len(body)

    def test_probe(self):
        recorder = Recorder()
        server = make_server(recorder)
        assert self.send(server, io.BytesIO(b"0000")).status_code == 200
        assert server.relay.forward.call_args.kwargs["body"].read() == b"0000"  # type: ignore[attr-defined]

    def test_info_refs(self):
        recorder = Recorder()
        response = request(make_server(recorder), PUSH_GRANT, query="service=git-receive-pack")
        assert b"".join(response.content) == b"refs"

    def test_unlisted_branch_gets_a_report(self):
        recorder = Recorder()
        server = make_server(recorder)
        body = io.BytesIO(push_body("refs/heads/main"))
        response = self.send(server, body)
        assert response.status_code == 200
        assert response.headers["Content-Type"] == "application/x-git-receive-pack-result"
        report = b"".join(response.content)
        assert int(response.headers["Content-Length"]) == len(report)
        assert report == (
            pkt(
                b"\1"
                + pkt(b"unpack ok\n")
                + pkt(b"ng refs/heads/main the git grant does not cover this branch\n")
                + b"0000"
            )
            + b"0000"
        )
        # The pack is read to the end, so git gets to read the report rather than a broken pipe.
        assert body.read() == b""
        assert recorder.repository_lookups == []
        assert recorder.token_lookups == []
        server.relay.forward.assert_not_called()  # type: ignore[attr-defined]
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_operation_not_granted"})
        ]
        [(error, context)] = recorder.errors
        assert error.detail == (  # type: ignore[attr-defined]
            "The git grant does not allow this push: refs/heads/main (the git grant does not cover this branch)."
        )
        assert context == {"repository_id": "5", "organization_id": "1", "referrer": REFERRER, "operation": "push"}

    @pytest.mark.parametrize(
        "ref,old_id,new_id,reason",
        [
            ("refs/tags/v1", OLD_ID, NEW_ID, "does not cover this tag"),
            ("refs/notes/commits", OLD_ID, NEW_ID, "allows pushing branches and tags only"),
            ("refs/heads/seer/fix", OLD_ID, "0" * 40, "does not allow deleting a branch"),
        ],
    )
    def test_other_refused_updates(self, ref, old_id, new_id, reason):
        body = make_push_body((old_id, new_id, ref), capabilities="report-status")
        assert reason.encode() in b"".join(self.send(make_server(Recorder()), io.BytesIO(body)).content)

    def test_no_body(self):
        # Refused rather than relayed unchecked.
        recorder = Recorder()
        server = make_server(recorder)
        response = request(server, PUSH_GRANT, method="POST", route="git-receive-pack", query="", body=None)
        assert_refused(response, 400, "The push has no body.")
        assert recorder.repository_lookups == []
        server.relay.forward.assert_not_called()  # type: ignore[attr-defined]

    def test_signed_push_on_a_side_band(self):
        body = pkt(b"push-cert\0report-status side-band-64k") + pkt(b"certificate version 0.1\n") + b"0000"
        response = self.send(make_server(Recorder()), io.BytesIO(body))
        assert response.status_code == 200
        assert b"".join(response.content) == pkt(b"\3The git endpoint does not relay signed pushes.\n") + b"0000"

    def test_create_only_pattern_and_listed_branch(self):
        grant = sign_grant(
            KEY.private,
            make_grant(
                rules=[
                    PushRule(repository=5, branch_patterns=["seer/.+"], create_only=True),
                    PushRule(repository=5, branches=["seer/fix"]),
                ]
            ),
        )
        server = make_server(Recorder())
        for body in (
            make_push_body(("0" * 40, NEW_ID, "refs/heads/seer/next")),
            make_push_body((OLD_ID, NEW_ID, "refs/heads/seer/fix")),
        ):
            response = request(server, grant, method="POST", route="git-receive-pack", query="", body=io.BytesIO(body))
            assert response.status_code == 200
        assert server.relay.forward.call_count == 2  # type: ignore[attr-defined]
        refused = make_push_body((OLD_ID, NEW_ID, "refs/heads/seer/next"), capabilities="report-status")
        response = request(server, grant, method="POST", route="git-receive-pack", query="", body=io.BytesIO(refused))
        assert b"the git grant allows only creating this branch" in b"".join(response.content)

    def test_client_that_asked_for_no_report(self):
        recorder = Recorder()
        body = io.BytesIO(push_body("refs/heads/main", capabilities="side-band-64k"))
        assert_refused(self.send(make_server(recorder), body), 403, "does not allow this push: refs/heads/main")
        assert body.read() == b""

    def test_malformed(self):
        recorder = Recorder()
        assert_refused(self.send(make_server(recorder), io.BytesIO(b"garbage")), 400, "not pkt-lines")
        assert recorder.repository_lookups == []
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_malformed_request_body"})
        ]

    def test_compressed(self):
        response = self.send(
            make_server(Recorder()), io.BytesIO(push_body("refs/heads/seer/fix")), headers={"Content-Encoding": "gzip"}
        )
        assert_refused(response, 400, "content-encoding header holds a value git doesn't send")

    def test_client_closes_while_sending_its_updates(self):
        recorder = Recorder()
        response = self.send(make_server(recorder), Unreliable())
        assert response.status_code == 499
        assert recorder.errors == []

    def test_version_1_push_grant_is_refused(self):
        recorder = Recorder()
        server = make_server(recorder)
        grant = jwt.encode(VERSION_1_PUSH_CLAIMS, KEY.key, algorithm="EdDSA", headers={"kid": key_id(KEY.public)})
        body = io.BytesIO(push_body("refs/heads/main"))
        response = request(server, grant, method="POST", route="git-receive-pack", query="", body=body)
        assert_refused(response, 403, "not version 2")
        assert recorder.token_lookups == []
        server.relay.forward.assert_not_called()  # type: ignore[attr-defined]


FETCH_ROUTES = [("GET", "info/refs", "service=git-upload-pack"), ("POST", "git-upload-pack", "")]
PUSH_ROUTES = [("GET", "info/refs", "service=git-receive-pack"), ("POST", "git-receive-pack", "")]
FETCH_ANY = FetchRule(repository=5, any_object=True)
PUSH_BRANCH = PushRule(repository=5, branches=["seer/fix"])


class TestAuthorize:
    @pytest.mark.parametrize("route", FETCH_ROUTES)
    def test_fetch_rule_reaches_fetch_routes(self, route):
        assert _authorize(make_grant(rules=[FETCH_ANY]), 5, *route) == "fetch"

    @pytest.mark.parametrize("route", PUSH_ROUTES)
    def test_push_rule_reaches_push_routes(self, route):
        # check_push then keeps the push to the rule's branches.
        assert _authorize(make_grant(rules=[PUSH_BRANCH]), 5, *route) == "push"

    @pytest.mark.parametrize("route", PUSH_ROUTES)
    def test_fetch_rule_cannot_reach_push_routes(self, route):
        with pytest.raises(GitOperationNotGranted, match="allows fetch on this repository, not push"):
            _authorize(make_grant(rules=[FETCH_ANY]), 5, *route)

    @pytest.mark.parametrize("route", FETCH_ROUTES)
    def test_push_rule_cannot_reach_fetch_routes(self, route):
        with pytest.raises(GitOperationNotGranted, match="allows push on this repository, not fetch"):
            _authorize(make_grant(rules=[PUSH_BRANCH]), 5, *route)

    def test_rule_for_another_repository_does_not_apply(self):
        grant = make_grant(rules=[FETCH_ANY, PushRule(repository=6, branches=["seer/fix"])])
        with pytest.raises(GitOperationNotGranted, match="allows fetch on this repository, not push"):
            _authorize(grant, 5, "POST", "git-receive-pack", "")

    def test_any_of_several_rules(self):
        grant = make_grant(
            rules=[
                FetchRule(repository=5, branches=["main"]),
                FETCH_ANY,
                PUSH_BRANCH,
                PushRule(repository=5, branch_patterns=["seer/.+"], create_only=True),
            ]
        )
        assert _authorize(grant, 5, "POST", "git-upload-pack", "") == "fetch"
        assert _authorize(grant, 5, "POST", "git-receive-pack", "") == "push"

    @pytest.mark.parametrize("route", FETCH_ROUTES)
    @pytest.mark.parametrize(
        "refs",
        [{"branches": ["main"]}, {"tags": ["v1"]}, {"tag_patterns": ["v.+"]}],
        ids=["branches", "tags", "tag-patterns"],
    )
    def test_fetch_rule_that_names_refs_reaches_fetch_routes(self, route, refs):
        # check_fetch then keeps the fetch to the rule's branches and tags.
        assert _authorize(make_grant(rules=[FetchRule(repository=5, **refs)]), 5, *route) == "fetch"

    @pytest.mark.parametrize(
        "method,route,query",
        [
            ("GET", "info/refs", ""),
            ("GET", "info/refs", "service=git-upload-pack&x=1"),
            ("GET", "info/refs", "service=git-upload-archive"),
            ("POST", "info/refs", "service=git-upload-pack"),
            ("GET", "git-upload-pack", ""),
            ("POST", "git-upload-pack", "service=git-upload-pack"),
            ("post", "git-upload-pack", ""),
            ("POST", "git-upload-archive", ""),
            ("POST", "info/lfs/objects/batch", ""),
            ("GET", "HEAD", ""),
            ("GET", "objects/info/packs", ""),
            ("GET", "../info/refs", "service=git-upload-pack"),
            ("POST", "/git-upload-pack", ""),
        ],
    )
    def test_routes_that_are_not_git(self, method, route, query):
        with pytest.raises(GitRouteNotSupported, match="not a git fetch or push route"):
            _authorize(make_grant(rules=[FETCH_ANY, PUSH_BRANCH]), 5, method, route, query)

    def test_repository_not_in_grant(self):
        with pytest.raises(GitRepositoryNotGranted, match="does not cover this repository"):
            _authorize(make_grant(), 6, "POST", "git-upload-pack", "")

    def test_repository_named_another_way_is_not_in_grant(self):
        # The rule and the request must name a repository the same way, since matching a database id to a provider
        # id would mean resolving every repository the grant names.
        grant = make_grant(rules=[FetchRule(repository=("github", "123"), any_object=True)])
        with pytest.raises(GitRepositoryNotGranted):
            _authorize(grant, 5, "POST", "git-upload-pack", "")
        assert _authorize(grant, ("github", "123"), "POST", "git-upload-pack", "") == "fetch"

    def test_any_repository_with_a_rule(self):
        grant = make_grant(
            rules=[
                FetchRule(repository=repository, any_object=True) for repository in (5, 6, ("gitlab", "gitlab.com:7"))
            ]
        )
        assert _authorize(grant, 6, "POST", "git-upload-pack", "") == "fetch"
        assert _authorize(grant, ("gitlab", "gitlab.com:7"), "POST", "git-upload-pack", "") == "fetch"


MAIN = "a" * 40
FIX = "b" * 40
SECRET = "c" * 40
BRANCH_FETCH = FetchRule(repository=5, branches=["main", "seer/fix"])
BRANCH_RULES = [BRANCH_FETCH, PushRule(repository=5, branches=["seer/fix"])]
BRANCH_GRANT = sign_grant(KEY.private, make_grant(rules=BRANCH_RULES))
V2_POST = {"Git-Protocol": "version=2", "Content-Type": "application/x-git-upload-pack-request"}
CAPABILITY_LINES = ("version 2", "ls-refs=unborn", "fetch=shallow wait-for-done filter")
CAPABILITIES = SERVICE_HEADER + pkt_lines(*CAPABILITY_LINES, "bundle-uri")
PACK_RESPONSE = pkt(b"packfile\n") + pkt(b"\1PACK") + b"0000"


class FakeUploadPack:
    """A provider's protocol version 2 upload-pack: its capabilities, ls-refs of ``refs``, and a pack for a fetch."""

    def __init__(self) -> None:
        self.refs = {"HEAD": MAIN, "refs/heads/main": MAIN, "refs/heads/seer/fix": FIX, "refs/heads/secret": SECRET}
        self.ls_refs_status = 200

    def __call__(self, handler: UpstreamHandler) -> None:
        body = b"".join(handler.body_chunks())
        handler.record(body)
        if "receive-pack" in handler.path:
            handler.respond(200, b"0000", {"Content-Type": "application/x-git-receive-pack-result"})
            return
        if handler.command == "GET":
            handler.respond(200, CAPABILITIES, {"Content-Type": "application/x-git-upload-pack-advertisement"})
            return
        data = gzip.decompress(body) if handler.headers.get("Content-Encoding") == "gzip" else body
        if b"command=fetch" in data:
            handler.respond(200, PACK_RESPONSE, {"Content-Type": "application/x-git-upload-pack-result"})
            return
        prefixes = [prefix.decode() for prefix in re.findall(rb"ref-prefix ([^\n]+)\n", data)]
        listed = [
            f"{object_id} {name}" + (" symref-target:refs/heads/main" if name == "HEAD" else "")
            for name, object_id in self.refs.items()
            if not prefixes or any(name.startswith(prefix) for prefix in prefixes)
        ]
        handler.respond(
            self.ls_refs_status, pkt_lines(*listed), {"Content-Type": "application/x-git-upload-pack-result"}
        )


@contextlib.contextmanager
def branch_rules_upstream() -> Generator[tuple[FakeUploadPack, Recorder, GitServer, list]]:
    provider = FakeUploadPack()
    with running_upstream() as upstream:
        upstream.handler = provider
        recorder = Recorder(repository=make_repository(provider_name="github_enterprise", web_base_url=upstream.url))
        yield provider, recorder, make_server(recorder, GitRelay(ca_bundle=upstream.ca_bundle)), upstream.requests


def upload_pack(
    server: GitServer, body: bytes, headers: dict[str, str] | None = None, grant: str = BRANCH_GRANT
) -> StreamResponse:
    return request(
        server,
        grant,
        method="POST",
        route="git-upload-pack",
        query="",
        headers=V2_POST | (headers or {}),
        body=io.BytesIO(body),
    )


CLONE = make_fetch_body("fetch", "thin-pack", "ofs-delta", "deepen 4", f"want {MAIN}", "done")
REFS_REQUEST = refs_request([BRANCH_FETCH], "sha1")
EVERY_BRANCH = pkt_lines(
    f"{MAIN} HEAD symref-target:refs/heads/main",
    f"{MAIN} refs/heads/main",
    f"{FIX} refs/heads/seer/fix",
    f"{SECRET} refs/heads/secret",
)


class TestFetchRules:
    """A fetch under fetch rules that name branches reaches the provider only for the tips of those branches."""

    def test_clone(self):
        with branch_rules_upstream() as (_, recorder, server, upstream_requests):
            capabilities = request(server, BRANCH_GRANT, headers={"Git-Protocol": "version=2"})
            listed = upload_pack(server, make_fetch_body("ls-refs", "symrefs", "peel", "unborn"))
            fetched = upload_pack(server, CLONE)
            # The provider's bundle-uri is left out, so git doesn't ask for it.
            assert b"".join(capabilities.content) == pkt_lines(*CAPABILITY_LINES)
            assert b"".join(listed.content) == EVERY_BRANCH
            assert b"".join(fetched.content) == PACK_RESPONSE
        # The relay's own ls-refs answered the client's, and listed the tips again before the fetch went on, as the
        # client sent it.
        assert [received.body for received in upstream_requests[1:]] == [
            refs_request([BRANCH_FETCH], "sha1", unborn=True),
            REFS_REQUEST,
            CLONE,
        ]
        assert upstream_requests[1].headers["Accept-Encoding"] == "identity"
        assert [name for name, _ in recorder.counts] == ["sentry.scm.git.request.succeeded"] * 3

    def test_want_that_is_not_a_tip(self):
        with branch_rules_upstream() as (_, recorder, server, upstream_requests):
            body = make_fetch_body("fetch", f"want {MAIN}", f"want {SECRET}", "done")
            response = upload_pack(server, body)
            assert response.status_code == 200
            assert response.headers["Content-Type"] == "application/x-git-upload-pack-result"
            report = b"".join(response.content)
        refusal = f"ERR The git grant does not cover the branch secret, so it does not allow fetching its tip {SECRET}."
        assert refusal.encode() in report
        # Only the relay's ls-refs reached the provider.
        assert [received.body for received in upstream_requests] == [REFS_REQUEST]
        assert recorder.counts == [
            ("sentry.scm.git.request.failed", {"referrer": REFERRER, "code": "git_operation_not_granted"})
        ]
        assert recorder.errors[0][1]["operation"] == "fetch"

    def test_unshallow_reaches_the_provider_with_a_finite_depth(self):
        # git fetch --unshallow. Under a finite depth, upload-pack doesn't deepen a forged shallow commit the wants
        # don't reach.
        body = make_fetch_body("fetch", f"want {MAIN}", f"shallow {SECRET}", "deepen 2147483647", "done")
        with branch_rules_upstream() as (_, recorder, server, upstream_requests):
            assert b"".join(upload_pack(server, body).content) == PACK_RESPONSE
        assert upstream_requests[-1].body == make_fetch_body(
            "fetch", f"want {MAIN}", f"shallow {SECRET}", "deepen 2147483646", "done"
        )
        assert [name for name, _ in recorder.counts] == ["sentry.scm.git.request.succeeded"]

    def test_refused_argument_never_reaches_the_provider(self):
        recorder = Recorder()
        server = make_server(recorder)
        body = make_fetch_body("fetch", f"want {MAIN}", f"shallow {SECRET}", "deepen 1", "deepen-relative", "done")
        response = upload_pack(server, body)
        assert response.status_code == 200
        assert b"ERR The git endpoint does not relay a fetch that deepens from" in b"".join(response.content)
        assert recorder.repository_lookups == []
        assert recorder.token_lookups == []
        server.relay.forward.assert_not_called()  # type: ignore[attr-defined]

    def test_ls_refs_lists_every_branch_whatever_the_client_asks(self):
        with branch_rules_upstream() as (provider, _, server, upstream_requests):
            provider.refs["refs/tags/v1"] = "e" * 40
            body = make_fetch_body("ls-refs", "ref-prefix refs/heads/main", "exclude refs/heads/main")
            listed = upload_pack(server, body)
            assert b"".join(listed.content) == EVERY_BRANCH
        assert [received.body for received in upstream_requests] == [REFS_REQUEST]

    def test_have_of_a_tip_the_rules_dont_cover_never_reaches_the_provider(self):
        with branch_rules_upstream() as (_, _, server, upstream_requests):
            body = make_fetch_body("fetch", f"want {MAIN}", f"have {SECRET}", f"have {FIX}", "done")
            assert b"".join(upload_pack(server, body).content) == PACK_RESPONSE
        assert upstream_requests[-1].body == make_fetch_body("fetch", f"want {MAIN}", f"have {FIX}", "done")

    def test_compressed_request_goes_on_decompressed(self):
        body = gzip.compress(CLONE)
        with branch_rules_upstream() as (_, _, server, upstream_requests):
            assert b"".join(upload_pack(server, body, {"Content-Encoding": "gzip"}).content) == PACK_RESPONSE
        assert upstream_requests[-1].body == CLONE
        assert "Content-Encoding" not in upstream_requests[-1].headers

    def test_each_fetch_lists_the_tips(self):
        moved = "d" * 40
        with branch_rules_upstream() as (provider, _, server, upstream_requests):
            upload_pack(server, CLONE)
            provider.refs["refs/heads/main"] = moved
            # A branch that moved shows at once, and the tip it moved from is no longer one.
            response = upload_pack(server, make_fetch_body("fetch", f"want {moved}", "done"))
            assert b"".join(response.content) == PACK_RESPONSE
            response = upload_pack(server, CLONE)
            assert b"ERR" in b"".join(response.content)
        assert [received.body for received in upstream_requests].count(REFS_REQUEST) == 3

    @pytest.mark.parametrize(
        "status,code,http_status",
        [(500, "resource_bad_gateway", 502), (401, "git_token_rejected", 502)],
    )
    @pytest.mark.parametrize("body", [CLONE, make_fetch_body("ls-refs", "symrefs")], ids=["fetch", "ls-refs"])
    def test_listing_refs_fails(self, body, status, code, http_status):
        with branch_rules_upstream() as (provider, recorder, server, upstream_requests):
            provider.ls_refs_status = status
            response = upload_pack(server, body)
        # A 401 passed on would make git ask for credentials.
        assert response.status_code == http_status
        assert recorder.error_codes == [code]
        assert [received.body for received in upstream_requests] == [REFS_REQUEST]

    def test_provider_that_answers_in_version_0(self):
        advertisement = SERVICE_HEADER + pkt_lines(f"{SECRET} refs/heads/secret")
        recorder = Recorder()
        server = make_server(recorder, relay_returning(chunks(advertisement)))
        response = request(server, BRANCH_GRANT, headers={"Git-Protocol": "version=2"})
        assert_refused(response, 404, "did not answer in git protocol version 2")

    def test_push_under_the_same_grant(self):
        body = push_body("refs/heads/seer/fix")
        with branch_rules_upstream() as (_, _, server, upstream_requests):
            response = request(
                server, BRANCH_GRANT, method="POST", route="git-receive-pack", query="", body=io.BytesIO(body)
            )
            assert response.status_code == 200
        assert len(upstream_requests) == 1

    def test_rule_for_any_object_relays_unread(self):
        # A grant with a rule for any object fetches as before: any protocol, every ref, no listing of tips.
        grant = sign_grant(KEY.private, make_grant(rules=[FETCH_ANY, *BRANCH_RULES]))
        with branch_rules_upstream() as (_, _, server, upstream_requests):
            capabilities = request(server, grant)
            listed = upload_pack(server, make_fetch_body("ls-refs"), grant=grant)
            fetched = upload_pack(
                server, make_fetch_body("fetch", f"want {SECRET}", "deepen-relative", "done"), grant=grant
            )
            assert b"".join(capabilities.content) == CAPABILITIES
            assert f"{SECRET} refs/heads/secret".encode() in b"".join(listed.content)
            assert b"".join(fetched.content) == PACK_RESPONSE
        assert REFS_REQUEST not in [received.body for received in upstream_requests]
