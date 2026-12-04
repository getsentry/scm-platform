from typing import ClassVar, Literal

type ErrorCode = Literal[
    "git_grant_expired",
    "git_invalid_grant",
    "git_malformed_request_body",
    "git_operation_not_granted",
    "git_provider_not_supported",
    "git_remote_not_https",
    "git_remote_refused",
    "git_repository_not_granted",
    "git_route_not_supported",
    "git_token_rejected",
    "git_token_unavailable",
    "installation_inactive",
    "installation_not_found",
    "malformed_external_id",
    "missing_repository_path",
    "path_is_directory",
    "path_is_not_directory",
    "provider_not_found",
    "rate_limit_exceeded",
    "readme_not_found",
    "repository_could_not_be_deserialized",
    "repository_inactive",
    "repository_not_found",
    "repository_organization_mismatch",
    "rpc_errors_could_not_be_deserialized",
    "rpc_invalid_grant",
    "rpc_invalid_path",
    "rpc_malformed_request_body",
    "rpc_malformed_request_headers",
    "rpc_request_too_large",
    "resource_bad_request",
    "resource_unauthorized",
    "resource_forbidden",
    "resource_not_found",
    "resource_conflict",
    "resource_unprocessable_content",
    "resource_server_error",
    "resource_bad_gateway",
    "resource_certificate_invalid",
    "resource_service_unavailable",
    "resource_gateway_timeout",
    "unexpected_response_format",
    "unhandled_exception",
    "draft_pull_request_not_supported",
    "invalid_check_run_state_transition",
    "stale_branch_head",
    "resource_gone",
    "client_closed_request",
]

ERROR_CODES: dict[ErrorCode, str] = {
    "git_grant_expired": "The git grant has expired.",
    "git_invalid_grant": "The git grant was missing, malformed or forged.",
    "git_malformed_request_body": "The request body is not one the git endpoint can read.",
    "git_operation_not_granted": "The git grant does not allow this operation.",
    "git_provider_not_supported": "The repository's provider has no git remote.",
    "git_remote_not_https": "The repository's git remote is not an https URL.",
    "git_remote_refused": "The repository's git remote is at an address Sentry does not connect to.",
    "git_repository_not_granted": "The git grant does not cover this repository.",
    "git_route_not_supported": "The request is not a git fetch or push.",
    "git_token_rejected": "The provider rejected Sentry's credentials for the repository.",
    "git_token_unavailable": "No provider token could be obtained for the repository.",
    "installation_inactive": "An integration was found but it is inactive.",
    "installation_not_found": "An integration could not be found for your organization.",
    "malformed_external_id": "The repository's external ID was malformed.",
    "missing_repository_path": "No path was given for the repository.",
    "path_is_directory": "The requested path is a directory, not a file.",
    "path_is_not_directory": "The requested path is not a directory.",
    "provider_not_found": "An unsupported integration provider was found.",
    "rate_limit_exceeded": "Exhausted allocated service-provider quota.",
    "readme_not_found": "The repository does not contain a README file.",
    "repository_could_not_be_deserialized": "The repository could not be deserialized.",
    "repository_inactive": "A repository was found but it is inactive.",
    "repository_not_found": "A repository could not be found.",
    "repository_organization_mismatch": "A repository was found but it did not belong to your organization.",
    "rpc_errors_could_not_be_deserialized": "The error response could not be deserialized.",
    "rpc_invalid_grant": "Invalid grant",
    "rpc_invalid_path": "The request path was invalid.",
    "rpc_malformed_request_body": "The request body was invalid.",
    "rpc_malformed_request_headers": "The request headers were invalid.",
    "rpc_request_too_large": "The request body exceeded the maximum allowed size.",
    "resource_bad_request": "An error response was received from the service-provider.",
    "resource_unauthorized": "Authentication required. Please provide a valid access token.",
    "resource_forbidden": "You are not authorized to access the requested service-provider resource.",
    "resource_not_found": "The requested resource could not be found on the service-provider.",
    "resource_conflict": "Request could not be processed because it conflicts with the target resource on the server.",
    "resource_unprocessable_content": "Request could not be processed.",
    "resource_server_error": "The service-provider encountered an internal error.",
    "resource_bad_gateway": "The service-provider returned an invalid response from an upstream gateway.",
    "resource_certificate_invalid": "The service-provider's TLS certificate could not be verified.",
    "resource_service_unavailable": "The service-provider is temporarily unavailable. The request can be retried.",
    "resource_gateway_timeout": "The service-provider did not respond in time. The request can be retried.",
    "unexpected_response_format": "The response format was in an unexpected format.",
    "unhandled_exception": "An unhandled exception occurred.",
    "draft_pull_request_not_supported": "Draft pull requests are not supported for this repository",
    "invalid_check_run_state_transition": "The requested check run state is not reachable from its current state.",
    "stale_branch_head": "The branch head is not the expected commit; a concurrent update moved it.",
    "resource_gone": "The target resource is no longer available at the origin server.",
    "client_closed_request": "The client closed the connection before the server answered the request.",
}


class SCMError(Exception):
    """Base class for every error raised by this library."""


class SCMCodedError(SCMError):
    """An error identified by a stable, serializable :data:`ErrorCode`.

    Each error code has a dedicated subclass (e.g. :class:`RepositoryNotFound`).
    Raising the concrete subclass gives callers first-class exception handling
    (``except RepositoryNotFound:``) and integrates cleanly with Sentry, while
    the underlying ``code`` keeps the error serializable across an RPC boundary.

    Subclasses register themselves by their class-level ``code``. Use
    :meth:`from_code` to reconstruct the appropriate subclass from a wire code.

    The base class may still be instantiated directly with an explicit
    ``code=`` for backwards compatibility, but prefer the concrete subclass.
    """

    code: ErrorCode

    #: Maps every known error code to its concrete exception subclass.
    _registry: ClassVar[dict[ErrorCode, type["SCMCodedError"]]] = {}

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        code = cls.__dict__.get("code")
        if code is not None:
            SCMCodedError._registry[code] = cls

    def __init__(self, *, code: ErrorCode | None = None, detail: str | None = None, **kwargs) -> None:
        if code is not None:
            self.code = code
        if not hasattr(self, "code"):
            raise TypeError(f"{type(self).__name__} requires an error 'code'.")

        self.message = detail or ERROR_CODES[self.code]
        self.detail = detail or ERROR_CODES[self.code]
        self.extra_attributes = kwargs
        super().__init__(self.message)

    @classmethod
    def from_code(cls, code: ErrorCode, detail: str | None = None) -> "SCMCodedError":
        """Reconstruct the concrete exception for ``code`` (used on the receiving side of an RPC)."""
        error_cls = SCMCodedError._registry.get(code)
        if error_cls is None:
            return SCMCodedError(code=code, detail=detail)
        return error_cls(detail=detail)


class GitGrantKeyError(SCMError, ValueError):
    """A git grant key is missing or unusable: the signer's private key, or one of the verifier's public keys.

    The key is the server's configuration, so a bad one is the server's fault rather than the client's. Unlike the
    git endpoint's refusals it is not an :class:`SCMCodedError`: ``verify_grant`` raises it instead of refusing the
    grant, and ``GitServer`` raises it when it is built instead of answering requests with it. It is a
    ``ValueError``, so code that catches one still catches it. Its message names a key by its role or by its place in
    the list, and never quotes it.
    """


class GitSCMCodedError(SCMCodedError):
    """Base class for the errors of the git endpoint (``scm.git``), so a caller can catch them all at once."""


class GitGrantExpired(GitSCMCodedError):
    code = "git_grant_expired"


class GitInvalidGrant(GitSCMCodedError):
    code = "git_invalid_grant"


class GitMalformedRequestBody(GitSCMCodedError):
    code = "git_malformed_request_body"


class GitOperationNotGranted(GitSCMCodedError):
    code = "git_operation_not_granted"


class GitProviderNotSupported(GitSCMCodedError):
    code = "git_provider_not_supported"


class GitRemoteNotHttps(GitSCMCodedError):
    code = "git_remote_not_https"


class GitRemoteRefused(GitSCMCodedError):
    code = "git_remote_refused"


class GitRepositoryNotGranted(GitSCMCodedError):
    code = "git_repository_not_granted"


class GitRouteNotSupported(GitSCMCodedError):
    code = "git_route_not_supported"


class GitTokenRejected(GitSCMCodedError):
    code = "git_token_rejected"


class GitTokenUnavailable(GitSCMCodedError):
    code = "git_token_unavailable"


class InstallationInactive(SCMCodedError):
    code = "installation_inactive"


class InstallationNotFound(SCMCodedError):
    code = "installation_not_found"


class MalformedExternalId(SCMCodedError):
    code = "malformed_external_id"


class MissingRepositoryPath(SCMCodedError):
    code = "missing_repository_path"


class PathIsDirectory(SCMCodedError):
    code = "path_is_directory"


class PathIsNotDirectory(SCMCodedError):
    code = "path_is_not_directory"


class ProviderNotFound(SCMCodedError):
    code = "provider_not_found"


class RateLimitExceeded(SCMCodedError):
    code = "rate_limit_exceeded"


class ReadmeNotFound(SCMCodedError):
    code = "readme_not_found"


class RepositoryCouldNotBeDeserialized(SCMCodedError):
    code = "repository_could_not_be_deserialized"


class RepositoryInactive(SCMCodedError):
    code = "repository_inactive"


class RepositoryNotFound(SCMCodedError):
    code = "repository_not_found"


class RepositoryOrganizationMismatch(SCMCodedError):
    code = "repository_organization_mismatch"


class RpcErrorsCouldNotBeDeserialized(SCMCodedError):
    code = "rpc_errors_could_not_be_deserialized"


class RpcInvalidGrant(SCMCodedError):
    code = "rpc_invalid_grant"


class RpcInvalidPath(SCMCodedError):
    code = "rpc_invalid_path"


class RpcMalformedRequestBody(SCMCodedError):
    code = "rpc_malformed_request_body"


class RpcMalformedRequestHeaders(SCMCodedError):
    code = "rpc_malformed_request_headers"


class RpcRequestTooLarge(SCMCodedError):
    code = "rpc_request_too_large"


class ResourceBadRequest(SCMCodedError):
    code = "resource_bad_request"


class ResourceUnauthorized(SCMCodedError):
    code = "resource_unauthorized"


class ResourceForbidden(SCMCodedError):
    code = "resource_forbidden"


class ResourceNotFound(SCMCodedError):
    code = "resource_not_found"


class ResourceConflict(SCMCodedError):
    code = "resource_conflict"


class ResourceGone(SCMCodedError):
    code = "resource_gone"


class ClientClosedRequest(SCMCodedError):
    code = "client_closed_request"


class ResourceUnprocessableContent(SCMCodedError):
    code = "resource_unprocessable_content"


class ResourceServerError(SCMCodedError):
    code = "resource_server_error"


class ResourceBadGateway(SCMCodedError):
    code = "resource_bad_gateway"


class ResourceCertificateInvalid(SCMCodedError):
    code = "resource_certificate_invalid"


class ResourceServiceUnavailable(SCMCodedError):
    code = "resource_service_unavailable"


class ResourceGatewayTimeout(SCMCodedError):
    code = "resource_gateway_timeout"


class UnexpectedResponseFormat(SCMCodedError):
    code = "unexpected_response_format"


class UnhandledException(SCMCodedError):
    code = "unhandled_exception"


class DraftPullRequestNotSupported(SCMCodedError):
    code = "draft_pull_request_not_supported"


class InvalidCheckRunStateTransition(SCMCodedError):
    code = "invalid_check_run_state_transition"


class StaleBranchHead(SCMCodedError):
    """A compare-and-swap write lost: the branch head was not the caller's ``expected_head_sha``.

    Raised by ``create_commit(expected_head_sha=...)``. On GitLab the check is
    not atomic, so this error can be raised *after* the commit was created —
    see :meth:`scm.actions.create_commit`.
    """

    code = "stale_branch_head"


# Maps a service-provider HTTP error status onto a concrete error class.
_STATUS_TO_ERROR: dict[int, type[SCMCodedError]] = {
    400: ResourceBadRequest,
    401: ResourceUnauthorized,
    403: ResourceForbidden,
    404: ResourceNotFound,
    409: ResourceConflict,
    410: ResourceGone,
    499: ClientClosedRequest,
    422: ResourceUnprocessableContent,
    429: RateLimitExceeded,
    500: ResourceServerError,
    502: ResourceBadGateway,
    503: ResourceServiceUnavailable,
    504: ResourceGatewayTimeout,
}


def error_class_for_status(status_code: int) -> type[SCMCodedError]:
    """Return the concrete error class modeling a service-provider HTTP error status.

    Unmapped statuses fall back to ``UnhandledException`` so callers can distinguish "the provider
    returned an error we model" from an unexpected response we treat as a defect.
    """
    return _STATUS_TO_ERROR.get(status_code, UnhandledException)
