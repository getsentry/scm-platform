import dataclasses

import msgspec

from scm.types import (
    Author,
    CommentAction,
    CommentEventData,
    CommentType,
    PullRequestAction,
    PullRequestBranch,
    PullRequestEventData,
)

# Approvals and change requests have no id, so they can't fill a pull request review event.
# pullrequest:updated fires for both edits and new commits, so it can't map to one action.
PULL_REQUEST_ACTIONS: dict[str, PullRequestAction] = {
    "pullrequest:created": "opened",
    "pullrequest:fulfilled": "closed",
    "pullrequest:rejected": "closed",
}

COMMENT_ACTIONS: dict[str, CommentAction] = {
    "pullrequest:comment_created": "created",
    "pullrequest:comment_updated": "edited",
    "pullrequest:comment_deleted": "deleted",
}


class BitbucketUser(msgspec.Struct, gc=False):
    uuid: str | None = None
    display_name: str | None = None
    nickname: str | None = None


class BitbucketBranch(msgspec.Struct, gc=False):
    name: str


class BitbucketCommit(msgspec.Struct, gc=False):
    hash: str


class BitbucketPullRequestEndpoint(msgspec.Struct, gc=False):
    branch: BitbucketBranch
    commit: BitbucketCommit | None = None


class BitbucketPullRequest(msgspec.Struct, gc=False):
    id: int
    title: str
    source: BitbucketPullRequestEndpoint
    destination: BitbucketPullRequestEndpoint
    description: str | None = None
    author: BitbucketUser | None = None
    draft: bool = False


class BitbucketRepository(msgspec.Struct, gc=False):
    uuid: str
    is_private: bool


class BitbucketPullRequestEvent(msgspec.Struct, gc=False):
    pullrequest: BitbucketPullRequest
    repository: BitbucketRepository


class BitbucketCommentContent(msgspec.Struct, gc=False):
    raw: str | None = None


class BitbucketComment(msgspec.Struct, gc=False):
    id: int
    content: BitbucketCommentContent
    user: BitbucketUser | None = None
    inline: dict[str, object] | None = None


class BitbucketCommentEvent(msgspec.Struct, gc=False):
    comment: BitbucketComment


pull_request_decoder = msgspec.json.Decoder(BitbucketPullRequestEvent)
comment_decoder = msgspec.json.Decoder(BitbucketCommentEvent)


@dataclasses.dataclass(frozen=True)
class PullRequestWebhookEvent:
    action: PullRequestAction
    pull_request: PullRequestEventData


@dataclasses.dataclass(frozen=True)
class CommentWebhookEvent:
    action: CommentAction
    comment_type: CommentType
    comment: CommentEventData


type WebhookEvent = PullRequestWebhookEvent | CommentWebhookEvent


def map_user(user: BitbucketUser | None) -> Author | None:
    if user is None or user.uuid is None:
        return None
    # App users have no nickname.
    return Author(id=user.uuid, username=user.nickname or user.display_name or "")


def map_endpoint(endpoint: BitbucketPullRequestEndpoint) -> PullRequestBranch:
    # Pull request payloads carry 12-character short hashes, not full SHAs.
    return PullRequestBranch(ref=endpoint.branch.name, sha=endpoint.commit.hash if endpoint.commit else None)


def parse_pull_request_event(body: str | bytes, action: PullRequestAction) -> PullRequestWebhookEvent:
    event = pull_request_decoder.decode(body)
    pr = event.pullrequest
    return PullRequestWebhookEvent(
        action=action,
        pull_request=PullRequestEventData(
            author=map_user(pr.author),
            base=map_endpoint(pr.destination),
            description=pr.description or None,
            draft=pr.draft,
            head=map_endpoint(pr.source),
            id=str(pr.id),
            is_private_repo=event.repository.is_private,
            repository_id=event.repository.uuid,
            title=pr.title,
        ),
    )


def parse_comment_event(body: str | bytes, action: CommentAction) -> CommentWebhookEvent | None:
    comment = comment_decoder.decode(body).comment
    # Comments on a diff line are review comments, which GitHub doesn't send as comment events either.
    if comment.inline is not None:
        return None
    return CommentWebhookEvent(
        action=action,
        comment_type="pull_request",
        comment=CommentEventData(author=map_user(comment.user), body=comment.content.raw, id=str(comment.id)),
    )


def parse_webhook_event(event_key: str, body: str | bytes) -> WebhookEvent | None:
    """Parse a Bitbucket webhook body by its `X-Event-Key`. Returns None for events with no mapping."""
    if pull_request_action := PULL_REQUEST_ACTIONS.get(event_key):
        return parse_pull_request_event(body, pull_request_action)
    if comment_action := COMMENT_ACTIONS.get(event_key):
        return parse_comment_event(body, comment_action)
    return None
