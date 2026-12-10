import json
import pathlib

import msgspec
import pytest

from scm.providers.bitbucket.webhooks import CommentWebhookEvent, PullRequestWebhookEvent, parse_webhook_event
from scm.types import Author, CommentAction, PullRequestAction

FIXTURES = pathlib.Path(__file__).parent / "fixtures" / "bitbucket" / "webhooks"
PULL_REQUEST_BODY = (FIXTURES / "pullrequest.json").read_text()
COMMENT_BODY = (FIXTURES / "pullrequest_comment.json").read_text()
AUTHOR: Author = {"id": "{a54f16da-24e9-4d7f-a3a7-b1ba2cd98aa3}", "username": "emmap1"}


@pytest.mark.parametrize(
    ("event_key", "action"),
    [
        ("pullrequest:created", "opened"),
        ("pullrequest:fulfilled", "closed"),
        ("pullrequest:rejected", "closed"),
    ],
)
def test_pull_request_event(event_key: str, action: PullRequestAction) -> None:
    assert parse_webhook_event(event_key, PULL_REQUEST_BODY) == PullRequestWebhookEvent(
        action=action,
        pull_request={
            "author": AUTHOR,
            "base": {"ref": "master", "sha": "ce5965ddd289"},
            "description": "Description of pull request",
            "draft": False,
            "head": {"ref": "branch2", "sha": "d3022fc0ca3d"},
            "id": "1",
            "is_private_repo": True,
            "repository_id": "{c78dfb25-7882-4550-97b1-4e0d38f32859}",
            "title": "Title of pull request",
        },
    )


@pytest.mark.parametrize(
    ("event_key", "action"),
    [
        ("pullrequest:comment_created", "created"),
        ("pullrequest:comment_updated", "edited"),
        ("pullrequest:comment_deleted", "deleted"),
    ],
)
def test_comment_event(event_key: str, action: CommentAction) -> None:
    assert parse_webhook_event(event_key, COMMENT_BODY) == CommentWebhookEvent(
        action=action,
        comment_type="pull_request",
        comment={
            "author": AUTHOR,
            "body": "Comment text",
            "id": "17",
        },
    )


def test_inline_comment_is_not_a_comment_event() -> None:
    body = json.loads(COMMENT_BODY)
    body["comment"]["inline"] = {"path": "path/to/file", "from": None, "to": 10}

    assert parse_webhook_event("pullrequest:comment_created", json.dumps(body)) is None


@pytest.mark.parametrize("event_key", ["pullrequest:updated", "pullrequest:approved", "repo:push", ""])
def test_unmapped_event_keys(event_key: str) -> None:
    assert parse_webhook_event(event_key, PULL_REQUEST_BODY) is None


def test_author_without_uuid() -> None:
    body = json.loads(PULL_REQUEST_BODY)
    body["pullrequest"]["author"] = {"display_name": "Former user", "type": "user"}
    del body["pullrequest"]["description"]

    event = parse_webhook_event("pullrequest:created", json.dumps(body))

    assert isinstance(event, PullRequestWebhookEvent)
    assert event.pull_request["author"] is None
    assert event.pull_request["description"] is None


def test_pull_request_without_commits() -> None:
    body = json.loads(PULL_REQUEST_BODY)
    del body["pullrequest"]["source"]["commit"]

    event = parse_webhook_event("pullrequest:created", json.dumps(body))

    assert isinstance(event, PullRequestWebhookEvent)
    assert event.pull_request["head"] == {"ref": "branch2", "sha": None}


def test_app_user_comment_author() -> None:
    body = json.loads(COMMENT_BODY)
    body["comment"]["user"] = {"display_name": "Some App", "type": "app_user", "uuid": "{app}"}

    event = parse_webhook_event("pullrequest:comment_created", json.dumps(body).encode())

    assert isinstance(event, CommentWebhookEvent)
    assert event.comment["author"] == {"id": "{app}", "username": "Some App"}


def test_malformed_pull_request_event() -> None:
    with pytest.raises(msgspec.ValidationError):
        parse_webhook_event("pullrequest:created", b'{"pullrequest": {"id": 1}}')
