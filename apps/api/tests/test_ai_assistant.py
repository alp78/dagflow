"""Characterization tests for AI assistant endpoints (conversation CRUD, streaming error paths)."""

from __future__ import annotations

import os
from unittest.mock import patch


class StubAiRepo:
    def __init__(self):
        self.calls = []
        self.conversations = [
            {"conversation_id": "conv-1", "title": "Test", "created_at": "2026-01-01T00:00:00Z"},
        ]
        self.messages = [
            {
                "role": "user",
                "content": "What happened?",
                "input_tokens": None,
                "output_tokens": None,
                "cost_usd": None,
                "model": None,
            },
            {
                "role": "assistant",
                "content": "Pipeline ran.",
                "input_tokens": 100,
                "output_tokens": 50,
                "cost_usd": 0.001,
                "model": "claude-sonnet-4-6",
            },
        ]

    def list_chat_conversations(self, user_name, pipeline_code=""):
        self.calls.append(("list_chat_conversations", user_name, pipeline_code))
        return self.conversations

    def get_chat_messages(self, conversation_id):
        self.calls.append(("get_chat_messages", conversation_id))
        return self.messages

    def delete_chat_conversation(self, conversation_id):
        self.calls.append(("delete_chat_conversation", conversation_id))

    def update_chat_title(self, conversation_id, title):
        self.calls.append(("update_chat_title", conversation_id, title))

    def assemble_run_context(self, run_id, pipeline_code=""):
        self.calls.append(("assemble_run_context", run_id, pipeline_code))
        return {"run": {"run_id": run_id, "business_date": "2026-01-08"}}

    def create_chat_conversation(self, **kwargs):
        self.calls.append(("create_chat_conversation", kwargs))
        return "conv-new"

    def save_chat_message(self, conversation_id, role, content, **kwargs):
        self.calls.append(("save_chat_message", conversation_id, role))


def test_list_conversations_returns_stub_data(client, override_repo, override_user):
    stub = StubAiRepo()
    override_repo(stub)
    override_user("alice")

    response = client.get("/ai/conversations")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert data[0]["conversation_id"] == "conv-1"
    assert stub.calls == [("list_chat_conversations", "alice", "")]


def test_list_conversations_filters_by_pipeline_code(client, override_repo, override_user):
    stub = StubAiRepo()
    override_repo(stub)
    override_user("alice")

    response = client.get("/ai/conversations", params={"pipeline_code": "security_shareholder"})
    assert response.status_code == 200
    assert stub.calls == [("list_chat_conversations", "alice", "security_shareholder")]


def test_get_messages_returns_stub_data(client, override_repo):
    stub = StubAiRepo()
    override_repo(stub)

    response = client.get("/ai/conversations/conv-1/messages")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 2
    assert data[0]["role"] == "user"
    assert data[1]["role"] == "assistant"


def test_delete_conversation_calls_repository(client, override_repo):
    stub = StubAiRepo()
    override_repo(stub)

    response = client.delete("/ai/conversations/conv-1")
    assert response.status_code == 200
    assert response.json()["deleted"] == "conv-1"
    assert any(c[0] == "delete_chat_conversation" for c in stub.calls)


def test_rename_conversation_calls_repository(client, override_repo):
    stub = StubAiRepo()
    override_repo(stub)

    response = client.post("/ai/conversations/conv-1/title", json={"title": "New Title"})
    assert response.status_code == 200
    assert response.json()["title"] == "New Title"
    assert any(c[0] == "update_chat_title" and c[2] == "New Title" for c in stub.calls)


def test_export_conversation_returns_markdown(client, override_repo):
    stub = StubAiRepo()
    override_repo(stub)

    response = client.get("/ai/conversations/conv-1/export")
    assert response.status_code == 200
    assert "text/markdown" in response.headers["content-type"]
    assert "content-disposition" in response.headers
    assert ".md" in response.headers["content-disposition"]
    assert "**You**" in response.text
    assert "**AI Assistant**" in response.text


def test_export_conversation_404_when_no_messages(client, override_repo):
    stub = StubAiRepo()
    stub.messages = []
    override_repo(stub)

    response = client.get("/ai/conversations/conv-999/export")
    assert response.status_code == 404


def test_ask_returns_400_when_run_id_missing(client, override_repo, override_user):
    stub = StubAiRepo()
    override_repo(stub)
    override_user("alice")

    response = client.post("/ai/ask", json={"question": "test"})
    assert response.status_code == 400
    body = response.json()
    assert body["error_code"] == "http_400"
    assert "run_id" in body["message"]
    assert stub.calls == []


def test_ask_returns_400_when_question_missing(client, override_repo, override_user):
    stub = StubAiRepo()
    override_repo(stub)
    override_user("alice")

    response = client.post("/ai/ask", json={"run_id": "some-run"})
    assert response.status_code == 400
    body = response.json()
    assert body["error_code"] == "http_400"
    assert "question" in body["message"]
    assert stub.calls == []


def test_ask_returns_503_when_api_key_missing(client, override_repo, override_user):
    stub = StubAiRepo()
    override_repo(stub)
    override_user("alice")

    with patch.dict(os.environ, {}, clear=False):
        os.environ.pop("ANTHROPIC_API_KEY", None)
        response = client.post(
            "/ai/ask",
            json={
                "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                "question": "What happened?",
            },
        )

    assert response.status_code == 503
    body = response.json()
    assert body["error_code"] == "http_503"
    assert "ANTHROPIC_API_KEY" in body["message"]
    assert body["fixable"] is True
    assert stub.calls == []
