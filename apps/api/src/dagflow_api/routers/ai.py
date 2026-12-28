from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import PlainTextResponse, StreamingResponse

from dagflow_api.dependencies import get_current_user, get_repository
from dagflow_api.repository import DagflowRepository
from dagflow_api.run_qa import SYSTEM_PROMPT, format_run_context

if TYPE_CHECKING:
    from anthropic.types import MessageParam

logger = logging.getLogger("dagflow.ai")

router = APIRouter(prefix="/ai", tags=["ai"])

SONNET_INPUT_COST = 3.0 / 1_000_000
SONNET_OUTPUT_COST = 15.0 / 1_000_000


@router.post("/ask")
def ask_stream(
    request: dict,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
) -> StreamingResponse:
    run_id = request.get("run_id", "")
    question = request.get("question", "")
    pipeline_code = request.get("pipeline_code", "")
    conversation_id = request.get("conversation_id")

    if not run_id or not question:
        raise HTTPException(status_code=400, detail="run_id and question are required")

    api_key = os.environ.get("ANTHROPIC_API_KEY", "")
    if not api_key:
        raise HTTPException(status_code=503, detail="ANTHROPIC_API_KEY is not configured")

    context = repository.assemble_run_context(run_id, pipeline_code=pipeline_code)
    formatted = format_run_context(context)

    model = "claude-sonnet-4-6"
    if pipeline_code:
        try:
            from dagflow_dagster.workflow_config import ai_context_config

            cfg = ai_context_config(pipeline_code)
            if cfg:
                model = cfg.get("model", model)
        except Exception:
            pass

    if not conversation_id:
        bdate = context.get("run", {}).get("business_date") if context.get("run") else None
        title = question[:80] if len(question) > 80 else question
        conversation_id = repository.create_chat_conversation(
            run_id=run_id,
            pipeline_code=pipeline_code or "unknown",
            business_date=bdate,
            user_name=current_user,
            title=title,
        )

    prior_messages = repository.get_chat_messages(conversation_id)
    messages: list[MessageParam] = []
    for m in prior_messages:
        messages.append({"role": m["role"], "content": m["content"]})
    messages.append(
        {"role": "user", "content": f"## Run Context\n\n{formatted}\n\n## Question\n\n{question}"}
    )

    repository.save_chat_message(conversation_id, "user", question)

    def generate() -> Iterator[str]:
        try:
            import anthropic

            client = anthropic.Anthropic(api_key=api_key)

            yield f"data: {json.dumps({'type': 'start', 'conversation_id': conversation_id})}\n\n"

            with client.messages.stream(
                model=model,
                max_tokens=8192,
                system=SYSTEM_PROMPT,
                messages=messages,
            ) as stream:
                full_text = ""
                for text in stream.text_stream:
                    full_text += text
                    yield f"data: {json.dumps({'type': 'token', 'text': text})}\n\n"

                final = stream.get_final_message()
                input_tokens = final.usage.input_tokens
                output_tokens = final.usage.output_tokens
                cost = round(
                    input_tokens * SONNET_INPUT_COST + output_tokens * SONNET_OUTPUT_COST, 6
                )

                repository.save_chat_message(
                    conversation_id,
                    "assistant",
                    full_text,
                    model=model,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    cost_usd=cost,
                )

                done_event = {
                    "type": "done",
                    "conversation_id": conversation_id,
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "cost_usd": cost,
                    "model": model,
                }
                yield f"data: {json.dumps(done_event)}\n\n"

        except Exception as exc:
            logger.warning("AI streaming failed: %s", exc, exc_info=True)
            error_msg = f"AI request failed: {exc}"
            repository.save_chat_message(conversation_id, "assistant", error_msg)
            yield f"data: {json.dumps({'type': 'error', 'message': error_msg})}\n\n"

    return StreamingResponse(generate(), media_type="text/event-stream")


@router.get("/conversations")
def list_conversations(
    pipeline_code: str = Query(default=""),
    current_user: str = Depends(get_current_user),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.list_chat_conversations(current_user, pipeline_code)


@router.get("/conversations/{conversation_id}/messages")
def get_messages(
    conversation_id: str,
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.get_chat_messages(conversation_id)


@router.delete("/conversations/{conversation_id}")
def delete_conversation(
    conversation_id: str,
    repository: DagflowRepository = Depends(get_repository),
) -> dict:
    repository.delete_chat_conversation(conversation_id)
    return {"deleted": conversation_id}


@router.post("/conversations/{conversation_id}/title")
def rename_conversation(
    conversation_id: str,
    request: dict,
    repository: DagflowRepository = Depends(get_repository),
) -> dict:
    title = request.get("title", "")
    repository.update_chat_title(conversation_id, title)
    return {"conversation_id": conversation_id, "title": title}


@router.get("/conversations/{conversation_id}/export")
def export_conversation(
    conversation_id: str,
    repository: DagflowRepository = Depends(get_repository),
) -> PlainTextResponse:
    messages = repository.get_chat_messages(conversation_id)
    if not messages:
        raise HTTPException(status_code=404, detail="Conversation not found")

    lines = [
        "---",
        f"conversation_id: {conversation_id}",
        f"exported_at: {datetime.now(UTC).isoformat(timespec='seconds')}",
        "---",
        "",
    ]
    for m in messages:
        role_label = "**You**" if m["role"] == "user" else "**AI Assistant**"
        lines.append(f"### {role_label}")
        lines.append("")
        lines.append(m["content"])
        lines.append("")
        if m["role"] == "assistant" and m.get("input_tokens"):
            lines.append(
                f"*{m.get('model', '')} · {m['input_tokens']} in / {m['output_tokens']} out"
                f" · ${m.get('cost_usd', 0):.4f}*"
            )
            lines.append("")

    content = "\n".join(lines)
    return PlainTextResponse(
        content=content,
        media_type="text/markdown",
        headers={
            "Content-Disposition": f'attachment; filename="dagflow-ai-{conversation_id[:8]}.md"'
        },
    )
