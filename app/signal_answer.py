"""Signal answer generation and user-owned OpenWebUI chat persistence."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from uuid import UUID, uuid5

import httpx
import psycopg
from psycopg.types.json import Json

MODEL = "qwen3:14b"


class AnswerUnavailable(Exception):
    pass


def canonical_uuid(value: object) -> bool:
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except ValueError:
        return False


def answer_payload(payload: object, release_channel: str) -> dict | None:
    expected = {"release_channel", "workspace_id", "project_id", "openwebui_user_id", "question", "prompt", "citations"}
    if not isinstance(payload, dict) or set(payload) != expected or payload["release_channel"] != release_channel:
        return None
    if not all(canonical_uuid(payload[key]) for key in ("workspace_id", "project_id", "openwebui_user_id")):
        return None
    for name, maximum in (("question", 8000), ("prompt", 33000)):
        value = payload[name]
        if not isinstance(value, str) or not 3 <= len(value.strip()) <= maximum or "\x00" in value:
            return None
    citations = payload["citations"]
    if not isinstance(citations, list) or len(citations) > 12:
        return None
    for ordinal, item in enumerate(citations, 1):
        if (
            not isinstance(item, dict)
            or set(item) != {"ordinal", "claim_text", "evidence_item_id", "excerpt", "artifact_title", "canonical_url"}
            or item["ordinal"] != ordinal
            or not canonical_uuid(item["evidence_item_id"])
            or any(item[key] is not None and (not isinstance(item[key], str) or len(item[key]) > 2000)
                   for key in ("claim_text", "excerpt", "artifact_title", "canonical_url"))
        ):
            return None
    return payload


def workspace_lock(cursor, workspace_id: str) -> None:
    cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", ("signal-answer:" + workspace_id,))
    cursor.execute("SELECT 1 FROM openwebui.signal_closed_workspaces WHERE workspace_id = %s", (workspace_id,))
    if cursor.fetchone():
        raise AnswerUnavailable("workspace_closed")


def saved_answer(cursor, request_id: str, payload: dict) -> dict | None:
    cursor.execute(
        """SELECT chat, variables, created_at, updated_at FROM openwebui.chat
           WHERE id = %s AND user_id = %s AND archived = false
             AND variables->>'kind' = 'research-answer'
             AND variables->>'workspace_id' = %s AND variables->>'project_id' = %s
             AND variables->>'question_id' = %s AND variables->>'release_channel' = %s""",
        (request_id, payload["openwebui_user_id"], payload["workspace_id"], payload["project_id"], request_id, payload["release_channel"]),
    )
    row = cursor.fetchone()
    if not row:
        return None
    chat, variables, started, completed = row
    answer = chat["messages"][-1]["content"]
    confidence = variables["confidence"]
    return {
        "workspace_id": payload["workspace_id"],
        "project_id": payload["project_id"],
        "openwebui_user_id": payload["openwebui_user_id"],
        "result": {
            "question": {
                "id": request_id,
                "question_text": variables["question_text"],
                "status": "answered",
                "created_at": datetime.fromtimestamp(started, UTC).isoformat(),
                "answered_at": datetime.fromtimestamp(completed, UTC).isoformat(),
                "answer_id": request_id,
                "answer_text": None,
                "model_ref": MODEL,
                "confidence": confidence,
                "source": "openwebui",
            },
            "answer": {"id": request_id, "answer_text": answer, "model_ref": MODEL,
                       "confidence": confidence, "status": "ready", "source": "openwebui"},
            "citations": variables["citations"],
        }
    }


def complete_as_user(payload: dict, expires_at: datetime) -> str:
    # Tokens and model calls stay inside the OpenWebUI service boundary.
    bridge = os.environ["SIGNAL_OPENWEBUI_AUTH_BRIDGE_URL"].rstrip("/")
    webui = os.environ["SIGNAL_OPENWEBUI_BASE_URL"].rstrip("/")
    with httpx.Client(follow_redirects=False, trust_env=False) as client:
        token_result = client.post(f"{bridge}/internal/token",
                                   json={"user_id": payload["openwebui_user_id"]}, timeout=5)
        token_result.raise_for_status()
        token_payload = token_result.json()
        if token_payload.get("user_id") != payload["openwebui_user_id"] or not token_payload.get("access_token"):
            raise AnswerUnavailable("identity_unavailable")
        remaining = (expires_at - datetime.now(UTC)).total_seconds()
        if remaining <= 5:
            raise AnswerUnavailable("request_expired")
        response = client.post(
            f"{webui}/api/chat/completions",
            headers={"Authorization": "Bearer " + token_payload["access_token"]},
            json={"model": MODEL, "messages": [{"role": "user", "content": payload["prompt"]}],
                  "stream": False, "max_tokens": 2048},
            timeout=min(130, remaining - 2),
        )
        response.raise_for_status()
        text = response.json()["choices"][0]["message"]["content"]
        if not isinstance(text, str) or not text.strip():
            raise AnswerUnavailable("empty_model_answer")
        return text.replace("\x00", "").strip()[:24000]


def persist_chat(cursor, request_id: str, payload: dict, text: str) -> None:
    # OpenWebUI v0.13.3 reads historical messages from the chat's JSON when
    # they have no message rows. A fixed chat ID makes the write replay-safe.
    now = int(datetime.now(UTC).timestamp())
    chat_id = UUID(request_id)
    user_id = str(uuid5(chat_id, "question"))
    answer_id = str(uuid5(chat_id, "answer"))
    messages = [
        {"id": user_id, "parentId": None, "childrenIds": [answer_id],
         "role": "user", "content": payload["question"], "timestamp": now},
        {"id": answer_id, "parentId": user_id, "childrenIds": [],
         "role": "assistant", "content": text, "model": MODEL, "timestamp": now},
    ]
    title = ("Research answer: " + payload["question"])[:160]
    chat = {
        "title": title, "models": [MODEL], "params": {}, "messages": messages,
        "history": {"messages": {item["id"]: item for item in messages}, "currentId": answer_id},
        "timestamp": now * 1000,
    }
    variables = {
        "kind": "research-answer", "workspace_id": payload["workspace_id"], "project_id": payload["project_id"],
        "release_channel": payload["release_channel"],
        "question_id": request_id, "question_text": payload["question"], "model_ref": MODEL,
        "confidence": 0.8 if payload["citations"] else 0.2, "citations": payload["citations"],
    }
    cursor.execute(
        """INSERT INTO openwebui.chat
             (id, user_id, title, chat, created_at, updated_at, archived, pinned, meta, variables, current_message_id, last_read_at)
           VALUES (%s, %s, %s, %s, %s, %s, false, false, '{}'::json, %s, %s, %s)
           ON CONFLICT (id) DO NOTHING""",
        (request_id, payload["openwebui_user_id"], title, Json(chat), now, now, Json(variables), answer_id, now),
    )


def generate_signal_answer(database_url: str, request_id: str, payload: dict, expires_at: datetime) -> dict:
    with psycopg.connect(database_url, connect_timeout=5, options="-c statement_timeout=6000") as connection:
        with connection.cursor() as cursor:
            workspace_lock(cursor, payload["workspace_id"])
            existing = saved_answer(cursor, request_id, payload)
            if existing:
                return existing
    text = complete_as_user(payload, expires_at)
    if expires_at <= datetime.now(UTC):
        raise AnswerUnavailable("request_expired")
    with psycopg.connect(database_url, connect_timeout=5, options="-c statement_timeout=6000") as connection:
        with connection.cursor() as cursor:
            workspace_lock(cursor, payload["workspace_id"])
            persist_chat(cursor, request_id, payload, text)
            result = saved_answer(cursor, request_id, payload)
            if not result:
                raise AnswerUnavailable("chat_ownership_conflict")
            return result
