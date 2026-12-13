"""Kafka identity lookup inside the OpenWebUI service boundary."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
import psycopg
from fastapi import FastAPI, HTTPException

from app.config import Settings, load_settings
from app.kafka_consumer import KafkaRequestConsumer, deserialize_json
from app.kafka_publisher import KafkaResponsePublisher
from app.signal_answer import AnswerUnavailable, answer_payload, canonical_uuid, generate_preview_answer

PRINCIPAL = re.compile(r"google:[A-Za-z0-9_-]{1,128}")
MODEL = "qwen3:14b"


@dataclass(frozen=True)
class IdentityChannel:
    name: str
    request_topic: str
    response_topic: str
    consumer_group: str
    handler: str


def identity_channel(name: str) -> IdentityChannel:
    if name not in {"preview", "production"}:
        raise RuntimeError("SIGNAL_RELEASE_CHANNEL must be preview or production.")
    topics = f"signal.{name}.openwebui.identity"
    handler = f"signal-{name}-openwebui"
    return IdentityChannel(name, f"{topics}.requests.v1", f"{topics}.responses.v1", f"{handler}-identity-v1", handler)


def validate_kafka_binding(settings: Settings, channel: IdentityChannel) -> None:
    if (
        settings.async_request_topic != channel.request_topic
        or settings.async_response_topic != channel.response_topic
        or settings.kafka_request_consumer_group != channel.consumer_group
        or settings.kafka_sasl_username != f"{channel.handler}-identity"
        or settings.kafka_security_protocol not in {"SASL_PLAINTEXT", "SASL_SSL"}
        or settings.kafka_sasl_mechanism != "SCRAM-SHA-256"
    ):
        raise RuntimeError("The Signal identity receiver requires the Kafka binding for its release channel.")


def trusted_request(message: object, now: datetime, channel: IdentityChannel) -> tuple[str, str, str] | None:
    """The deployment restricts writes on this topic to the trusted Signal producer."""
    if not isinstance(message, dict) or message.get("spec_version") != "async.request.v1":
        return None
    route = message.get("route")
    if route not in (
        {"handler": channel.handler, "operation": "identity.resolve"},
        {"handler": channel.handler, "operation": "answer.generate"},
    ):
        return None
    request_id = message.get("request_id")
    principal = message.get("client_id")
    options = message.get("options")
    payload = message.get("payload")
    if not isinstance(request_id, str) or not isinstance(principal, str) or not PRINCIPAL.fullmatch(principal):
        return None
    if not isinstance(options, dict) or options.get("reply_topic") != channel.response_topic:
        return None
    if route["operation"] == "identity.resolve":
        if payload != {"release_channel": channel.name}:
            return None
    elif channel.name != "preview" or answer_payload(payload) is None:
        return None
    try:
        parsed_id = UUID(request_id)
        expires_at = datetime.fromisoformat(str(options.get("expires_at")))
        if parsed_id.version != 4 or str(parsed_id) != request_id or expires_at.tzinfo is None:
            return None
    except (ValueError, TypeError, AttributeError):
        return None
    if not now < expires_at <= now + timedelta(minutes=10):
        return None
    return request_id, principal, expires_at.isoformat()


def lookup_user_id(database_url: str, principal: str) -> str | None:
    with psycopg.connect(database_url, connect_timeout=5, options="-c statement_timeout=5000") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute(
                """
                SELECT u.id
                FROM openwebui."user" u
                JOIN openwebui.auth a ON a.id = u.id
                WHERE a.active = true
                  AND u.oauth::jsonb -> 'keycloak' ->> 'suncoast_identity_id' = %s
                  AND EXISTS (
                    SELECT 1 FROM openwebui.access_grant g
                    WHERE g.resource_type = 'model' AND g.resource_id = %s
                      AND g.principal_type = 'user' AND g.principal_id = u.id AND g.permission = 'read'
                  )
                LIMIT 2
                """,
                (principal, MODEL),
            )
            rows = cursor.fetchall()
    return rows[0][0] if len(rows) == 1 else None


def identity_reply(message: object, lookup, now: datetime, channel: IdentityChannel, generate=None) -> dict | None:
    request = trusted_request(message, now, channel)
    if request is None:
        return None
    request_id, principal, expiry = request
    operation = message["route"]["operation"]
    if operation == "answer.generate" and generate is None:
        return None
    user_id = lookup(principal)
    reply = {
        "request_id": request_id,
        "client_id": principal,
        "status": "succeeded" if user_id else "failed",
        "completed_at": now.isoformat(),
        "expires_at": expiry,
        "metadata": {"handler": channel.handler, "operation": operation, "release_channel": channel.name},
    }
    context = message.get("metadata")
    if isinstance(context, dict) and canonical_uuid(context.get("workspace_id")):
        reply["metadata"]["workspace_id"] = context["workspace_id"]
    if operation == "answer.generate" and user_id == message["payload"]["openwebui_user_id"]:
        try:
            reply["response_payload"] = generate(request_id, message["payload"], datetime.fromisoformat(expiry))
        except (AnswerUnavailable, httpx.HTTPError, psycopg.Error, KeyError, ValueError, TypeError):
            reply["status"] = "failed"
            reply["error_payload"] = {"code": "answer_unavailable"}
        reply["completed_at"] = datetime.now(UTC).isoformat()
    elif operation == "identity.resolve" and user_id:
        reply["response_payload"] = {"openwebui_user_id": user_id}
    else:
        reply["status"] = "failed"
        reply["error_payload"] = {"code": "identity_unavailable"}
    return reply


def deserialize_request(value: bytes | None) -> object:
    try:
        return deserialize_json(value)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def receive(
    consumer, publisher, lookup, channel: IdentityChannel, stop: threading.Event, assigned: threading.Event, generate=None
) -> None:
    try:
        while not stop.is_set():
            messages = consumer.poll()
            if consumer.has_assignment():
                assigned.set()
            else:
                assigned.clear()
            for message in messages:
                reply = identity_reply(message.value, lookup, datetime.now(UTC), channel, generate)
                if reply is not None:
                    publisher.publish(reply["request_id"], reply)
                consumer.commit_message(message)
    except Exception:
        assigned.clear()
        # Leave the failed record uncommitted and fail the health probe for a clean retry.
        logging.error("Signal identity receiver stopped before committing its current record.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    channel = identity_channel(os.getenv("SIGNAL_RELEASE_CHANNEL", ""))
    validate_kafka_binding(settings, channel)
    database_url = os.environ["DATABASE_URL"]
    consumer = KafkaRequestConsumer(settings, value_deserializer=deserialize_request)
    publisher = KafkaResponsePublisher(settings)
    stop = threading.Event()
    assigned = threading.Event()
    generate = None
    if channel.name == "preview" and os.getenv("SIGNAL_PREVIEW_ANSWER_ENABLED") == "true":
        def generate(request_id, payload, expires_at):
            return generate_preview_answer(database_url, request_id, payload, expires_at)
    thread = threading.Thread(
        target=receive,
        args=(consumer, publisher, lambda principal: lookup_user_id(database_url, principal), channel, stop, assigned, generate),
        daemon=True,
    )
    app.state.worker = thread
    app.state.assigned = assigned
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(145 if generate else 20)
        consumer.close()
        publisher.close()


app = FastAPI(lifespan=lifespan)


@app.get("/healthz")
def healthz():
    if not app.state.worker.is_alive():
        raise HTTPException(status_code=503, detail="Signal identity receiver unavailable.")
    return {"ok": True}


@app.get("/readyz")
def readyz():
    healthz()
    if not app.state.assigned.is_set():
        raise HTTPException(status_code=503, detail="Waiting for Signal identity topic assignment.")
    return {"ok": True}
