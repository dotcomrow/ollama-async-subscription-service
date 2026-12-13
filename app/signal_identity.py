"""Kafka identity lookup inside the OpenWebUI service boundary."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import UUID

import psycopg
from fastapi import FastAPI, HTTPException

from app.config import load_settings
from app.kafka_consumer import KafkaRequestConsumer, deserialize_json
from app.kafka_publisher import KafkaResponsePublisher

REQUEST_TOPIC = "signal.preview.openwebui.identity.requests.v1"
RESPONSE_TOPIC = "signal.preview.openwebui.identity.responses.v1"
CONSUMER_GROUP = "signal-preview-openwebui-identity-v1"
ROUTE = {"handler": "signal-preview-openwebui", "operation": "identity.resolve"}
PRINCIPAL = re.compile(r"google:[A-Za-z0-9_-]{1,128}")
MODEL = "qwen3:14b"


def trusted_request(message: object, now: datetime) -> tuple[str, str, str] | None:
    """The deployment restricts writes on this topic to the trusted Signal producer."""
    if not isinstance(message, dict) or message.get("spec_version") != "async.request.v1":
        return None
    if message.get("route") != ROUTE:
        return None
    request_id = message.get("request_id")
    principal = message.get("client_id")
    options = message.get("options")
    payload = message.get("payload")
    if not isinstance(request_id, str) or not isinstance(principal, str) or not PRINCIPAL.fullmatch(principal):
        return None
    if not isinstance(options, dict) or options.get("reply_topic") != RESPONSE_TOPIC:
        return None
    if payload != {"release_channel": "preview"}:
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


def identity_reply(message: object, lookup, now: datetime) -> dict | None:
    request = trusted_request(message, now)
    if request is None:
        return None
    request_id, principal, expiry = request
    user_id = lookup(principal)
    reply = {
        "request_id": request_id,
        "client_id": principal,
        "status": "succeeded" if user_id else "failed",
        "completed_at": now.isoformat(),
        "expires_at": expiry,
        "metadata": {"handler": ROUTE["handler"], "operation": ROUTE["operation"]},
    }
    if user_id:
        reply["response_payload"] = {"openwebui_user_id": user_id}
    else:
        reply["error_payload"] = {"code": "identity_unavailable"}
    return reply


def deserialize_request(value: bytes | None) -> object:
    try:
        return deserialize_json(value)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def receive(consumer, publisher, lookup, stop: threading.Event, assigned: threading.Event) -> None:
    try:
        while not stop.is_set():
            messages = consumer.poll()
            if consumer.has_assignment():
                assigned.set()
            else:
                assigned.clear()
            for message in messages:
                reply = identity_reply(message.value, lookup, datetime.now(UTC))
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
    if (settings.async_request_topic, settings.async_response_topic, settings.kafka_request_consumer_group) != (
        REQUEST_TOPIC, RESPONSE_TOPIC, CONSUMER_GROUP,
    ):
        raise RuntimeError("The Signal identity receiver requires its dedicated preview Kafka topics and group.")
    database_url = os.environ["DATABASE_URL"]
    consumer = KafkaRequestConsumer(settings, value_deserializer=deserialize_request)
    publisher = KafkaResponsePublisher(settings)
    stop = threading.Event()
    assigned = threading.Event()
    thread = threading.Thread(
        target=receive,
        args=(consumer, publisher, lambda principal: lookup_user_id(database_url, principal), stop, assigned),
        daemon=True,
    )
    app.state.worker = thread
    app.state.assigned = assigned
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(20)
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
