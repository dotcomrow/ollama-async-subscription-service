from datetime import UTC, datetime, timedelta
from unittest import TestCase

from app.signal_identity import RESPONSE_TOPIC, ROUTE, identity_reply


class SignalIdentityTest(TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 13, tzinfo=UTC)
        self.message = {
            "spec_version": "async.request.v1",
            "request_id": "867c02d6-ad5e-4cfa-8c59-0d7aca56ec49",
            "client_id": "google:preview-user",
            "route": ROUTE,
            "payload": {"release_channel": "preview"},
            "options": {
                "reply_topic": RESPONSE_TOPIC,
                "expires_at": (self.now + timedelta(minutes=2)).isoformat(),
            },
        }

    def test_lookup_receipt_contains_only_the_resolved_user_id(self):
        seen = []
        def resolve(principal):
            seen.append(principal)
            return "existing-openwebui-user"
        reply = identity_reply(self.message, resolve, self.now)
        self.assertEqual(seen, ["google:preview-user"])
        self.assertEqual(reply["request_id"], self.message["request_id"])
        self.assertEqual(reply["status"], "succeeded")
        self.assertEqual(reply["response_payload"], {"openwebui_user_id": "existing-openwebui-user"})

    def test_missing_or_disallowed_identity_returns_failure(self):
        reply = identity_reply(self.message, lambda _: None, self.now)
        self.assertEqual(reply["status"], "failed")
        self.assertEqual(reply["error_payload"], {"code": "identity_unavailable"})

    def test_rejects_caller_supplied_users_environment_and_reply_topic(self):
        for override in (
            {"payload": {"release_channel": "preview", "openwebui_user_id": "another-owner"}},
            {"payload": {"release_channel": "prod"}},
            {"options": {**self.message["options"], "reply_topic": "other"}},
            {"client_id": "service:admin"},
            {"route": {**ROUTE, "operation": "chat.generate"}},
        ):
            with self.subTest(override=override):
                self.assertIsNone(identity_reply({**self.message, **override}, lambda _: self.fail("lookup"), self.now))

    def test_expired_requests_do_not_resolve(self):
        self.assertIsNone(identity_reply(self.message, lambda _: self.fail("lookup"), self.now + timedelta(minutes=3)))
