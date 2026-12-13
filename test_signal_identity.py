from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock
from unittest import TestCase

from app.signal_identity import identity_channel, identity_reply, validate_kafka_binding

CHANNELS = tuple(identity_channel(name) for name in ("preview", "production"))


class SignalIdentityTest(TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 13, tzinfo=UTC)

    def request(self, channel):
        return {
            "spec_version": "async.request.v1",
            "request_id": "867c02d6-ad5e-4cfa-8c59-0d7aca56ec49",
            "client_id": "google:signal-user",
            "route": {"handler": channel.handler, "operation": "identity.resolve"},
            "payload": {"release_channel": channel.name},
            "options": {
                "reply_topic": channel.response_topic,
                "expires_at": (self.now + timedelta(minutes=2)).isoformat(),
            },
        }

    def reject_lookup(self, principal):
        self.fail(f"Unexpected lookup for {principal}")

    def test_each_channel_resolves_the_existing_google_user(self):
        for channel in CHANNELS:
            with self.subTest(channel=channel.name):
                message = self.request(channel)
                seen = []

                def resolve(principal):
                    seen.append(principal)
                    return "existing-openwebui-user"

                reply = identity_reply(message, resolve, self.now, channel)
                self.assertEqual(seen, ["google:signal-user"])
                self.assertEqual(reply["request_id"], message["request_id"])
                self.assertEqual(reply["status"], "succeeded")
                self.assertEqual(reply["response_payload"], {"openwebui_user_id": "existing-openwebui-user"})
                self.assertEqual(reply["metadata"]["release_channel"], channel.name)

    def test_missing_or_disallowed_identity_returns_failure(self):
        for channel in CHANNELS:
            with self.subTest(channel=channel.name):
                reply = identity_reply(self.request(channel), lambda _: None, self.now, channel)
                self.assertEqual(reply["status"], "failed")
                self.assertEqual(reply["error_payload"], {"code": "identity_unavailable"})

    def test_cross_channel_requests_and_overrides_are_rejected_before_lookup(self):
        for channel, other in (CHANNELS, CHANNELS[::-1]):
            message = self.request(channel)
            for override in (
                {"payload": {"release_channel": channel.name, "openwebui_user_id": "another-owner"}},
                {"payload": {"release_channel": other.name}},
                {"options": {**message["options"], "reply_topic": other.response_topic}},
                {"client_id": "service:admin"},
                {"route": {**message["route"], "operation": "chat.generate"}},
                {"route": {"handler": other.handler, "operation": "identity.resolve"}},
            ):
                with self.subTest(channel=channel.name, override=override):
                    self.assertIsNone(identity_reply({**message, **override}, self.reject_lookup, self.now, channel))
            self.assertIsNone(identity_reply(self.request(other), self.reject_lookup, self.now, channel))

    def test_expired_requests_do_not_resolve(self):
        preview = CHANNELS[0]
        self.assertIsNone(
            identity_reply(self.request(preview), self.reject_lookup, self.now + timedelta(minutes=3), preview)
        )

    def test_startup_rejects_a_mismatched_channel_binding(self):
        for channel, other in (CHANNELS, CHANNELS[::-1]):
            binding = {
                "async_request_topic": channel.request_topic,
                "async_response_topic": channel.response_topic,
                "kafka_request_consumer_group": channel.consumer_group,
                "kafka_sasl_username": f"{channel.handler}-identity",
                "kafka_security_protocol": "SASL_PLAINTEXT",
                "kafka_sasl_mechanism": "SCRAM-SHA-256",
            }
            validate_kafka_binding(SimpleNamespace(**binding), channel)
            for key, wrong_value in (
                ("async_request_topic", other.request_topic),
                ("async_response_topic", other.response_topic),
                ("kafka_request_consumer_group", other.consumer_group),
                ("kafka_sasl_username", f"{other.handler}-identity"),
                ("kafka_security_protocol", "PLAINTEXT"),
            ):
                with self.subTest(channel=channel.name, mismatched_key=key):
                    with self.assertRaises(RuntimeError):
                        validate_kafka_binding(SimpleNamespace(**{**binding, key: wrong_value}), channel)

    def test_startup_requires_a_known_release_channel(self):
        for invalid in ("", "development", "unknown"):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                identity_channel(invalid)

    def test_each_channel_generates_for_its_resolved_account_only(self):
        user_id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
        for channel, other in (CHANNELS, CHANNELS[::-1]):
            with self.subTest(channel=channel.name):
                payload = {
                    "release_channel": channel.name,
                    "workspace_id": "11111111-2222-4333-8444-555555555555",
                    "project_id": "00000000-1111-4222-8333-444444444444",
                    "openwebui_user_id": user_id,
                    "question": "How long is the trial?",
                    "prompt": "Answer from the numbered evidence.",
                    "citations": [],
                }
                message = self.request(channel)
                message["route"]["operation"] = "answer.generate"
                message["payload"] = payload
                message["metadata"] = {"workspace_id": payload["workspace_id"]}
                generate = Mock(return_value={"result": "fixture answer"})
                reply = identity_reply(message, lambda _: user_id, self.now, channel, generate)
                self.assertEqual(reply["status"], "succeeded")
                self.assertEqual(reply["metadata"]["workspace_id"], payload["workspace_id"])
                wrong_owner = identity_reply(message, lambda _: "different-owner", self.now, channel, generate)
                self.assertEqual(wrong_owner["error_payload"], {"code": "identity_unavailable"})
                wrong_channel = {**message, "payload": {**payload, "release_channel": other.name}}
                self.assertIsNone(identity_reply(wrong_channel, self.reject_lookup, self.now, channel, generate))
                self.assertIsNone(identity_reply(message, self.reject_lookup, self.now, other, generate))
                generate.assert_called_once()
