"""Offline regression tests for TeleVK 0.1.6 operational notifications."""
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from televk.bridge import Bridge
from televk.common import Config
from televk.store import Store


class OperationalHealthTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.c = Config(7, -100123, "unused.tg", "unused.vk",
                        _base=Path(self.temp.name), MIN_FREE_MB=1)
        self.s = Store(self.c.state / "bridge.sqlite3")
        self.addCleanup(lambda: self.s.close())
        self.bridge = Bridge(self.c, self.s, Mock(), Mock())
        self.client = Mock()
        self.client.emit.return_value = "a" * 64
        self.bridge._htpc_event_client = self.client
        env = patch.dict(os.environ, {"HTPC_APP_EVENTS": "1"})
        env.start()
        self.addCleanup(env.stop)

    def job(self, kind="notice", state="uncertain", key="fixture"):
        jid = self.s.add_job(key, kind, {"text": "PRIVATE", "thread": 1234})
        self.s.finish(jid, state, "SECRET")
        return jid

    def test_existing_uncertain_notices_reported_without_replay(self):
        jid = self.job()
        self.bridge.sync_operational_health()
        self.bridge.sync_operational_health()
        self.client.emit.assert_called_once()
        args = self.client.emit.call_args.args
        self.assertEqual(args[0], "televk")
        self.assertEqual(args[2:5], ("DLQ", "high", 1))
        self.assertIn("dead=0, uncertain=1", args[-1])
        self.assertIn("notices=1", args[-1])
        self.assertNotIn("PRIVATE", str(args))
        self.assertNotIn("SECRET", str(args))
        self.assertNotIn("1234", str(args))
        self.assertEqual(self.s.db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()[0], "uncertain")
        self.assertEqual(self.s.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 1)

    def test_failed_notice_does_not_create_recursive_telegram_notice(self):
        jid = self.s.add_job("note", "notice", {"text": "private"})
        self.bridge.failed(self.s.claim(), "uncertain", "response lost")
        self.assertEqual(self.s.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 1)
        self.bridge.sync_operational_health()
        self.assertEqual(self.client.emit.call_args.args[2], "DLQ")
        self.assertEqual(self.s.db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()[0], "uncertain")

    def test_local_outbox_failure_retries_identical_envelope_after_reopen(self):
        self.job()
        self.client.emit.side_effect = OSError("private")
        with self.assertLogs("televk", "WARNING") as logs:
            self.bridge.sync_operational_health()
        self.assertNotIn("private", str(logs.output))
        first = self.client.emit.call_args
        self.assertIn("pending", self.s.get("htpc_health_v2:dlq"))
        self.s.close()
        self.s = Store(self.c.state / "bridge.sqlite3")
        self.bridge = Bridge(self.c, self.s, Mock(), Mock())
        self.bridge._htpc_event_client = self.client
        self.client.emit.side_effect = None
        self.bridge.sync_operational_health()
        self.assertEqual(self.client.emit.call_args, first)
        self.assertEqual(self.s.get("htpc_health_v2:dlq"), {"last": [0, 1, 1]})
        self.bridge.sync_operational_health()
        self.assertEqual(self.client.emit.call_count, 2)

    def test_recovery_and_no_replay(self):
        jid = self.job()
        self.bridge.sync_operational_health()
        self.s.finish(jid, "suppressed")
        self.bridge.sync_operational_health()
        self.bridge.sync_operational_health()
        self.assertEqual([x.args[2] for x in self.client.emit.call_args_list], ["DLQ", "DLQ_CLEARED"])

    def test_queue_degraded_recovery_independent_of_telegram(self):
        jid = self.s.add_job("live", "tg_text", {}, lane="live_text")
        self.s.db.execute("UPDATE jobs SET created=? WHERE id=?", (time.time()-901, jid))
        self.bridge.sync_operational_health()
        self.bridge.sync_operational_health()
        self.s.finish(jid)
        self.bridge.sync_operational_health()
        self.assertEqual([x.args[2] for x in self.client.emit.call_args_list], ["QUEUE_STALL", "QUEUE_RECOVERED"])
        self.assertEqual(self.s.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 1)

    def test_disabled_no_new_metadata_or_outbox(self):
        self.job()
        with patch.dict(os.environ, {"HTPC_APP_EVENTS": "0"}):
            self.bridge.sync_operational_health()
        self.client.emit.assert_not_called()
        self.assertIsNone(self.s.get("htpc_health_v2:dlq"))

    def test_contextual_notices_and_legacy_mirrors(self):
        self.bridge.notify("failure:1:1", "PRIVATE")
        self.bridge.notify("queue-stalled:1", "PRIVATE")
        self.bridge.notify("command:1", "PRIVATE", reply_tg=7)
        self.client.emit.assert_not_called()
        self.client.televk_notice.assert_not_called()
        self.bridge.notify("vk-longpoll-38-paused:1", "PRIVATE")
        self.client.televk_notice.assert_called_once_with("vk-longpoll-38-paused:1")
        self.assertEqual(self.s.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 4)

    def test_missing_ack_does_not_discard_intent(self):
        self.job()
        self.client.emit.return_value = None
        self.bridge.sync_operational_health()
        self.assertIn("pending", self.s.get("htpc_health_v2:dlq"))


if __name__ == "__main__":
    unittest.main()
