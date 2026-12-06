"""v0.1.4 crash and VK Long Poll recovery: real SQLite, mocked providers only."""
from __future__ import annotations

import asyncio
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from televk.bridge import Bridge
from televk.common import Config, Permanent, VKError
from televk.store import Store


class StoreCrashTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "state" / "bridge.sqlite3"
        self.store = Store(self.path)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def row(self, jid):
        return dict(self.store.db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone())

    def restart(self):
        self.store.close()
        self.store = Store(self.path)
        return self.store.recover()

    def test_pending_running_done(self):
        jid = self.store.add_job("basic", "tg_text", {"text": "fake"}, peer=7)
        self.assertEqual(self.store.claim()["id"], jid)
        self.assertEqual(self.row(jid)["state"], "running")
        self.store.effect(jid)
        self.store.finish(jid)
        self.assertEqual(self.row(jid)["state"], "done")
        self.assertEqual(self.row(jid)["effect"], 0)
        self.assertEqual(self.restart()["running_to_pending"], 0)
        self.assertEqual(self.row(jid)["state"], "done")

    def test_crash_before_effect_requeues_once(self):
        jid = self.store.add_job("pre", "tg_file", {}, peer=7)
        self.store.claim()
        summary = self.restart()
        self.assertEqual(summary["running_to_pending"], 1)
        self.assertEqual(self.row(jid)["state"], "pending")
        self.assertEqual(self.store.recover()["running_to_pending"], 0)
        self.assertEqual(self.store.claim()["id"], jid)
        self.assertEqual(self.row(jid)["tries"], 2)

    def test_crash_after_effect_is_held_and_never_sent_again(self):
        jid = self.store.add_job("post", "vk_send", {}, peer=7, lane="vk_out")
        self.store.claim()
        random_id = self.row(jid)["random_id"]
        self.store.effect(jid)
        summary = self.restart()
        self.assertEqual(summary["running_to_uncertain"], 1)
        self.assertEqual(self.row(jid)["state"], "uncertain")
        self.assertEqual(self.row(jid)["effect"], 1)
        self.assertIsNone(self.store.claim())
        self.assertEqual(self.store.recover()["running_to_uncertain"], 0)
        self.assertEqual(self.row(jid)["random_id"], random_id)

    def test_explicit_uncertain_with_both_effect_values_survives_recovery(self):
        jid0 = self.store.add_job("u0", "tg_text", {}, peer=7)
        jid1 = self.store.add_job("u1", "tg_text", {}, peer=8)
        self.store.finish(jid0, "uncertain", "ambiguous")
        self.store.finish(jid1, "uncertain", "ambiguous")
        self.store.db.execute("UPDATE jobs SET effect=1 WHERE id=?", (jid1,))
        self.restart()
        self.assertEqual((self.row(jid0)["state"], self.row(jid0)["effect"]), ("uncertain", 0))
        self.assertEqual((self.row(jid1)["state"], self.row(jid1)["effect"]), ("uncertain", 1))
        self.assertIsNone(self.store.claim())

    def test_failed_transaction_rolls_back_effect_marker(self):
        jid = self.store.add_job("rollback", "tg_text", {})
        self.store.claim()
        self.store.effect(jid)
        with self.assertRaisesRegex(RuntimeError, "crash"):
            with self.store.tx():
                self.store.finish(jid, "uncertain")
                raise RuntimeError("crash")
        self.assertEqual((self.row(jid)["state"], self.row(jid)["effect"]), ("running", 1))
        self.restart()
        self.assertEqual(self.row(jid)["state"], "uncertain")

    def test_retry_state_matrix_and_stable_random_id(self):
        ids = {s: self.store.add_job(s, "vk_send", {}, peer=i+1)
               for i, s in enumerate(("dead", "uncertain", "running", "done", "suppressed", "pending"))}
        for state, jid in ids.items():
            if state != "pending":
                self.store.finish(jid, state)
        with self.assertRaises(Permanent):
            self.store.retry(ids["uncertain"])
        for state in ("running", "done", "suppressed", "pending"):
            with self.subTest(state=state), self.assertRaises(Permanent):
                self.store.retry(ids[state], True)
        random_ids = {name: self.row(jid)["random_id"] for name, jid in ids.items()}
        self.store.retry(ids["dead"])
        self.store.retry(ids["uncertain"], True)
        for name in ("dead", "uncertain"):
            self.assertEqual(self.row(ids[name])["state"], "pending")
            self.assertEqual(self.row(ids[name])["random_id"], random_ids[name])

    def test_uncertain_blocks_later_job_in_same_lane(self):
        first = self.store.add_job("first", "vk_send", {}, peer=7, lane="vk_out")
        second = self.store.add_job("second", "vk_send", {}, peer=7, lane="vk_out")
        self.store.claim()
        self.store.effect(first)
        self.restart()
        self.assertEqual(self.row(first)["state"], "uncertain")
        self.assertEqual(self.row(second)["state"], "pending")
        self.assertIsNone(self.store.claim())

    def test_uncertain_inbound_all_lanes_are_nonblocking(self):
        for kind, lane in (("tg_text", "live_text"), ("tg_file", "live_media"),
                           ("tg_text", "archive_text"), ("tg_file", "archive_media")):
            with self.subTest(lane=lane):
                first = self.store.add_job("first-" + lane, kind, {}, peer=42, lane=lane)
                second = self.store.add_job("second-" + lane, kind, {}, peer=42, lane=lane)
                self.assertEqual(self.store.claim()["id"], first)
                self.store.effect(first)
                self.store.finish(first, "uncertain", "transport lost")
                self.assertEqual(self.store.claim()["id"], second)
                self.store.finish(second)
                self.assertEqual(self.row(first)["state"], "uncertain")
                self.assertEqual(self.row(first)["tries"], 1)

    def test_inbound_running_still_prevents_overtaking(self):
        a = self.store.add_job("first", "tg_text", {}, peer=43, lane="live_text")
        b = self.store.add_job("second", "tg_text", {}, peer=43, lane="live_text")
        self.assertEqual(self.store.claim()["id"], a)
        self.assertIsNone(self.store.claim())
        self.store.finish(a, "uncertain")
        self.assertEqual(self.store.claim()["id"], b)

    def test_outbound_uncertain_hold_and_individual_dismiss(self):
        a = self.store.add_job("out-first", "vk_send", {}, peer=54, lane="vk_out")
        b = self.store.add_job("out-second", "vk_send", {}, peer=54, lane="vk_out")
        self.assertEqual(self.store.claim()["id"], a)
        self.store.finish(a, "uncertain", "response lost")
        self.assertIsNone(self.store.claim())
        with self.assertRaises(Permanent):
            self.store.dismiss_job(b)
        self.assertIn("without replay", self.store.dismiss_job(a))
        self.assertEqual(self.row(a)["state"], "suppressed")
        self.assertEqual(self.store.claim()["id"], b)
        with self.assertRaises(Permanent):
            self.store.dismiss_job(a)

    def test_stalled_live_queue_and_confirmed_delivery_metric(self):
        a = self.store.add_job("slow", "tg_text", {}, peer=60, lane="live_text")
        self.store.db.execute("UPDATE jobs SET created=created-10000 WHERE id=?", (a,))
        self.assertTrue(self.store.queue_health()["degraded"])
        self.assertIn("Queue degraded: yes", self.store.status())
        self.assertEqual(self.store.claim()["id"], a)
        self.store.finish(a)
        self.assertFalse(self.store.queue_health()["degraded"])
        self.assertIsInstance(self.store.get("vk_tg_last_delivered"), float)

    def test_running_stall_and_held_outbound_reported(self):
        a = self.store.add_job("slow-running", "tg_file", {}, peer=61, lane="live_media")
        self.store.claim()
        self.store.db.execute("UPDATE jobs SET updated=updated-10000 WHERE id=?", (a,))
        self.assertEqual(self.store.queue_health()["stale_running"], 1)
        self.store.finish(a)
        a = self.store.add_job("out-a", "vk_send", {}, peer=62, lane="vk_out")
        b = self.store.add_job("out-b", "vk_send", {}, peer=62, lane="vk_out")
        self.store.finish(a, "uncertain")
        self.store.db.execute("UPDATE jobs SET created=created-10000 WHERE id=?", (b,))
        self.assertEqual(self.store.queue_health()["held_outbound"], 1)
        self.assertTrue(self.store.queue_health()["degraded"])

    def test_health_incident_emitted_once_on_each_transition(self):
        from televk.common import Config
        c = Config(7, -100123, "unused.tg", "unused.vk", _base=Path(self.temp.name), MIN_FREE_MB=1)
        bridge = Bridge(c, self.store, Mock(), Mock())
        bridge.notify = Mock()
        a = self.store.add_job("stale", "tg_text", {}, peer=63, lane="live_text")
        self.store.db.execute("UPDATE jobs SET created=created-10000 WHERE id=?", (a,))
        bridge.check_queue_health()
        bridge.check_queue_health()
        self.assertEqual(bridge.notify.call_count, 1)
        self.assertTrue(self.store.get("queue_degraded"))
        self.store.finish(a)
        bridge.check_queue_health()
        bridge.check_queue_health()
        self.assertEqual(bridge.notify.call_count, 2)
        self.assertFalse(self.store.get("queue_degraded"))

    def test_recovery_returns_topic_counts_only_once(self):
        self.store.ensure_route(7)
        self.store.db.execute("UPDATE routes SET topic_state='creating' WHERE peer=7")
        self.assertEqual(self.store.recover()["topics_to_uncertain"], 1)
        self.assertEqual(self.store.recover()["topics_to_uncertain"], 0)


class WorkerCrashTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        self.c = Config(7, -100123, "unused.tg", "unused.vk", _base=self.base, MIN_FREE_MB=1)
        self.s = Store(self.c.state / "bridge.sqlite3")
        self.vk = Mock()
        self.tg = Mock()
        self.bridge = Bridge(self.c, self.s, self.vk, self.tg)

    async def asyncTearDown(self):
        self.s.close()
        self.temp.cleanup()

    async def test_runtime_error_before_effect_recovers_pending(self):
        jid = self.s.add_job("runtime-before", "tg_text", {})
        self.bridge.dispatch = AsyncMock(side_effect=RuntimeError("test crash"))
        with self.assertRaises(RuntimeError):
            await self.bridge.worker()
        self.assertEqual(self.s.db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()[0], "running")
        self.assertEqual(self.s.recover()["running_to_pending"], 1)

    async def test_runtime_error_after_effect_held(self):
        jid = self.s.add_job("runtime-after", "tg_text", {})
        async def crash(job):
            self.s.effect(job["id"])
            raise RuntimeError("lost response")
        self.bridge.dispatch = AsyncMock(side_effect=crash)
        with self.assertRaises(RuntimeError):
            await self.bridge.worker()
        self.assertEqual(self.s.recover()["running_to_uncertain"], 1)
        self.assertIsNone(self.s.claim())

    async def test_cancelled_worker_recovered_without_send(self):
        jid = self.s.add_job("cancel", "tg_text", {})
        entered = asyncio.Event()
        async def never_returns(job):
            entered.set()
            await asyncio.Event().wait()
        self.bridge.dispatch = AsyncMock(side_effect=never_returns)
        task = asyncio.create_task(self.bridge.worker())
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.s.recover()["running_to_pending"], 1)
        self.assertEqual(self.s.db.execute("SELECT effect FROM jobs WHERE id=?", (jid,)).fetchone()[0], 0)


class VK38Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        self.c = Config(7, -100123, "unused.tg", "unused.vk", _base=self.base, MIN_FREE_MB=1)
        self.s = Store(self.c.state / "bridge.sqlite3")
        self.s.set("vk_cursor", {"pts": 123})
        self.vk = Mock()
        self.tg = Mock()
        self.bridge = Bridge(self.c, self.s, self.vk, self.tg)
        self.bridge.capacity = Mock()

    async def asyncTearDown(self):
        self.s.close()
        self.temp.cleanup()

    async def test_two_transient_errors_recover_same_cursor_with_one_notice(self):
        observed_pts = []
        async def changes(cursor):
            observed_pts.append(cursor["pts"])
            if len(observed_pts) <= 2:
                raise VKError(38, "messages.getLongPollHistory")
            self.bridge.stop.set()
            return {"new_pts": 124, "messages": {"items": [
                {"id": 1, "conversation_message_id": 1, "peer_id": 42,
                 "from_id": 42, "out": 0, "date": int(time.time()), "text": "fixture"}
            ]}}
        self.vk.changes = AsyncMock(side_effect=changes)
        with patch("televk.bridge.asyncio.sleep", new=AsyncMock()) as sleeper:
            await asyncio.wait_for(self.bridge.poll_vk(), timeout=2)
        self.assertEqual(observed_pts, [123, 123, 123])
        self.assertEqual(self.s.get("vk_cursor"), {"pts": 124})
        self.assertIsNone(self.s.get("vk_paused"))
        self.assertIsNone(self.s.get("vk_longpoll_38_since"))
        self.assertEqual(self.s.db.execute("SELECT COUNT(*) FROM inbox WHERE source='vk'").fetchone()[0], 1)
        notes = [r[0] for r in self.s.db.execute("SELECT key FROM jobs WHERE kind='notice'")]
        self.assertEqual(len([x for x in notes if "vk-longpoll-38-paused" in x]), 1)
        self.assertEqual(len([x for x in notes if "vk-longpoll-38-recovered" in x]), 1)
        self.assertEqual(sleeper.await_args_list[0].args[0], 15)
        self.assertEqual(sleeper.await_args_list[1].args[0], 30)

    async def test_persistent_38_never_advances_pts_or_sets_pause(self):
        calls = 0
        async def changes(cursor):
            nonlocal calls
            calls += 1
            if calls == 2:
                self.bridge.stop.set()
            raise VKError(38, "messages.getLongPollHistory")
        self.vk.changes = AsyncMock(side_effect=changes)
        with patch("televk.bridge.asyncio.sleep", new=AsyncMock()):
            await asyncio.wait_for(self.bridge.poll_vk(), timeout=2)
        self.assertEqual(self.s.get("vk_cursor"), {"pts": 123})
        self.assertIsNone(self.s.get("vk_paused"))
        self.assertIsNotNone(self.s.get("vk_longpoll_38_since"))
        self.assertEqual(self.s.db.execute("SELECT COUNT(*) FROM jobs WHERE kind='notice'").fetchone()[0], 1)

    async def test_other_vk_error_still_pauses(self):
        async def changes(cursor):
            self.bridge.stop.set()
            raise VKError(42, "messages.getLongPollHistory")
        self.vk.changes = AsyncMock(side_effect=changes)
        with patch("televk.bridge.asyncio.sleep", new=AsyncMock()):
            await asyncio.wait_for(self.bridge.poll_vk(), timeout=2)
        self.assertIn("error 42", self.s.get("vk_paused"))
        self.assertEqual(self.s.get("vk_cursor"), {"pts": 123})


if __name__ == "__main__":
    unittest.main()
