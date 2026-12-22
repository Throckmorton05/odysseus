"""Regression tests for the live run checkpoint. No model or DB required."""
import asyncio
import unittest
from types import SimpleNamespace

from src.agent_runtime.round_pause import RoundPause, extend


class LiveRoundTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.run = SimpleNamespace(run_id="current")
        self.account_ok = True
        self.args = dict(owner="alice", session="s", workspace="/repo", run_id="current")
        authority = SimpleNamespace(
            bound_to=lambda owner, session_id, workspace:
                (owner, session_id, workspace) == ("alice", "s", "/repo"),
            owner_is_current=lambda: self.account_ok,
        )
        self.pause = RoundPause("s", authority, lambda: self.run, timeout=1)

    async def test_two_extensions_and_duplicate_click(self):
        old = None
        for _ in range(2):
            with self.pause.checkpoint() as token:
                self.assertNotEqual(token, old)
                self.assertFalse(extend(old, **self.args))
                waiting = asyncio.create_task(anext(self.pause.wait()))
                await asyncio.sleep(0)
                self.assertFalse(waiting.done())
                self.assertTrue(extend(token, **self.args))
                self.assertFalse(extend(token, **self.args))
                self.assertTrue(await waiting)
                old = token

    async def test_invalid_context_does_not_consume_checkpoint(self):
        with self.pause.checkpoint() as token:
            for field in self.args:
                self.assertFalse(extend(token, **(self.args | {field: "different"})))
            self.assertFalse(extend("fabricated", **self.args))
            self.assertTrue(extend(token, **self.args))

    async def test_revoked_account(self):
        with self.pause.checkpoint() as token:
            self.account_ok = False
            self.assertFalse(extend(token, **self.args))
            self.assertEqual([], [v async for v in self.pause.wait()])

    async def test_run_replaced_before_resume(self):
        with self.pause.checkpoint() as token:
            self.assertTrue(extend(token, **self.args))
            self.run = SimpleNamespace(run_id="new")
            self.assertEqual([], [v async for v in self.pause.wait()])

    async def test_expiry(self):
        self.pause.timeout = 0.01
        with self.pause.checkpoint() as token:
            self.assertFalse(any([v async for v in self.pause.wait()]))
            self.assertFalse(extend(token, **self.args))

    async def test_cancel_cleans_up(self):
        issued = asyncio.get_running_loop().create_future()

        async def consume():
            with self.pause.checkpoint() as token:
                issued.set_result(token)
                async for _ in self.pause.wait():
                    pass

        task = asyncio.create_task(consume())
        token = await issued
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(extend(token, **self.args))

    async def test_no_active_run(self):
        self.run = None
        with self.pause.checkpoint() as token:
            self.assertIsNone(token)
