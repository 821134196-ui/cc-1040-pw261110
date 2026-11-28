"""单元测试 + 全场景不变量检查，纯标准库：python3 -m unittest -v"""
from __future__ import annotations

import unittest

from sim.engine import Simulator
from sim.instance import Instance
from sim.models import InstanceState, Outcome, RemovalPolicy, Request
from sim.report import main
from sim.workload import core_workload


class TestEngine(unittest.TestCase):
    def test_ordering_and_cancel(self) -> None:
        sim = Simulator()
        order: list[str] = []
        sim.schedule(10, lambda: order.append("late"))
        mid = sim.schedule(5, lambda: order.append("cancelled"))
        sim.schedule(0, lambda: order.append("zero"))
        sim.cancel(mid)
        sim.run(until=20)
        self.assertEqual(order, ["zero", "late"])


class TestInstanceLifecycle(unittest.TestCase):
    def _build(self) -> tuple[Simulator, Instance]:
        sim = Simulator()
        inst = Instance(sim, "A", lambda _h: None)
        inst.request_lookup = lambda _r: None
        return sim, inst

    def test_three_states_and_idempotent_stop(self) -> None:
        sim, inst = self._build()
        self.assertIs(inst.state, InstanceState.SERVING)
        inst.stop(1000)
        inst.stop(1000)  # 重复通知不得重置宽限期
        inst.stop(1000)
        self.assertIs(inst.state, InstanceState.DRAINING)
        self.assertEqual(inst.stops_seen, 3)
        self.assertEqual(inst.deadline, 1000)
        sim.run(until=1000)
        self.assertIs(inst.state, InstanceState.EXITED)

    def test_draining_rejects_new_request(self) -> None:
        sim, inst = self._build()
        inst.stop(1000)
        req = Request("x", 0, 10)
        self.assertFalse(inst.admit(req))
        self.assertEqual(req.attempts[-1].result, "REJECTED_DRAINING")

    def test_exited_gives_dead_peer(self) -> None:
        sim, inst = self._build()
        inst.stop(0)
        sim.run(until=1)
        self.assertIs(inst.state, InstanceState.EXITED)
        req = Request("x", 0, 10)
        self.assertFalse(inst.admit(req))
        self.assertEqual(req.attempts[-1].result, "DEAD_PEER")

    def test_grace_kill_is_explicit_and_no_ghost_completion(self) -> None:
        sim, inst = self._build()
        req = Request("long", 0, 2000)
        registry = {"long": req}
        inst.request_lookup = lambda rid: registry.get(rid)
        self.assertTrue(inst.admit(req))
        inst.stop(1000)  # 宽限期 1000 < 处理时长 2000
        sim.run(until=3000)
        self.assertIs(req.outcome, Outcome.DEADLINE_KILLED)
        self.assertEqual(req.finish_time, 1000)
        self.assertIs(inst.state, InstanceState.EXITED)
        # 原完成事件必须已取消：结局不会被后续“幽灵完成”覆盖
        self.assertIsNone(inst._timers.get("long"))

    def test_in_grace_request_completes_and_idle_exit(self) -> None:
        sim, inst = self._build()
        req = Request("short", 0, 400)
        registry = {"short": req}
        inst.request_lookup = lambda rid: registry.get(rid)
        inst.admit(req)
        inst.stop(1000)
        sim.run(until=2000)
        self.assertIs(req.outcome, Outcome.COMPLETED)
        self.assertIs(inst.state, InstanceState.EXITED)
        self.assertEqual(inst.exit_time, 400)  # 空闲即提早退出，不熬宽限期


class TestHandoff(unittest.TestCase):
    def test_handoff_cancels_old_timer_and_completes_once(self) -> None:
        sim = Simulator()
        a = Instance(sim, "A", lambda _h: b)
        b = Instance(sim, "B", lambda _h: a)
        req = Request("bg", 0, 1000, kind="background")
        a.request_lookup = b.request_lookup = lambda _r: req
        a.admit(req)
        a.stop(2000)
        sim.run(until=300)  # 跑到 t=300 再交接
        self.assertTrue(a.handoff_background(req))
        self.assertNotIn("bg", a.inflight)
        self.assertNotIn("bg", a._timers)  # 旧定时器已取消
        sim.run(until=3000)
        self.assertIs(req.outcome, Outcome.HANDOFF_COMPLETED)
        self.assertEqual(req.finish_time, 1000)  # 300 + 剩余 700，不重复计时
        self.assertEqual(sum(1 for x in req.attempts if x.result == "OK"), 1)

    def test_handoff_without_peer_keeps_running_locally(self) -> None:
        sim = Simulator()
        a = Instance(sim, "A", lambda _h: None)
        req = Request("bg2", 0, 500, kind="background")
        a.request_lookup = lambda _r: req
        a.admit(req)
        a.stop(2000)
        self.assertFalse(a.handoff_background(req))
        self.assertIn("bg2", a.inflight)  # 任务留在本地
        sim.run(until=1000)
        self.assertIs(req.outcome, Outcome.COMPLETED)


class TestFullScenario(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.results = main(core_workload(), verbose=False)

    def _req(self, label: str, rid: str) -> Request:
        return self.results[label].requests[rid]

    def test_expected_outcomes(self) -> None:
        for label in self.results:
            r = self.results[label].requests
            self.assertIs(r["R3-overrun"].outcome, Outcome.DEADLINE_KILLED)
            self.assertIs(r["R4-in-grace"].outcome, Outcome.COMPLETED)
            self.assertIs(r["R5-bg"].outcome, Outcome.HANDOFF_COMPLETED)
            self.assertIs(r["R6-stale"].outcome, Outcome.RETRY_COMPLETED)
            self.assertIs(r["R7-no-retry"].outcome, Outcome.REJECTED_DRAINING)
            self.assertIs(r["R9-dead-noretry"].outcome, Outcome.DEAD_PEER)
            self.assertIs(r["R10-dead-retry"].outcome, Outcome.RETRY_COMPLETED)
            self.assertIs(r["R11-bg2"].outcome, Outcome.COMPLETED)
            self.assertIs(r["R12-b-draining"].outcome, Outcome.REJECTED_DRAINING)
            self.assertIs(r["R13-no-peer"].outcome, Outcome.NO_PEER)

    def test_early_removal_protects_poll_traffic(self) -> None:
        # EARLY：视图里早无 A，五个轮询请求全部成功
        for i in range(1, 6):
            self.assertIs(
                self._req("EARLY", f"R8-poll{i}").outcome, Outcome.COMPLETED
            )
        # ACK_WAIT：回执窗口内视图仍含 A，无重试请求打到 A 即明确失败
        ack_failed = [
            i for i in range(1, 6)
            if self._req("ACK_WAIT", f"R8-poll{i}").outcome
            is Outcome.REJECTED_DRAINING
        ]
        self.assertTrue(ack_failed, "ACK_WAIT 窗口内应有流量打到停接单实例")

    def test_removal_timing_reflects_policy(self) -> None:
        e, a, lost = (self.results[k].registry.removal_time["A"] for k in (
            "EARLY", "ACK_WAIT", "ACK_WAIT(回执丢失)"))
        self.assertEqual(e, 500)     # 停止通知即摘
        self.assertEqual(a, 700)     # 回执后摘
        self.assertEqual(lost, 2700)  # 回执丢失，健康检查兜底

    def test_duplicate_stops_are_idempotent(self) -> None:
        for mgr in self.results.values():
            inst = mgr.instances["A"]
            self.assertEqual(inst.stops_seen, 3)
            self.assertEqual(inst.deadline, 2500)  # 宽限期不被重复通知重置

    def test_every_request_has_terminal_outcome(self) -> None:
        for mgr in self.results.values():
            for req in mgr.requests.values():
                self.assertIsNotNone(req.outcome, f"{req.rid} 悬挂未决")
                self.assertIsNotNone(req.finish_time)

    def test_no_request_completes_after_exit(self) -> None:
        # 幽灵事件回归：退出后的实例上不允许再出现成功完成
        for mgr in self.results.values():
            for req in mgr.requests.values():
                if req.outcome is Outcome.DEADLINE_KILLED:
                    continue
                for a in req.attempts:
                    if a.result != "OK":
                        continue
                    inst = mgr.instances[a.instance]
                    self.assertLessEqual(
                        (req.finish_time or 0) - a.time, req.duration + 1
                    )
                    if (
                        inst.exit_time is not None
                        and req.outcome is not Outcome.HANDOFF_COMPLETED
                    ):
                        self.assertLessEqual(req.finish_time, inst.exit_time)


if __name__ == "__main__":
    unittest.main()
