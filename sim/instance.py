"""实例：SERVING -> DRAINING -> EXITED 三态状态机。"""
from __future__ import annotations

from typing import Callable

from .engine import Simulator, _HeapItem
from .models import Attempt, InstanceState, Outcome, Request


class Instance:
    def __init__(
        self,
        sim: Simulator,
        name: str,
        peer_lookup: Callable[[str], "Instance | None"],
    ) -> None:
        self.sim = sim
        self.name = name
        self.peer_lookup = peer_lookup  # 由管理器注入：按名取实例
        self.state = InstanceState.SERVING
        self.grace_ms: int | None = None
        self.deadline: int | None = None
        self.inflight: set[str] = set()          # 正在处理的请求 id
        self.background: set[str] = set()        # 其中属于后台任务的子集
        self._timers: dict[str, _HeapItem] = {}  # 请求 id -> 完成事件句柄
        self._grace_timer: _HeapItem | None = None
        self.stops_seen = 0                      # 收到过几次停止通知（验证幂等）
        self.exit_time: int | None = None
        # 由管理器注入：按 id 查请求
        self.request_lookup: Callable[[str], Request | None] = lambda _: None

    # ---- 状态查询 ----------------------------------------------------------
    @property
    def is_serving(self) -> bool:
        return self.state is InstanceState.SERVING

    @property
    def alive(self) -> bool:
        return self.state is not InstanceState.EXITED

    # ---- 接单 --------------------------------------------------------------
    def admit(self, req: Request) -> bool:
        """尝试把请求放进本实例处理。返回 False 表示当场给出明确失败。"""
        if self.state is InstanceState.EXITED:
            req.attempts.append(
                Attempt(self.sim.now, self.name, "DEAD_PEER", "进程已退出，端口拒绝连接")
            )
            return False
        if self.state is InstanceState.DRAINING:
            req.attempts.append(
                Attempt(self.sim.now, self.name, "REJECTED_DRAINING", "实例已停止接新单")
            )
            return False

        # SERVING：接单并按处理时长安排完成事件
        self.inflight.add(req.rid)
        if req.kind == "background":
            self.background.add(req.rid)
        req.attempts.append(Attempt(self.sim.now, self.name, "OK"))
        self._timers[req.rid] = self.sim.schedule(
            req.duration,
            lambda: self._on_complete(req),
            note=f"{self.sim.now + req.duration}: {req.rid} 在 {self.name} 处理完成",
        )
        return True

    def _on_complete(self, req: Request) -> None:
        if req.rid not in self.inflight:
            return  # 已被强杀或交接，事件应已取消；这里是双保险
        self._clear(req.rid)
        # 网关可能已把结局预置为 RETRY_COMPLETED，这里只补齐完成时刻
        if req.outcome is None:
            req.outcome = Outcome.COMPLETED
        req.finish_time = self.sim.now
        # DRAINING 中存量请求清空 -> 可以提早退出，不必熬到宽限期
        if self.state is InstanceState.DRAINING:
            self._maybe_exit_when_idle()

    def _clear(self, rid: str) -> None:
        self.inflight.discard(rid)
        self.background.discard(rid)
        self._timers.pop(rid, None)

    # ---- 停止通知 ----------------------------------------------------------
    def stop(self, grace_ms: int) -> None:
        """停止接新单。重复通知必须幂等：不重置宽限期、不重复计票。"""
        self.stops_seen += 1
        if self.state is not InstanceState.SERVING:
            return
        self.state = InstanceState.DRAINING
        self.grace_ms = grace_ms
        self.deadline = self.sim.now + grace_ms
        self._grace_timer = self.sim.schedule(
            grace_ms, self._grace_exit,
            note=f"{self.deadline}: {self.name} 宽限期截止（届时若仍有在途请求则强杀）",
        )
        self._maybe_exit_when_idle()

    def _maybe_exit_when_idle(self) -> None:
        if self.state is InstanceState.DRAINING and not self.inflight:
            # 0 延迟事件：让同刻的其他事件先落地，再退出
            self.sim.schedule(0, self._exit, note=f"{self.sim.now}: {self.name} 空闲，提早退出")

    def _grace_exit(self) -> None:
        if self.state is not InstanceState.DRAINING:
            return
        # 宽限期到点仍未收尾的长请求：明确失败，而不是无限悬挂
        for rid in sorted(self.inflight):
            req = self.request_lookup(rid)
            timer = self._timers.get(rid)
            if timer is not None:
                self.sim.cancel(timer)  # 取消原“处理完成”事件，杜绝强杀后又完成
            if req is not None:
                req.outcome = Outcome.DEADLINE_KILLED
                req.finish_time = self.sim.now
                req.detail = f"超过宽限期 {self.grace_ms}ms 被强杀"
                self.sim.event_log.append(
                    (self.sim.now, f"{rid} 超宽限期未完成，明确失败（DEADLINE_KILLED）")
                )
        self._exit()

    def _exit(self) -> None:
        if self.state is InstanceState.EXITED:
            return
        # 取消所有尚未触发的定时器，杜绝退出后的幽灵事件
        if self._grace_timer is not None:
            self.sim.cancel(self._grace_timer)
            self._grace_timer = None
        for timer in list(self._timers.values()):
            self.sim.cancel(timer)
        self.state = InstanceState.EXITED
        self.exit_time = self.sim.now
        self.inflight.clear()
        self.background.clear()
        self._timers.clear()

    # ---- 后台任务交接 ------------------------------------------------------
    def handoff_background(self, req: Request) -> bool:
        """DRAINING 实例把一个后台任务提早交给其他实例。"""
        if req.rid not in self.background:
            return False
        target = self.peer_lookup(f"handoff-from:{self.name}")
        if target is None or not target.alive:
            # 交不出去：任务留在本地继续跑，若宽限期内做不完则由 DEADLINE_KILLED 兜底
            req.detail = "无存活对端，交接失败，继续本地执行"
            self.sim.event_log.append(
                (self.sim.now, f"{req.rid} 交接失败：无存活对端，留在 {self.name} 继续执行")
            )
            return False
        # 取消本实例上的完成事件，防止同一请求被完成两次
        old_timer = self._timers.pop(req.rid, None)
        if old_timer is not None:
            self.sim.cancel(old_timer)
        self.inflight.discard(req.rid)
        self.background.discard(req.rid)
        req.attempts.append(
            Attempt(self.sim.now, self.name, "HANDOFF", f"交接给 {target.name}")
        )
        target.inflight.add(req.rid)
        target.background.add(req.rid)
        req.detail = f"已交接给 {target.name}，待其完成"
        # 已在本实例跑过的时长不重复计算，按剩余时长在对端重新计时
        admit_time = next(
            (a.time for a in reversed(req.attempts) if a.result == "OK"),
            self.sim.now,
        )
        remaining = max(0, req.duration - (self.sim.now - admit_time))
        target._timers[req.rid] = self.sim.schedule(
            remaining,
            lambda: target._handoff_finish(req, target),
            note=f"{self.sim.now + remaining}: {req.rid} 交接后在 {target.name} 完成（剩余 {remaining}ms）",
        )
        if self.state is InstanceState.DRAINING:
            self._maybe_exit_when_idle()
        return True

    def _handoff_finish(self, req: Request, target: "Instance") -> None:
        if req.rid not in target.inflight:
            return  # 对端也在交接后退出（极端情况），双保险
        target._clear(req.rid)
        if req.outcome is None:
            req.outcome = Outcome.HANDOFF_COMPLETED
            req.finish_time = self.sim.now
        if target.state is InstanceState.DRAINING:
            target._maybe_exit_when_idle()
