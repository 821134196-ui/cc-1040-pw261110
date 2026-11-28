"""实例管理器：串联注册表、实例与网关，处理停止通知/回执/健康检查。"""
from __future__ import annotations

from .engine import Simulator
from .gateway import Gateway
from .instance import Instance
from .models import InstanceState, RemovalPolicy, Request
from .registry import Registry


class Manager:
    def __init__(self, sim: Simulator, policy: RemovalPolicy,
                 refresh_interval: int, grace_ms: int,
                 ack_delay: int = 200, ack_lost: bool = False,
                 health_check_interval: int = 300,
                 retry_budget: int = 1) -> None:
        self.sim = sim
        self.policy = policy
        self.grace_ms = grace_ms
        self.ack_delay = ack_delay
        self.ack_lost = ack_lost
        self.health_check_interval = health_check_interval

        self.registry = Registry(sim, policy)
        self.instances: dict[str, Instance] = {}
        self.requests: dict[str, Request] = {}
        self.gateway = Gateway(
            sim, self.registry, self._lookup_instance,
            refresh_interval, retry_budget,
        )

    # ---- 装配 --------------------------------------------------------------
    def add_instance(self, name: str) -> Instance:
        inst = Instance(self.sim, name, self._handoff_peer)
        inst.request_lookup = lambda rid: self.requests.get(rid)
        self.instances[name] = inst
        self.registry.register(name)
        return inst

    def register_request(self, req: Request) -> None:
        self.requests[req.rid] = req

    def _lookup_instance(self, name: str) -> Instance:
        return self.instances[name]

    def _handoff_peer(self, hint: str) -> Instance | None:
        # 优先 SERVING，其次仍存活的实例；排除发起交接者
        source = hint.split(":", 1)[1] if ":" in hint else None
        for preferred in (InstanceState.SERVING, InstanceState.DRAINING):
            for name, inst in sorted(self.instances.items()):
                if name != source and inst.alive and inst.state is preferred:
                    return inst
        return None

    # ---- 停止流程 ----------------------------------------------------------
    def stop_instance(self, name: str) -> None:
        """入口端停止通知：注册表 + 实例双侧都要幂等。"""
        inst = self.instances[name]
        duplicate = inst.stops_seen > 0
        tag = "重复停止通知（幂等忽略）" if duplicate else "停止通知"
        self.sim.event_log.append((self.sim.now, f"管理器收到 {name} 的{tag}"))
        self.registry.begin_drain(name)
        inst.stop(self.grace_ms)
        if not duplicate and not self.ack_lost:
            # 应用完成停接准备后回执（模拟固定处理耗时）
            self.sim.schedule(
                self.ack_delay, lambda: self._application_ack(name),
                note=f"{self.sim.now + self.ack_delay}: {name} 应用回执",
            )

    def _application_ack(self, name: str) -> None:
        self.sim.event_log.append((self.sim.now, f"{name} 应用发出回执"))
        self.registry.application_ack(name)

    # ---- 健康检查兜底 ------------------------------------------------------
    def start_health_checks(self) -> None:
        self.sim.schedule(self.health_check_interval, self._health_check_tick)

    def _health_check_tick(self) -> None:
        for name, inst in sorted(self.instances.items()):
            if not inst.alive and name in self.registry.active:
                self.sim.event_log.append(
                    (self.sim.now, f"健康检查发现 {name} 已退出")
                )
                self.registry.health_check_failed(name)
        self.sim.schedule(self.health_check_interval, self._health_check_tick)

    # ---- 后台任务提早交接 --------------------------------------------------
    def handoff(self, req_id: str) -> None:
        req = self.requests[req_id]
        holder = next(
            (i for i in self.instances.values() if req_id in i.background), None
        )
        if holder is None:
            return
        self.sim.event_log.append(
            (self.sim.now, f"{holder.name} 提早交接后台任务 {req_id}")
        )
        holder.handoff_background(req)
