"""运行装配：把管理器、工作负载和策略组合成一次可复现的模拟。"""
from __future__ import annotations

from .engine import Simulator
from .manager import Manager
from .models import RemovalPolicy
from .workload import Workload


def run(workload: Workload, policy: RemovalPolicy, ack_lost: bool = False) -> Manager:
    sim = Simulator()
    mgr = Manager(
        sim,
        policy=policy,
        refresh_interval=workload.refresh_interval,
        grace_ms=workload.grace_ms,
        ack_delay=workload.ack_delay,
        ack_lost=ack_lost,
        health_check_interval=workload.health_check_interval,
    )
    mgr.add_instance("A")
    mgr.add_instance("B")
    mgr.gateway.start_refresh_loop()
    mgr.start_health_checks()

    for ev in sorted(workload.events, key=lambda e: e.time):
        if ev.kind == "request":
            assert ev.request is not None
            req = ev.request
            mgr.register_request(req)
            sim.schedule(
                ev.time - sim.now,
                lambda r=req: mgr.gateway.send(r),
            )
        elif ev.kind == "stop":
            assert ev.instance is not None
            sim.schedule(
                ev.time - sim.now,
                lambda name=ev.instance: mgr.stop_instance(name),
            )
        elif ev.kind == "handoff":
            assert ev.request_id is not None
            sim.schedule(
                ev.time - sim.now,
                lambda rid=ev.request_id: mgr.handoff(rid),
            )

    # 结束时刻：最晚请求到达 + 最长处理时长，再留出刷新与健康检查各一个周期，
    # 保证回执丢失场景下健康检查兜底摘除也能在模拟结束前发生。
    # 刷新/健康检查是无限自重排的循环事件，必须用 until 收敛。
    end = max(
        ev.time + (ev.request.duration if ev.request else 0)
        for ev in workload.events
    ) + workload.refresh_interval + workload.health_check_interval + 1
    sim.run(until=end)
    return mgr
