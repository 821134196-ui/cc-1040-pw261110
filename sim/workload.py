"""固定工作负载：同一组事件在不同下线策略下复现，便于逐条对比。

时间单位毫秒。两个实例 A/B，网关每 200ms 才刷新一次端点视图（刷新间隔是显式建模对象）。

阶段一（t<=2500）：只停 A，演练三态转换、宽限期、后台交接与陈旧地址。
阶段二（t>=3200）：B 也停止，演练无对端交接、视图全空与停接单拒绝。
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, field

from .models import Request


@dataclass
class WorkloadEvent:
    time: int
    kind: str  # request | stop | handoff
    request: Request | None = None
    instance: str | None = None
    request_id: str | None = None


@dataclass
class Workload:
    refresh_interval: int = 200
    grace_ms: int = 2000
    ack_delay: int = 200
    health_check_interval: int = 300
    events: list[WorkloadEvent] = field(default_factory=list)

    def clone(self) -> "Workload":
        """深拷贝：每个策略跑在独立的请求对象上，互不污染尝试记录。"""
        return copy.deepcopy(self)


def core_workload() -> Workload:
    w = Workload()
    add = w.events.append

    # ---- 停止前的基线流量 --------------------------------------------------
    add(WorkloadEvent(100, "request", Request("R1", 100, 300, target="A")))
    add(WorkloadEvent(300, "request", Request("R2", 300, 200, target="B")))

    # 停止通知到达前就已在 A 上跑的在途请求（宽限期语义的两个对照）：
    # R3 做到 t=3000，超过 A 的宽限期终点 t=2500 -> 必须明确失败
    add(WorkloadEvent(400, "request", Request(
        "R3-overrun", 400, 2600, target="A",
        detail="长请求：超过宽限期，预期被强杀",
    )))
    # R4 做到 t=1350，在宽限期内 -> 允许正常收尾
    add(WorkloadEvent(450, "request", Request(
        "R4-in-grace", 450, 900, target="A",
        detail="长请求：宽限期内做完，预期正常收尾",
    )))
    # 后台任务：停止后提早交接给 B
    add(WorkloadEvent(480, "request", Request(
        "R5-bg", 480, 1600, kind="background", target="A",
        detail="后台任务：预期提早交接",
    )))

    # ---- t=500：停止通知 + 同刻第二次停止通知 ------------------------------
    add(WorkloadEvent(500, "stop", instance="A"))
    add(WorkloadEvent(500, "stop", instance="A"))

    # t=550：实例已停接单，旧客户端仍持有 A 的地址（带 target 直拨）。
    # 有重试预算：A 当场拒绝，换 B 重试成功。
    add(WorkloadEvent(550, "request", Request(
        "R6-stale", 550, 100, target="A",
        detail="旧客户端持有 A 地址，带重试",
    )))
    # t=550：同样打 A，但客户端不重试 -> 明确失败 REJECTED_DRAINING
    add(WorkloadEvent(550, "request", Request(
        "R7-no-retry", 550, 100, target="A", retries=0,
        detail="旧客户端持有 A 地址，无重试",
    )))

    # t=700 起连续五个无 target 的网关轮询请求，无重试。
    # EARLY：t=600 刷新后视图已无 A，五个全部落到 B -> 成功；
    # ACK_WAIT：回执 t=700 才到、t=800 刷新才生效，视图里还有 A，
    #           加权路由约一半打到停接单的 A -> 当场明确失败。
    for i, t in enumerate(range(700, 741, 10)):
        add(WorkloadEvent(t, "request", Request(
            f"R8-poll{i + 1}", t, 80, retries=0,
            detail="轮询流量：暴露两种策略的视图时差",
        )))

    add(WorkloadEvent(850, "handoff", request_id="R5-bg"))
    # t=900：第三次停止通知（此时 A 早已 DRAINING，仍须幂等）
    add(WorkloadEvent(900, "stop", instance="A"))

    # ---- A 退出之后：陈旧地址打到死进程 ------------------------------------
    # A 因 R3 在途无法空闲退出，t=2500 宽限期到点退出。
    add(WorkloadEvent(2700, "request", Request(
        "R9-dead-noretry", 2700, 100, target="A", retries=0,
        detail="旧客户端打到已退出进程，无重试",
    )))
    add(WorkloadEvent(2800, "request", Request(
        "R10-dead-retry", 2800, 100, target="A",
        detail="旧客户端打到已退出进程，带重试",
    )))

    # ---- 阶段二：B 也进入停接单 -------------------------------------------
    # 给 B 一个在途后台任务，使它停止后保持 DRAINING 而非立刻退出。
    # 交接时 A 已退出 -> 交接失败，任务留在 B 本地续跑，并在 B 的宽限期内正常收尾；
    # “本地也跑不完”的强杀路径已由 R3-overrun 覆盖。
    add(WorkloadEvent(3000, "request", Request(
        "R11-bg2", 3000, 1500, kind="background", target="B",
        detail="B 上的后台任务：停止后尝试交接",
    )))
    add(WorkloadEvent(3200, "stop", instance="B"))
    add(WorkloadEvent(3300, "handoff", request_id="R11-bg2"))

    # t=3500：B 还活着但停接单，直拨且不重试 -> REJECTED_DRAINING
    add(WorkloadEvent(3500, "request", Request(
        "R12-b-draining", 3500, 100, target="B", retries=0,
        detail="B 停接单后直拨，无重试",
    )))
    # t=3300：无 target 轮询。EARLY 视图已空 -> NO_PEER；
    # ACK_WAIT 视图里还有已停的 B，白打一次后才得到 NO_PEER。
    add(WorkloadEvent(3300, "request", Request(
        "R13-no-peer", 3300, 100,
        detail="所有实例停接后的轮询请求",
    )))
    return w
