"""领域类型：实例状态、请求结局、请求/尝试记录、下线策略。"""
from __future__ import annotations

import enum
from dataclasses import dataclass, field


class InstanceState(enum.Enum):
    # 正在接流量
    SERVING = "SERVING"
    # 已停接新单，进程仍在，宽限期内收尾存量请求
    DRAINING = "DRAINING"
    # 进程已退出，端口不再监听
    EXITED = "EXITED"


class RemovalPolicy(enum.Enum):
    # 提早下线：停止通知一到就把端点摘掉，不等应用回执
    EARLY = "EARLY"
    # 等应用回执后再摘端点；回执丢失时靠健康检查兜底
    ACK_WAIT = "ACK_WAIT"


class Outcome(enum.Enum):
    # 正常收尾
    COMPLETED = "COMPLETED"                 # 单次尝试即成功
    RETRY_COMPLETED = "RETRY_COMPLETED"     # 首试失败、换实例重试后成功
    HANDOFF_COMPLETED = "HANDOFF_COMPLETED"  # 后台任务被提早交接给其他实例后完成

    # 明确失败（调用方能拿到确定的错误语义，而不是悬挂/超时猜测）
    REJECTED_DRAINING = "REJECTED_DRAINING"  # 打到已停接单的实例，重试也无可用实例
    DEAD_PEER = "DEAD_PEER"                  # 打到进程已退出的实例（连接被拒），无重试余地
    DEADLINE_KILLED = "DEADLINE_KILLED"      # 宽限期结束仍未完成，被强制终止
    NO_PEER = "NO_PEER"                      # 客户端视图里没有任何端点


@dataclass
class Attempt:
    """一次具体的连接尝试（一个请求可能有多次尝试）。"""
    time: int
    instance: str
    result: str  # OK / REJECTED_DRAINING / DEAD_PEER
    detail: str = ""


@dataclass
class Request:
    rid: str
    arrival: int
    duration: int
    kind: str = "rpc"          # rpc（同步长请求）或 background（后台任务）
    target: str | None = None  # None 表示由网关轮询；非 None 表示旧客户端直拨该地址
    retries: int | None = None  # 单请求重试覆盖；None 用网关默认值
    attempts: list[Attempt] = field(default_factory=list)
    outcome: Outcome | None = None
    finish_time: int | None = None
    detail: str = ""

    @property
    def ok(self) -> bool:
        return self.outcome in (
            Outcome.COMPLETED,
            Outcome.RETRY_COMPLETED,
            Outcome.HANDOFF_COMPLETED,
        )
