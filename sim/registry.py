"""端点注册表：管理器持有的“真相源”，网关靠定时刷新拿快照。"""
from __future__ import annotations

from .engine import Simulator
from .models import RemovalPolicy


class Registry:
    def __init__(self, sim: Simulator, policy: RemovalPolicy,
                 ack_timeout: int | None = None) -> None:
        self.sim = sim
        self.policy = policy
        self.ack_timeout = ack_timeout  # 仅 ACK_WAIT：回执丢失时健康检查兜底间隔
        self.active: set[str] = set()
        self.acked: set[str] = set()          # 已回执的实例
        self.draining: set[str] = set()       # 收到停止通知但端点仍在的实例
        self.removal_time: dict[str, int] = {}

    # ---- 管理器侧操作 ------------------------------------------------------
    def register(self, name: str) -> None:
        self.active.add(name)

    def begin_drain(self, name: str) -> None:
        """停止通知到达注册表。重复通知幂等。"""
        if name in self.draining:
            return
        self.draining.add(name)
        if self.policy is RemovalPolicy.EARLY:
            # 提早下线：不等应用回执，立刻摘端点
            self._remove(name, reason="停止通知即摘（EARLY）")

    def application_ack(self, name: str) -> None:
        """应用完成停接准备后的回执（ACK_WAIT 策略下才推动摘端点）。"""
        self.acked.add(name)
        if self.policy is RemovalPolicy.ACK_WAIT and name in self.active:
            self._remove(name, reason="收到应用回执后摘（ACK_WAIT）")

    def health_check_failed(self, name: str) -> None:
        """健康检查发现实例已退出：ACK_WAIT 下回执丢失的兜底通道。"""
        if name in self.active:
            self._remove(name, reason="健康检查发现进程已退出，兜底摘除")

    def _remove(self, name: str, reason: str) -> None:
        self.active.discard(name)
        if name not in self.removal_time:
            self.removal_time[name] = self.sim.now
            self.sim.event_log.append(
                (self.sim.now, f"注册表摘除端点 {name}：{reason}")
            )

    # ---- 网关侧读取 --------------------------------------------------------
    def view(self) -> frozenset[str]:
        return frozenset(self.active)
