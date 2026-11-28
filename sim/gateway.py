"""入口端网关：本地缓存端点视图，按固定间隔刷新，加权路由 + 有限重试。"""
from __future__ import annotations

from .engine import Simulator
from .models import Outcome, Request
from .registry import Registry

NO_VIEW = frozenset()


class Gateway:
    def __init__(self, sim: Simulator, registry: Registry,
                 instance_lookup, refresh_interval: int,
                 retry_budget: int = 1, seed: int = 20261129) -> None:
        self.sim = sim
        self.registry = registry
        self.instance_lookup = instance_lookup  # name -> Instance
        self.refresh_interval = refresh_interval
        self.retry_budget = retry_budget
        self.cached: frozenset[str] = NO_VIEW
        self.refresh_count = 0
        # 确定性 LCG：两个端点时等价于固定种子的 50/50 加权
        self._rng_state = seed

    def _rng(self) -> int:
        self._rng_state = (self._rng_state * 1103515245 + 12345) & 0x7FFFFFFF
        return self._rng_state

    def start_refresh_loop(self) -> None:
        # t=0 先拉一次，之后每 refresh_interval 拉一次
        self._refresh()
        self.sim.schedule(self.refresh_interval, self._refresh_loop)

    def _refresh_loop(self) -> None:
        self._refresh()
        self.sim.schedule(self.refresh_interval, self._refresh_loop)

    def _refresh(self) -> None:
        self.cached = self.registry.view()
        self.refresh_count += 1
        self.sim.event_log.append(
            (self.sim.now, f"网关刷新视图 -> {sorted(self.cached)}")
        )

    def _pick(self, candidates: list[str]) -> str:
        """加权选择：视图里只有一个候选时必然选它，多个时按确定性随机。"""
        if len(candidates) == 1:
            return candidates[0]
        return candidates[self._rng() % len(candidates)]

    # ---- 发请求 ------------------------------------------------------------
    def send(self, req: Request) -> None:
        """路由规则：
        - 带 target 的请求代表“旧客户端仍持有该地址”，直接拨号，不受缓存视图过滤；
        - 无 target 的请求按缓存视图加权选择，视图为空即 NO_PEER。
        被拒/连不上时可换实例重试，次数受重试预算限制。
        """
        budget = self.retry_budget if req.retries is None else req.retries
        excluded: set[str] = set()
        for attempt_no in range(budget + 1):
            if req.target is not None:
                # 旧客户端直拨：地址在自己手里，不经过缓存视图
                if attempt_no == 0:
                    chosen = req.target
                else:
                    candidates = [n for n in sorted(self.cached) if n not in excluded]
                    if not candidates:
                        self._fail(req, "直拨失败后视图中也无可用端点")
                        return
                    chosen = self._pick(candidates)
            else:
                candidates = [n for n in sorted(self.cached) if n not in excluded]
                if not candidates:
                    req.outcome = Outcome.NO_PEER
                    req.finish_time = self.sim.now
                    req.detail = "客户端视图中没有任何端点"
                    return
                chosen = self._pick(candidates)

            inst = self.instance_lookup(chosen)
            accepted = inst.admit(req)
            if accepted:
                if attempt_no > 0:
                    req.outcome = Outcome.RETRY_COMPLETED
                    req.detail = "首试失败，换实例重试后被接收"
                else:
                    req.detail = "首次尝试即被接收"
                return  # 最终 COMPLETED 结局由实例在完成时刻写入

            # 失败：这个实例本轮别再选了，换候选重试
            excluded.add(chosen)

        last_result = req.attempts[-1].result
        req.finish_time = self.sim.now
        if last_result == "DEAD_PEER":
            req.outcome = Outcome.DEAD_PEER
            req.detail = "连接被拒：实例进程已退出，重试预算耗尽"
        else:
            req.outcome = Outcome.REJECTED_DRAINING
            req.detail = "所有候选实例都已停止接新单"

    def _fail(self, req: Request, detail: str) -> None:
        last_result = req.attempts[-1].result if req.attempts else "NO_PEER"
        req.outcome = Outcome.DEAD_PEER if last_result == "DEAD_PEER" else Outcome.NO_PEER
        req.finish_time = self.sim.now
        req.detail = detail
