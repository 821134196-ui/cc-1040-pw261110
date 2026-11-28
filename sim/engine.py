"""离散事件引擎：按 (时间, 序号) 排序的堆，支持取消已排程事件。时间取整数毫秒。"""
from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Callable


@dataclass(order=True)
class _HeapItem:
    time: int
    seq: int
    callback: Callable[[], None] = field(compare=False)
    cancelled: bool = field(default=False, compare=False)


class Simulator:
    """最小可用的离散事件调度器。"""

    def __init__(self) -> None:
        self._heap: list[_HeapItem] = []
        self._seq = 0
        self._cancelled = 0
        self.now = 0
        self.event_log: list[tuple[int, str]] = []

    def schedule(self, delay: int, callback: Callable[[], None], note: str = "") -> _HeapItem:
        """在 now + delay 时刻执行 callback；delay 可为 0（同一时刻按提交顺序执行）。

        返回事件句柄，可传给 cancel()。
        """
        if delay < 0:
            raise ValueError("delay 不能为负")
        item = _HeapItem(self.now + delay, self._seq, callback)
        self._seq += 1
        heapq.heappush(self._heap, item)
        if note:
            self.event_log.append((item.time, note))
        return item

    def cancel(self, item: _HeapItem) -> None:
        if item.cancelled:
            return
        item.cancelled = True
        self._cancelled += 1
        # 取消事件积累过多时压缩堆，避免空转
        if self._cancelled > len(self._heap):
            self._heap = [x for x in self._heap if not x.cancelled]
            heapq.heapify(self._heap)
            self._cancelled = 0

    def run(self, until: int | None = None) -> None:
        while self._heap:
            item = heapq.heappop(self._heap)
            if item.cancelled:
                continue
            if until is not None and item.time > until:
                heapq.heappush(self._heap, item)
                return
            self.now = item.time
            item.callback()
