"""离散事件模拟器与可分区网络。

- Sim：按逻辑时间顺序执行事件的极小事件循环。
- Network：在客户端与服务器之间投递消息，支持把某个客户端"掉线"
  （双向消息在送达时刻检查分区状态，掉线期间的消息一律丢弃）。
"""
from __future__ import annotations

import heapq
import itertools
from dataclasses import dataclass, field
from typing import Any, Callable


class Sim:
    def __init__(self) -> None:
        self.t = 0.0
        self._q: list[tuple[float, int, Callable[[], None]]] = []
        self._seq = itertools.count()
        self.lines: list[str] = []

    def at(self, t: float, fn: Callable[[], None]) -> None:
        heapq.heappush(self._q, (t, next(self._seq), fn))

    def after(self, dt: float, fn: Callable[[], None]) -> None:
        self.at(self.t + dt, fn)

    def log(self, msg: str) -> None:
        self.lines.append(f"[t={self.t:5.1f}] {msg}")

    def run(self) -> None:
        while self._q:
            self.t, _, fn = heapq.heappop(self._q)
            fn()


@dataclass
class Msg:
    kind: str
    path: str = ""
    payload: dict[str, Any] = field(default_factory=dict)


class Network:
    """客户端<->服务器 的消息通道，支持网络分区（掉线）。"""

    def __init__(self, sim: Sim, delay: float = 1.0) -> None:
        self.sim = sim
        self.delay = delay
        self.offline: set[str] = set()
        self.server: Any = None
        self.clients: dict[str, Any] = {}

    def cut(self, cid: str) -> None:
        self.offline.add(cid)
        self.sim.log(f"⚡ {cid} 掉线（网络分区）")
        self.clients[cid].on_disconnect()

    def heal(self, cid: str) -> None:
        self.offline.discard(cid)
        self.sim.log(f"⚡ {cid} 重连")
        self.clients[cid].on_reconnect()

    def to_server(self, src: str, msg: Msg) -> bool:
        if src in self.offline:
            self.sim.log(f"  ✗ {src}→S {msg.kind} 发不出（{src} 已离线）")
            return False

        def deliver() -> None:
            if src in self.offline:
                self.sim.log(f"  ✗ {src}→S {msg.kind} 在途丢失（{src} 已离线）")
                return
            self.server.handle(src, msg)

        self.sim.at(self.sim.t + self.delay, deliver)
        return True

    def to_client(self, dst: str, msg: Msg) -> bool:
        if dst in self.offline:
            self.sim.log(f"  ✗ S→{dst} {msg.kind} 发不出（{dst} 已离线）")
            return False

        def deliver() -> None:
            if dst in self.offline:
                self.sim.log(f"  ✗ S→{dst} {msg.kind} 在途丢失（{dst} 已离线）")
                return
            self.clients[dst].handle(msg)

        self.sim.at(self.sim.t + self.delay, deliver)
        return True
