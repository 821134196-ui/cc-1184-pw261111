"""客户端缓存：状态机 + 两种回写策略 + 掉线/重连处理。

缓存条目状态：
  clean   与服务器一致，可直接交给应用；
  dirty   有未回写的本地修改（仅延期模式）；
  invalid 已收到失效通知，必须重新拉取；
  suspect 掉线期间无法收到失效通知，副本可信度未知——
          重连并重验证之前，任何状态都不得交给应用。

关键不变式：已送达失效通知（或副本 SUSPECT）之后，旧版本绝不交给应用。
客户端用 max_invalidated 记录已送达失效通知中的最大版本，每次向应用
提供数据时校验，违反即计入 violations（测试断言其为 0）。
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .sim import Msg, Network


@dataclass
class Entry:
    path: str
    state: str = "invalid"           # invalid | clean | dirty
    version: int = 0                 # 缓存内容对应的服务器版本
    records: list[str] = field(default_factory=list)
    dirty: list[str] = field(default_factory=list)   # 未回写的应用写
    epoch: int | None = None         # 持有的写租约代数
    is_writer: bool = False
    suspect: bool = False


class Client:
    def __init__(self, cid: str, net: Network, policy: str) -> None:
        assert policy in ("sync", "deferred")
        self.cid = cid
        self.net = net
        self.sim = net.sim
        self.policy = policy
        self.cache: dict[str, Entry] = {}
        self._inflight: dict[str, list[str]] = {}     # sync 模式：已发未确认的写
        self.pending_retry: list[tuple[str, str]] = []  # sync 模式：掉线时失败、待重放的写
        # ---- 观测指标（供场景报告与测试断言）----
        self.max_invalidated = 0
        self.violations = 0
        self.read_log: list[tuple[float, int, list[str]]] = []
        self.blocked_reads = 0
        self.lost_writes: list[str] = []

    # ---------------- 应用接口（场景脚本直接调用） ----------------
    def open_read(self, path: str) -> None:
        e = self.cache.get(path)
        if e is not None and e.state == "clean" and not e.suspect:
            self._serve(path, e)
            return
        if self.cid in self.net.offline:
            self.blocked_reads += 1
            self.sim.log(f"{self.cid}: ✋ 缓存副本 SUSPECT/INVALID 且已离线——"
                         f"拒绝把旧副本交给应用（读被挡住）")
            return
        self.sim.log(f"{self.cid}: 缓存不可用，向服务器拉取 {path}")
        self.net.to_server(self.cid, Msg("open_read", path))

    def open_write(self, path: str) -> None:
        self.sim.log(f"{self.cid}: 请求 {path} 的写租约")
        self.net.to_server(self.cid, Msg("open_write", path))

    def write(self, path: str, record: str) -> None:
        e = self.cache[path]
        if self.policy == "deferred":
            e.dirty.append(record)
            e.state = "dirty"
            self.sim.log(f"{self.cid}: 应用写 {record!r} “完成”（仅写入本地缓存，未回写）")
            return
        # sync：写立即回服务器，应用在 ack 后才算完成。
        # 允许流水线：基线版本 = 已确认版本 + 在途写数量（服务器按序提交）。
        if self.cid in self.net.offline:
            self.sim.log(f"{self.cid}: ✗ 应用写 {record!r} 失败：离线无法回写，错误返回给应用")
            self.pending_retry.append((path, record))
            return
        inflight = self._inflight.setdefault(path, [])
        base = e.version + len(inflight)
        inflight.append(record)
        self.sim.log(f"{self.cid}: 同步回写 {record!r}（epoch={e.epoch}，基线 v{base}）")
        self.net.to_server(self.cid, Msg("write_sync", path, {
            "epoch": e.epoch, "base_version": base, "record": record}))

    def close(self, path: str) -> None:
        e = self.cache.get(path)
        if e is None or not e.is_writer:
            return
        if self.policy == "deferred" and e.dirty:
            self._flush(e)           # ack 之后再归还租约
        else:
            self.net.to_server(self.cid, Msg("release", path, {"epoch": e.epoch}))
            e.is_writer = False

    # ---------------- 网络事件 ----------------
    def handle(self, msg: Msg) -> None:
        getattr(self, "_on_" + msg.kind)(msg)

    def on_disconnect(self) -> None:
        for e in self.cache.values():
            e.suspect = True
        self.sim.log(f"{self.cid}: 全部缓存标记 SUSPECT（掉线期间可能错过失效通知）")

    def on_reconnect(self) -> None:
        self.sim.log(f"{self.cid}: 重连——重放未回写数据、重验证全部缓存")
        for e in self.cache.values():
            if e.dirty:
                self._flush(e)       # ← 过期回写就在这里发往服务器
            self.net.to_server(self.cid, Msg("revalidate", e.path,
                                             {"known_version": e.version}))
        if self.pending_retry:
            self.open_write(self.pending_retry[0][0])

    # ---------------- 服务器消息 ----------------
    def _on_read_grant(self, msg: Msg) -> None:
        p = msg.payload
        e = self.cache.setdefault(msg.path, Entry(msg.path))
        e.version, e.records, e.state, e.suspect = p["version"], list(p["records"]), "clean", False
        self._serve(msg.path, e)

    def _on_write_grant(self, msg: Msg) -> None:
        p = msg.payload
        e = self.cache.setdefault(msg.path, Entry(msg.path))
        e.epoch, e.version, e.records = p["epoch"], p["version"], list(p["records"])
        e.is_writer, e.state, e.suspect = True, "clean", False
        self.sim.log(f"{self.cid}: 获得写租约 {msg.path}（epoch={e.epoch}，基线 v{e.version}）")
        if self.pending_retry:       # 重连后重放掉线期间失败的写
            path, rec = self.pending_retry.pop(0)
            self.sim.log(f"{self.cid}: 重放失败的写 {rec!r}")
            self.write(path, rec)

    def _on_write_ack(self, msg: Msg) -> None:
        e = self.cache[msg.path]
        rec = self._inflight[msg.path].pop(0)
        e.records.append(rec)
        e.version = msg.payload["version"]
        self.sim.log(f"{self.cid}: 写 {rec!r} 已确认 → v{e.version}（应用写此刻才算完成）")
        if self.pending_retry:
            path, rec2 = self.pending_retry.pop(0)
            self.write(path, rec2)

    def _on_write_reject(self, msg: Msg) -> None:
        rec = self._inflight[msg.path].pop(0)
        self.lost_writes.append(rec)
        self.sim.log(f"{self.cid}: ✗ 写 {rec!r} 被拒：{msg.payload['reason']}")

    def _on_flush_ack(self, msg: Msg) -> None:
        e = self.cache[msg.path]
        e.records.extend(e.dirty)
        e.dirty.clear()
        e.version = msg.payload["version"]
        e.state = "clean"
        self.sim.log(f"{self.cid}: 回写被接受 → v{e.version}，归还租约")
        self.net.to_server(self.cid, Msg("release", msg.path, {"epoch": e.epoch}))
        e.is_writer = False

    def _on_flush_reject(self, msg: Msg) -> None:
        e = self.cache[msg.path]
        self.sim.log(f"{self.cid}: ✗ 过期回写被拒：{msg.payload['reason']}。"
                     f"丢失写 {e.dirty}（服务器冲突区留有副本）")
        self.lost_writes.extend(e.dirty)
        e.dirty.clear()
        e.is_writer = False
        e.state = "invalid"

    def _on_revoke(self, msg: Msg) -> None:
        e = self.cache.get(msg.path)
        if e is None or not e.is_writer or e.epoch != msg.payload["epoch"]:
            return
        self.sim.log(f"{self.cid}: 收到收回通知（epoch={e.epoch}），回写并归还租约")
        if e.dirty:
            self._flush(e)
        else:
            self.net.to_server(self.cid, Msg("release", msg.path, {"epoch": e.epoch}))
            e.is_writer = False

    def _on_invalidate(self, msg: Msg) -> None:
        v = msg.payload["version"]
        self.max_invalidated = max(self.max_invalidated, v)
        e = self.cache.get(msg.path)
        if e is not None and not (e.is_writer and e.version == v):
            e.state = "invalid"
        self.sim.log(f"{self.cid}: 缓存失效 {msg.path}（服务器已到 v{v}）")

    def _on_revalidate_reply(self, msg: Msg) -> None:
        p = msg.payload
        e = self.cache.get(msg.path)
        if e is None:
            return
        if p["records"] is not None:
            e.records, e.version = list(p["records"]), p["version"]
        e.suspect = False
        if e.state != "dirty":
            e.state = "clean"
        e.is_writer = (p["writer"] == self.cid)
        if e.is_writer:
            e.epoch = p["epoch"]
        self.sim.log(f"{self.cid}: 重验证 {msg.path} → v{e.version}（写租约{'仍有效' if e.is_writer else '已失效'}）")

    # ---------------- 内部 ----------------
    def _flush(self, e: Entry) -> None:
        self.sim.log(f"{self.cid}: 回写 {e.path} 脏数据 {e.dirty}（epoch={e.epoch}，基线 v{e.version}）")
        self.net.to_server(self.cid, Msg("flush", e.path, {
            "epoch": e.epoch, "base_version": e.version, "records": list(e.dirty)}))

    def _serve(self, path: str, e: Entry) -> None:
        if e.version < self.max_invalidated:
            self.violations += 1
            self.sim.log(f"{self.cid}: ‼️ 一致性违反：向应用提供 v{e.version}，"
                         f"但已收到 v{self.max_invalidated} 的失效通知")
        else:
            self.sim.log(f"{self.cid}: 应用读到 {path} v{e.version} 内容={e.records}")
        self.read_log.append((self.sim.t, e.version, list(e.records)))
