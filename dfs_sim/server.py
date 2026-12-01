"""服务端：文件版本 + 限时独占写租约（epoch）+ 收回通知 + 过期回写拒绝。

一致性核心规则（类比 NFSv4 stateid/租约、AFS callback、HTTP If-Match）：
  接受一次写/回写，当且仅当：
    1. 来件者就是当前租约持有者，且 epoch 与当前租约一致（防"旧租约的鬼"）；
    2. 基线版本 base_version 等于当前版本（防并发写者互相覆盖）。
  被拒绝的回写不丢弃，记入冲突区（conflicts），供事后人工合并/恢复。

  check_versions=False 的"天真模式"用于对照：展示不做版本检查时
  过期回写如何静默污染主版本链。
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .sim import Msg, Network


@dataclass
class FileState:
    path: str
    version: int = 0
    records: list[str] = field(default_factory=list)
    writer: str | None = None          # 当前写租约持有者
    epoch: int = 0                     # 租约代数，每次授予 +1
    readers: set[str] = field(default_factory=set)  # 持有缓存副本、需要失效通知的客户端
    pending: list[str] = field(default_factory=list)  # 等待租约的请求者


@dataclass
class Conflict:
    client: str
    epoch: int
    base_version: int
    records: list[str]
    reason: str
    at_version: int                    # 被拒绝时服务器的当前版本


class Server:
    def __init__(self, net: Network, revoke_timeout: float = 4.0, check_versions: bool = True) -> None:
        self.net = net
        self.sim = net.sim
        self.revoke_timeout = revoke_timeout   # 租约限时独占：收回通知发出后等待归还的期限
        self.check_versions = check_versions
        self.files: dict[str, FileState] = {}
        self.conflicts: list[Conflict] = []

    def fs(self, path: str) -> FileState:
        return self.files.setdefault(path, FileState(path))

    # ---------------- 消息入口 ----------------
    def handle(self, src: str, msg: Msg) -> None:
        getattr(self, "_on_" + msg.kind)(src, msg)

    def _on_open_read(self, src: str, msg: Msg) -> None:
        f = self.fs(msg.path)
        f.readers.add(src)
        self.net.to_client(src, Msg("read_grant", msg.path,
                                    {"version": f.version, "records": list(f.records)}))

    def _on_open_write(self, src: str, msg: Msg) -> None:
        f = self.fs(msg.path)
        f.readers.add(src)
        if f.writer is None or f.writer == src:
            self._grant_write(f, src)
            return
        # 已有其他持有者：发出收回通知，并启动限时（到期强制收回）
        if src not in f.pending:
            f.pending.append(src)
        old, epoch_then = f.writer, f.epoch
        self.sim.log(f"S: {src} 请求写租约 → 向 {old} 发出收回通知 (epoch={f.epoch})，"
                     f"限 {self.revoke_timeout} 内归还")
        self.net.to_client(old, Msg("revoke", msg.path, {"epoch": f.epoch}))

        def on_timeout() -> None:
            if f.writer == old and f.epoch == epoch_then and f.pending:
                self.sim.log(f"S: {old} 未在期限内归还租约，强制收回 (epoch {f.epoch}→{f.epoch + 1})")
                f.writer = None
                self._grant_write(f, f.pending.pop(0))

        self.sim.after(self.revoke_timeout, on_timeout)

    def _on_release(self, src: str, msg: Msg) -> None:
        f = self.fs(msg.path)
        if f.writer == src and msg.payload["epoch"] == f.epoch:
            self.sim.log(f"S: {src} 归还写租约 (epoch={f.epoch})")
            f.writer = None
            if f.pending:
                self._grant_write(f, f.pending.pop(0))

    def _on_write_sync(self, src: str, msg: Msg) -> None:
        """同步回写：每一笔应用写都立即作为新版本提交。"""
        f = self.fs(msg.path)
        p = msg.payload
        ok, why = self._accept(f, src, p["epoch"], p["base_version"])
        if ok:
            f.records.append(p["record"])
            f.version += 1
            self.sim.log(f"S: 提交 {src} 的同步写 {p['record']!r} → v{f.version} 内容={f.records}")
            self._invalidate(f, except_=src)
            self.net.to_client(src, Msg("write_ack", msg.path, {"version": f.version}))
        else:
            self._reject(f, src, p["epoch"], p["base_version"], [p["record"]], why,
                         msg.path, "write_reject")

    def _on_flush(self, src: str, msg: Msg) -> None:
        """延期回写：客户端把累积的脏数据作为**一个**新版本提交。"""
        f = self.fs(msg.path)
        p = msg.payload
        ok, why = self._accept(f, src, p["epoch"], p["base_version"])
        if ok:
            f.records.extend(p["records"])
            f.version += 1
            self.sim.log(f"S: 接受 {src} 的回写 {p['records']} → v{f.version} 内容={f.records}")
            self._invalidate(f, except_=src)
            self.net.to_client(src, Msg("flush_ack", msg.path, {"version": f.version}))
        else:
            self._reject(f, src, p["epoch"], p["base_version"], list(p["records"]), why,
                         msg.path, "flush_reject")

    def _on_revalidate(self, src: str, msg: Msg) -> None:
        f = self.fs(msg.path)
        known = msg.payload["known_version"]
        self.net.to_client(src, Msg("revalidate_reply", msg.path, {
            "version": f.version,
            "records": list(f.records) if known != f.version else None,
            "writer": f.writer,
            "epoch": f.epoch,
        }))

    # ---------------- 内部 ----------------
    def _grant_write(self, f: FileState, src: str) -> None:
        f.epoch += 1
        f.writer = src
        self.sim.log(f"S: 授予 {src} 写租约 {f.path} (epoch={f.epoch}, 基线 v{f.version})")
        self.net.to_client(src, Msg("write_grant", f.path,
                                    {"epoch": f.epoch, "version": f.version,
                                     "records": list(f.records)}))

    def _accept(self, f: FileState, src: str, epoch: int, base_version: int) -> tuple[bool, str]:
        if not self.check_versions:
            return True, ""
        if f.writer != src or epoch != f.epoch:
            return False, (f"租约已失效（当前持有者={f.writer} epoch={f.epoch}，"
                           f"来件 {src} epoch={epoch}）")
        if base_version != f.version:
            return False, f"基线版本过旧（当前 v{f.version}，来件基于 v{base_version}）"
        return True, ""

    def _reject(self, f: FileState, src: str, epoch: int, base_version: int,
                records: list[str], why: str, path: str, reject_kind: str) -> None:
        self.conflicts.append(Conflict(src, epoch, base_version, records, why, f.version))
        self.sim.log(f"S: ✗ 拒绝 {src} 的过期回写 {records}：{why}。"
                     f"内容存入冲突区（当前 v{f.version}={f.records} 不受影响）")
        self.net.to_client(src, Msg(reject_kind, path,
                                    {"reason": why, "version": f.version}))

    def _invalidate(self, f: FileState, except_: str) -> None:
        for r in sorted(f.readers):
            if r != except_:
                self.sim.log(f"S: → {r} 失效通知 {f.path}（新版本 v{f.version}）")
                self.net.to_client(r, Msg("invalidate", f.path, {"version": f.version}))
