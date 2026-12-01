"""故障场景：收回通知发出后旧持有者掉线，服务器随后收到过期回写。

时间线（两种回写策略共用同一份脚本）：
  t=0    A 取得写租约；C 读并缓存文件
  t=3    A 写 A1、A2（sync：立即提交 v1、v2；deferred：只在本地变脏）
  t=4    B 请求写租约 → 服务器 t=5 向 A 发出收回通知
  t=5.5  A 掉线（收回通知在途丢失，A 永远没收到）
  t=5.6  A 的应用继续写 A3（sync：报错；deferred：继续本地累积）
  t=9    收回超时，服务器强制收回租约，授予 B（epoch+1）
  t=11   B 写 B1；t=12 B 关闭（deferred 在此回写 → 提交新版本）
  t=12.5 C 离线期间试图读 → 必须被挡住，旧副本不得交给应用
  t=16   C 重连 → 重验证后读到新版本
  t=17   A 重连 → deferred 重放脏数据 = 服务器收到"旧的回写"，
         此时 B 的新版本已提交，回写必须被拒绝；sync 则重放掉线时失败的写

运行：  python3 -m dfs_sim.scenario
"""
from __future__ import annotations

from types import SimpleNamespace

from .client import Client
from .server import Server
from .sim import Network, Sim

P = "shared.txt"
NET_DELAY = 1.0
REVOKE_TIMEOUT = 4.0


def run(policy: str, check_versions: bool = True) -> SimpleNamespace:
    sim = Sim()
    net = Network(sim, delay=NET_DELAY)
    srv = Server(net, revoke_timeout=REVOKE_TIMEOUT, check_versions=check_versions)
    net.server = srv
    clients = {cid: Client(cid, net, policy) for cid in "ABC"}
    net.clients = clients
    A, B, C = clients["A"], clients["B"], clients["C"]

    sim.at(0.0, lambda: A.open_write(P))
    sim.at(0.2, lambda: C.open_read(P))
    sim.at(3.0, lambda: A.write(P, "A1"))
    sim.at(3.2, lambda: A.write(P, "A2"))
    sim.at(4.0, lambda: B.open_write(P))
    sim.at(5.5, lambda: net.cut("A"))       # 收回通知(t=5 发出)之后掉线
    sim.at(5.6, lambda: A.write(P, "A3"))   # 掉线后的应用写
    sim.at(6.0, lambda: C.open_read(P))
    sim.at(10.0, lambda: net.cut("C"))
    sim.at(11.0, lambda: B.write(P, "B1"))
    sim.at(12.0, lambda: B.close(P))
    sim.at(12.5, lambda: C.open_read(P))    # 离线读：必须被挡住
    sim.at(16.0, lambda: net.heal("C"))
    sim.at(17.0, lambda: C.open_read(P))
    sim.at(17.0, lambda: net.heal("A"))     # A 重连 → 过期回写 / 失败写重放
    sim.run()
    return SimpleNamespace(sim=sim, server=srv, clients=clients, policy=policy)


def summarize(title: str, r: SimpleNamespace) -> None:
    f = r.server.fs(P)
    A, C = r.clients["A"], r.clients["C"]
    print(f"\n{'=' * 78}\n■ {title}\n{'=' * 78}")
    print("\n".join(r.sim.lines))
    print(f"\n  服务器最终：v{f.version} 内容={f.records}")
    print(f"  冲突区（被拒的过期回写）：{[(c.client, c.records) for c in r.server.conflicts] or '无'}")
    print(f"  A 丢失的写：{A.lost_writes or '无'}    A 未重放的失败写：{A.pending_retry or '无'}")
    reads = [(round(t, 1), v) for t, v, _ in C.read_log]
    print(f"  C 的读历史 (t, 版本)：{reads}    被挡下的读：{C.blocked_reads}    "
          f"一致性违反：{C.violations}")


def _pad(s: str, width: int) -> str:
    """按显示宽度补齐（中文占两列）。"""
    import unicodedata
    w = sum(2 if unicodedata.east_asian_width(ch) in "WF" else 1 for ch in s)
    return s + " " * max(0, width - w)


def main() -> None:
    sync = run("sync")
    summarize("策略一：同步回写（write-through，每笔应用写立即提交）", sync)

    deferred = run("deferred")
    summarize("策略二：延期回写（write-back，关闭/收回时才提交）", deferred)

    naive = run("deferred", check_versions=False)
    summarize("反面教材：延期回写 + 服务器不做版本检查", naive)

    print(f"\n{'=' * 78}\n■ 对比：中断时各能保住什么\n{'=' * 78}")
    rows = [
        ("掉线前已完成的应用写", "全部已在服务器（A1、A2 入链）", "只在 A 的缓存里，随掉线全丢"),
        ("掉线瞬间的写（A3）", "应用立即收到错误（已知丢失）", "应用以为成功（静默丢失）"),
        ("重连后", "失败写可重放，A3 最终入链", "过期回写被版本/epoch 拒绝"),
        ("服务器主版本链", "A1,A2,B1,A3 —— 无丢失", "B1 —— A 的三笔写只在冲突区"),
        ("过期数据能否污染新版本", "不会（无延期回写）", "不会（拒绝+冲突副本），除非不做版本检查"),
        ("读者 C", "失效通知+SUSPECT 挡住旧副本", "相同"),
        ("代价", "每写一次 RTT，提交次数多", "写延迟低、批量提交，但故障窗口=整个脏期"),
    ]
    w0, w1 = 22, 40
    print(f"  {_pad('', w0)}{_pad('同步回写', w1)}延期回写")
    print(f"  {'-' * (w0 + w1 + 30)}")
    for k, a, b in rows:
        print(f"  {_pad(k, w0)}{_pad(a, w1)}{b}")
    print("\n结论：同步回写把丢失窗口压到“未确认的在途写”，且丢失对应用可见；")
    print("      延期回写用故障窗口换写性能，丢失窗口=上次回写以来的全部脏数据，")
    print("      且丢失对应用静默。两者都必须靠服务端版本+租约 epoch 拒绝过期回写，")
    print("      否则旧持有者的迟到回写会静默覆盖新版本（见反面教材运行）。")


if __name__ == "__main__":
    main()
