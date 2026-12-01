"""一致性不变式测试。可直接运行：python3 tests/test_coherence.py（也兼容 pytest）。"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dfs_sim.scenario import P, run  # noqa: E402


def test_sync_preserves_all_completed_writes():
    """同步回写：掉线前已确认的写全部入链；掉线期间的写报错但可重放，最终无丢失。"""
    r = run("sync")
    f = r.server.fs(P)
    assert f.records == ["A1", "A2", "B1", "A3"], f.records
    assert f.version == 4
    assert r.server.conflicts == []          # 没有过期回写需要拒
    a = r.clients["A"]
    assert a.lost_writes == []
    assert a.pending_retry == []             # A3 已重放成功


def test_deferred_loses_dirty_window_but_main_chain_survives():
    """延期回写：故障窗口 = 整个脏期（A1..A3 全丢），但过期回写被拒绝，主版本链不被污染。"""
    r = run("deferred")
    f = r.server.fs(P)
    assert f.records == ["B1"], f.records    # B 的新版本完好
    assert f.version == 1
    a = r.clients["A"]
    assert a.lost_writes == ["A1", "A2", "A3"]
    # 服务器在 B 提交 v1 之后才收到 A 的旧回写 → 拒绝并存入冲突区（数据可人工恢复）
    assert len(r.server.conflicts) == 1
    c = r.server.conflicts[0]
    assert c.client == "A" and c.records == ["A1", "A2", "A3"]
    assert c.at_version == 1                 # 被拒时 B 的 v1 已存在


def test_naive_server_without_versioning_is_corrupted():
    """反面教材：不做版本检查时，旧持有者的迟到回写被静默接受。"""
    r = run("deferred", check_versions=False)
    f = r.server.fs(P)
    # A 基于 v0 的写（与 B 的 v1 并发）被追加到 B1 之后，伪装成更新版本，且无任何冲突记录
    assert f.records == ["B1", "A1", "A2", "A3"], f.records
    assert r.server.conflicts == []


def test_readers_never_served_stale_copy():
    """读者不变式：失效通知送达后（或副本 SUSPECT 时）旧副本绝不交给应用。"""
    for policy in ("sync", "deferred"):
        r = run(policy)
        for c in r.clients.values():
            assert c.violations == 0, f"{policy}: {c.cid} 向应用提供了旧副本"
        c = r.clients["C"]
        assert c.blocked_reads == 1          # 离线期间的读被挡住，而不是给旧副本


def test_reader_sees_new_version_after_reconnect():
    """重连重验证后，读者读到的是当时服务器上的最新版本。"""
    r = run("sync")
    assert r.clients["C"].read_log[-1][2] == ["A1", "A2", "B1"]
    r = run("deferred")
    assert r.clients["C"].read_log[-1][2] == ["B1"]


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_")]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"PASS {name}")
        except AssertionError as e:
            failed += 1
            print(f"FAIL {name}: {e}")
    sys.exit(1 if failed else 0)
