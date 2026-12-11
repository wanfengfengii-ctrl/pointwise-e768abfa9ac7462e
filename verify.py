#!/usr/bin/env python3
"""revstore 复核入口。

覆盖：错字段 ValueError 且盘面不变、原参重投幂等、待核/确认与迟到作证、
起始已退出件回收、快照不变、冷开保全已回执修订及关系、十二轮场景
（线程并发、设备峰值≤16MiB、轮末≤8MiB、tracemalloc 峰值增量≤12MiB）、
强停后失答末笔整笔有或无且可续收整理。任何检查失败以非零退出。
"""

import hashlib
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback

import revstore
from devutil import CountingDevice, DirDevice, RAW_LEN, gen_raw, make_rng

MIB = 1 << 20
DEVICE_PEAK_LIMIT = 16 * MIB
DEVICE_ROUND_LIMIT = 8 * MIB
HEAP_LIMIT = 12 * MIB
ROUNDS = 12
CRASH_BASE = 100000
CRASH_TOTAL = 400


class Failure(Exception):
    pass


def check(cond, msg):
    if not cond:
        raise Failure(msg)


def sha1(b):
    return hashlib.sha1(b).hexdigest()


def expect_value_error(st, rid, parents, raw):
    try:
        st.accept(rid, parents, raw)
    except ValueError:
        return
    except Exception as exc:
        raise Failure("期望 ValueError，实为 %r" % (exc,))
    raise Failure("未抛 ValueError: id=%r parents=%r" % (rid, parents))


def has_raw(dev, rid):
    return ("r%d.raw" % rid) in dev.names()


# ---------------------------------------------------------------- 字段校验

def test_validation():
    root = tempfile.mkdtemp(prefix="revstore-val-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        raw_ok = b"\x01\x02"
        st.accept(10, [], raw_ok)
        snap0 = st.snapshot()
        names0 = dev.names()
        bad_ids = [0, -1, 2 ** 32, 2 ** 40, 1.5, "10", True, False, None, b"x"]
        bad_parents = [[1, 2, 3], [1, 1], [20], [21], [0], [-3], [2 ** 32],
                       [True], ["1"], [None], 5, "ab", [1, 2, 1]]
        bad_raws = [b"", b"\x00", b"\x01\x02\x03", b"x" * (RAW_LEN + 2),
                    b"y" * (RAW_LEN + 1), "ab", None, 5, [1, 2]]
        for bid in bad_ids:
            expect_value_error(st, bid, [], raw_ok)
        for bp in bad_parents:
            expect_value_error(st, 20, bp, raw_ok)
        for br in bad_raws:
            expect_value_error(st, 20, [], br)
        expect_value_error(st, 20, [20], raw_ok)      # 父即自身
        expect_value_error(st, 20, [2 ** 32 - 1], raw_ok)
        check(st.snapshot() == snap0, "ValueError 后盘面改变")
        check(dev.names() == names0, "ValueError 后设备文件改变")
        # 合法边界：最号、最短/最长原样、双父、父可后到、字节类
        st.accept(1, [], b"\x00\x01")
        st.accept(2 ** 32 - 1, [], b"\x03\x04")
        st.accept(3, [1, 2], b"\x05\x06")             # 父 2 未到，可后到
        st.accept(4, [3, 1], b"\x07\x08" * (RAW_LEN // 4))
        st.accept(5, [4], bytearray(b"\x09\x0a"))
        st.accept(6, [5], memoryview(b"\x0b\x0c"))
        check([t[0] for t in st.snapshot()] == [1, 3, 4, 5, 6, 10, 2 ** 32 - 1],
              "边界收录后快照号序不符")
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ---------------------------------------------------------------- 幂等

def test_idempotency():
    root = tempfile.mkdtemp(prefix="revstore-idem-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        rng = make_rng()
        raw1 = gen_raw(rng, 4096)
        raw2 = gen_raw(rng, 4096)
        st.accept(1, [], raw1)
        st.accept(5, [1, 3], raw1)
        usage0 = dev.usage
        snap0 = st.snapshot()
        check(st.accept(5, [1, 3], raw1) == 5, "原参重投应返号")
        check(st.accept(5, [3, 1], raw1) == 5, "父序不同的同参重投应幂等")
        check(dev.usage == usage0, "重投不应再落盘")
        check(st.snapshot() == snap0, "重投不应改变盘面")
        expect_value_error(st, 5, [1], raw1)          # 父不同
        expect_value_error(st, 5, [1, 3], raw2)       # 原样不同
        expect_value_error(st, 5, [1, 3], raw1[:2048])
        check(st.accept(5, [1, 3], raw1) == 5, "冲突后原参仍应幂等")
        check(dev.usage == usage0, "冲突不应落盘")
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ------------------------------------------------------- 待核/确认/整理

def test_pending_compact():
    root = tempfile.mkdtemp(prefix="revstore-pend-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        rng = make_rng()

        def acc(rid, parents):
            st.accept(rid, parents, gen_raw(rng, 4096))

        acc(1, [])
        acc(3, [2])      # 待核：父 2 后到
        acc(4, [1])      # 已确认
        st.compact()
        check(not has_raw(dev, 1), "起始已退出件应被回收")
        check(has_raw(dev, 3), "待核件不应被回收")
        check(has_raw(dev, 4), "待核件之后的确认件不应越过起始前缀被回收")
        acc(2, [])       # 未待核迟到件亦作证：3 退出待核
        st.compact()
        check(not has_raw(dev, 2) and not has_raw(dev, 3)
              and not has_raw(dev, 4), "迟到作证后应整体退出并回收")
        check(st.snapshot() == (), "全部回收后快照应为空")
        # 链式补传：22→21→20，20 迟到补齐后全链退出待核
        acc(21, [20])
        acc(22, [21])
        acc(20, [])
        st.compact()
        check(st.snapshot() == (), "链式迟到作证后应整体回收")
        # 永久待核件阻断起始前缀
        acc(30, [29])
        acc(31, [30])
        st.compact()
        check(has_raw(dev, 30) and has_raw(dev, 31), "待核链不应被回收")
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ---------------------------------------------------------------- 快照

def test_snapshot_immutability():
    root = tempfile.mkdtemp(prefix="revstore-snap-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        rng = make_rng()
        r1 = gen_raw(rng, 2048)
        r2 = gen_raw(rng, 2048)
        st.accept(1, [], r1)
        st.accept(2, [1], r2)
        snap1 = st.snapshot()
        check(snap1 == ((1, r1), (2, r2)), "快照内容不符")
        st.accept(3, [2], gen_raw(rng, 2048))
        st.compact()
        check(st.snapshot() == (), "整理后快照应为空")
        check(snap1 == ((1, r1), (2, r2)), "旧快照不应改变")
        check([t[0] for t in snap1] == [1, 2], "快照应按号升序")
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ---------------------------------------------------------------- 冷开

def test_cold_open():
    root = tempfile.mkdtemp(prefix="revstore-cold-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        rng = make_rng()
        raws = {}

        def acc(s, rid, parents):
            raw = gen_raw(rng, 2048)
            raws[rid] = raw
            s.accept(rid, parents, raw)

        acc(st, 1, [])
        acc(st, 2, [1])
        acc(st, 4, [3])          # 待核：父 3 未到
        st.compact()             # 回收起始已退出的 1、2
        snap0 = st.snapshot()
        check([t[0] for t in snap0] == [4], "整理后应仅剩待核件")
        st2 = revstore.open(dev)  # 冷开
        check(st2.snapshot() == snap0, "冷开快照应与关前一致")
        check(st2.accept(2, [1], raws[2]) == 2, "冷开后原参重投应幂等")
        expect_value_error(st2, 2, [1], b"\xff" * 2048)
        expect_value_error(st2, 2, [], raws[2])
        acc(st2, 3, [2])         # 迟到件作证：4 退出待核
        st2.compact()
        check(st2.snapshot() == (), "迟到作证后整理应全部回收")
        acc(st2, 5, [4])         # 可续收：父 4 已回收仍在案
        check([t[0] for t in st2.snapshot()] == [5], "续收不符")
        st3 = revstore.open(dev)  # 再冷开
        check(st3.snapshot() == ((5, raws[5]),), "再冷开续收件应在案")
        st3.compact()
        check(st3.snapshot() == (), "续整理应回收")
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ------------------------------------------------------- 十二轮场景

def test_scenario():
    root = tempfile.mkdtemp(prefix="revstore-scn-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        rng = make_rng()
        model = {}               # 号 -> 原样 sha1（不留全量原样）

        def acc(rid, parents):
            raw = gen_raw(rng, RAW_LEN)
            st.accept(rid, parents, raw)
            model[rid] = sha1(raw)

        def check_snapshot():
            snap = st.snapshot()
            ids = [t[0] for t in snap]
            check(ids == sorted(ids) and len(ids) == len(set(ids)),
                  "快照未按号升序或号重复")
            for rid, raw in snap:
                check(model.get(rid) == sha1(raw),
                      "快照原样与在案不符: 号 %d" % rid)
            return ids

        import tracemalloc
        tracemalloc.start()      # 开盘备料后计峰值增量
        try:
            acc(1, [])           # 先收根
            prev_last = 1
            next_id = 2
            for rnd in range(ROUNDS):
                a, b, c, d, e = range(next_id, next_id + 5)
                next_id += 5
                acc(a, [prev_last])          # a 接前末件
                acc(d, [c])                  # d→c，c 后到
                ids_pre = check_snapshot()
                check(d in ids_pre, "待核件应在快照中")
                st.compact()                 # 待核件阻断回收
                check(d in check_snapshot(), "待核件不应被回收")
                errs = []

                def compact_loop():
                    try:
                        for _ in range(4):
                            st.compact()
                    except Exception as exc:
                        errs.append(exc)

                th = threading.Thread(target=compact_loop)
                th.start()
                acc(c, [a])                  # c→a（整理暂停时）
                check_snapshot()             # 单采录线程办完接收和快照
                th.join()
                check(not errs, "整理线程异常: %r" % (errs,))
                acc(b, [])                   # 无父 b
                acc(e, [b, d])               # e→b 和 d
                check_snapshot()
                st.compact()                 # 轮末再整理
                check(dev.usage <= DEVICE_ROUND_LIMIT,
                      "轮末设备逻辑占用超限: %d" % dev.usage)
                check(dev.names() == ["log"], "轮末应仅剩日志: %r" % dev.names())
                check(st.snapshot() == (), "轮末整理后应全部回收")
                prev_last = e
            check(dev.peak <= DEVICE_PEAK_LIMIT,
                  "设备峰值超限: %d" % dev.peak)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        check(peak <= HEAP_LIMIT, "tracemalloc 峰值增量超限: %d" % peak)
        st2 = revstore.open(dev)             # 冷开
        check(st2.snapshot() == (), "冷开后应无在架原样")
        expect_value_error(st2, 1, [], b"\x00" * RAW_LEN)
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ---------------------------------------------------------------- 线程

def test_threads():
    root = tempfile.mkdtemp(prefix="revstore-thr-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        rng = make_rng()
        model = {}
        errs = []

        def acc(rid, parents, nbytes=64 * 1024):
            raw = gen_raw(rng, nbytes)
            st.accept(rid, parents, raw)
            model[rid] = sha1(raw)

        def ingester():
            try:
                for i in range(15):
                    rid = 100 + i
                    acc(rid, [rid - 1] if i else [])
                    if i % 3 == 0:
                        st.snapshot()
                acc(160, [159])            # 补传：父 159 后到
                acc(159, [])
                acc(500, [499])            # 永久待核
                for i in range(15, 30):
                    rid = 100 + i
                    acc(rid, [rid - 1])
            except Exception as exc:
                errs.append(("ingester", exc))

        def snapshooter():
            try:
                for _ in range(40):
                    snap = st.snapshot()
                    ids = [t[0] for t in snap]
                    if ids != sorted(ids):
                        errs.append(("snapshooter", Failure("快照乱序")))
                        return
                    time.sleep(0.001)
            except Exception as exc:
                errs.append(("snapshooter", exc))

        def compactor():
            try:
                for _ in range(15):
                    st.compact()
                    time.sleep(0.001)
            except Exception as exc:
                errs.append(("compactor", exc))

        threads = [threading.Thread(target=ingester),
                   threading.Thread(target=snapshooter),
                   threading.Thread(target=compactor),
                   threading.Thread(target=compactor)]   # 整理互斥
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        check(not errs, "并发异常: %r" % (errs,))
        st.compact()
        snap = st.snapshot()
        check([t[0] for t in snap] == [500],
              "仅永久待核件应在架: %r" % [t[0] for t in snap])
        check(sha1(snap[0][1]) == model[500], "待核件原样受损")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _compact_crash_child(dirpath):
    # 整理中途强停：回收记录落盘后，删首个原样文件时断电
    class DieOnDelete(DirDevice):
        def delete(self, name):
            os._exit(0)

    st = revstore.open(DieOnDelete(dirpath))
    rng = make_rng()
    st.accept(1, [], gen_raw(rng, 4096))
    st.accept(2, [1], gen_raw(rng, 4096))
    st.accept(3, [2], gen_raw(rng, 4096))
    st.compact()


def test_compact_crash():
    here = os.path.dirname(os.path.abspath(__file__))
    root = tempfile.mkdtemp(prefix="revstore-ccrash-")
    try:
        proc = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "--compact-crash-child", root],
            cwd=here)
        proc.wait()
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)              # 冷开：回收记录已持久，孤儿原样即清
        check(st.snapshot() == (), "整理中强停，已回收件不应复现")
        check(dev.names() == ["log"], "整理中强停，孤儿原样应清理: %r" % dev.names())
        st.accept(4, [3], b"\x01\x02")       # 可续收整理
        st.compact()
        check(st.snapshot() == (), "续收整理后应全部回收")
        check(dev.names() == ["log"], "续整理后应仅剩日志")
    finally:
        shutil.rmtree(root, ignore_errors=True)


# ---------------------------------------------------------------- 强停

def _crash_child(dirpath):
    dev = DirDevice(dirpath)
    st = revstore.open(dev)
    rng = make_rng()
    rid = CRASH_BASE
    prev = None
    for _ in range(CRASH_TOTAL):
        raw = gen_raw(rng, RAW_LEN)
        st.accept(rid, [] if prev is None else [prev], raw)
        print("ACK %d %s" % (rid, sha1(raw)), flush=True)
        prev = rid
        rid += 1


def _expected_crash_hashes():
    rng = make_rng()
    out = {}
    for i in range(CRASH_TOTAL):
        out[CRASH_BASE + i] = sha1(gen_raw(rng, RAW_LEN))
    return out


def test_force_stop():
    here = os.path.dirname(os.path.abspath(__file__))
    expected = _expected_crash_hashes()
    for attempt in range(3):
        root = tempfile.mkdtemp(prefix="revstore-crash-")
        try:
            proc = subprocess.Popen(
                [sys.executable, os.path.abspath(__file__), "--crash-child", root],
                stdout=subprocess.PIPE, cwd=here, text=True)
            acked = {}
            while True:
                line = proc.stdout.readline()
                if not line:
                    break
                parts = line.split()
                if len(parts) == 3 and parts[0] == "ACK":
                    acked[int(parts[1])] = parts[2]
                    if len(acked) >= 4 and random.random() < 0.5:
                        try:
                            proc.kill()      # 强停
                        except ProcessLookupError:
                            pass
            proc.wait()
            check(len(acked) >= 1, "强停前应有已回执笔")
            dev = CountingDevice(DirDevice(root))
            st = revstore.open(dev)          # 冷开
            snap = st.snapshot()
            got = dict(snap)
            for rid, h in acked.items():
                check(rid in got, "已回执修订丢失: 号 %d" % rid)
                check(sha1(got[rid]) == h, "已回执原样受损: 号 %d" % rid)
            extra = [r for r in got if r not in acked]
            check(len(extra) <= 1, "未回执件多于一笔: %r" % extra)
            if extra:
                check(extra[0] == max(acked) + 1, "未回执件号不符: %r" % extra)
                check(sha1(got[extra[0]]) == expected[extra[0]],
                      "失答末笔应为整笔: 号 %d" % extra[0])
            for name in dev.names():
                if name == "log":
                    continue
                rid = int(name[1:-4])
                check(rid in got, "孤儿原样未清理: %s" % name)
            # 可续收整理
            st.accept(CRASH_BASE + CRASH_TOTAL, [CRASH_BASE], b"\x01\x02")
            st.compact()
            st2 = revstore.open(dev)
            check(st2.snapshot() == (), "续收整理冷开后应全部回收")
        finally:
            shutil.rmtree(root, ignore_errors=True)


# ---------------------------------------------------------------- 入口

def main():
    if len(sys.argv) >= 3 and sys.argv[1] == "--crash-child":
        _crash_child(sys.argv[2])
        return 0
    if len(sys.argv) >= 3 and sys.argv[1] == "--compact-crash-child":
        _compact_crash_child(sys.argv[2])
        return 0
    tests = [
        ("字段校验", test_validation),
        ("幂等重投", test_idempotency),
        ("待核/确认/整理", test_pending_compact),
        ("快照不变", test_snapshot_immutability),
        ("冷开保全", test_cold_open),
        ("十二轮场景(线程/限量)", test_scenario),
        ("线程并发", test_threads),
        ("强停恢复", test_force_stop),
        ("整理中强停", test_compact_crash),
    ]
    failures = 0
    for name, fn in tests:
        try:
            fn()
            print("PASS %s" % name)
        except Exception:
            failures += 1
            print("FAIL %s" % name)
            traceback.print_exc()
    if failures:
        print("verify: %d 项失败" % failures)
        return 1
    print("verify: 全部通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
