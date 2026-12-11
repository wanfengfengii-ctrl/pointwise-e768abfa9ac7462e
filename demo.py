#!/usr/bin/env python3
"""revstore 演示：质检录波收存、补传复核、整理回收、强停后冷开实读。

同一数据目录上：先收根并补传若干笔（父号后到），整理与采录并发进行；
实读在架录波求极差；随后以子进程强停制造故障，重开同一数据目录，
核对已回执修订及关系，并续收整理。
"""

import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import revstore
from devutil import CountingDevice, DirDevice, RAW_LEN, gen_raw, i16_span, make_rng

DEMO_BASE = 7000
DEMO_TOTAL = 400


def _child(dirpath):
    dev = DirDevice(dirpath)
    st = revstore.open(dev)
    rng = make_rng()
    rid = DEMO_BASE
    prev = None
    for _ in range(DEMO_TOTAL):
        raw = gen_raw(rng, RAW_LEN, full_range=True)
        st.accept(rid, [] if prev is None else [prev], raw)
        print("ACK %d %s" % (rid, hashlib.sha1(raw).hexdigest()), flush=True)
        prev = rid
        rid += 1


def _show_span(snap):
    for rid, raw in snap:
        lo, hi, span = i16_span(raw)
        print("  号 %d: min=%d max=%d 极差=%d" % (rid, lo, hi, span))
        if span != 65535:
            raise SystemExit("极差异常: 号 %d 极差 %d" % (rid, span))


def main():
    if len(sys.argv) >= 3 and sys.argv[1] == "--child":
        _child(sys.argv[2])
        return 0
    here = os.path.dirname(os.path.abspath(__file__))
    root = tempfile.mkdtemp(prefix="revstore-demo-")
    try:
        dev = CountingDevice(DirDevice(root))
        st = revstore.open(dev)
        rng = make_rng()

        print("== 录波收存（先收根，补传父号后到，整理并发） ==")
        st.accept(1, [], gen_raw(rng, RAW_LEN, full_range=True))
        st.accept(2, [1], gen_raw(rng, RAW_LEN, full_range=True))
        st.accept(4, [3], gen_raw(rng, RAW_LEN, full_range=True))  # 补传：父 3 后到
        th = threading.Thread(target=lambda: [st.compact() for _ in range(3)])
        th.start()
        st.accept(3, [2], gen_raw(rng, RAW_LEN, full_range=True))  # 迟到件作证
        th.join()
        st.accept(5, [3, 4], gen_raw(rng, RAW_LEN, full_range=True))
        snap = st.snapshot()
        print("在架件: %s" % [t[0] for t in snap])
        _show_span(snap)
        print("实读极差 65535")
        st.compact()
        print("整理后设备文件: %s（逻辑占用 %d 字节，峰值 %d 字节）"
              % (dev.names(), dev.usage, dev.peak))

        print("== 强停与冷开（重开同一数据目录） ==")
        proc = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "--child", root],
            stdout=subprocess.PIPE, cwd=here, text=True)
        acked = {}
        while True:
            line = proc.stdout.readline()
            if not line:
                break
            parts = line.split()
            if len(parts) == 3 and parts[0] == "ACK":
                acked[int(parts[1])] = parts[2]
                if len(acked) == 3:
                    time.sleep(0.03)
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
        proc.wait()
        print("强停前已回执 %d 笔" % len(acked))

        st2 = revstore.open(dev)     # 冷开同一数据目录
        snap2 = st2.snapshot()
        got = {rid: hashlib.sha1(raw).hexdigest() for rid, raw in snap2}
        lost = [r for r in acked if r not in got]
        bad = [r for r in acked if got.get(r) != acked[r]]
        extra = [r for r in got if r not in acked]
        print("冷开读回 %d 件；已回执丢失 %d 笔、受损 %d 笔"
              % (len(snap2), len(lost), len(bad)))
        if lost or bad:
            raise SystemExit("冷开未保全已回执修订")
        print("失答末笔: %s" % ("无" if not extra else "整笔在案 号 %d" % extra[0]))
        _show_span(snap2)
        print("冷开后实读极差 65535")

        st2.accept(9000, [DEMO_BASE], gen_raw(rng, RAW_LEN, full_range=True))
        st2.compact()
        print("续收整理后设备文件: %s（逻辑占用 %d 字节）" % (dev.names(), dev.usage))
        print("demo 完成")
        return 0
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
