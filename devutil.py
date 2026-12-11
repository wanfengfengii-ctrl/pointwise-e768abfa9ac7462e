"""复核/演示辅助：文件设备、逻辑占用统计、确定性录波生成。"""

import array
import os
import random
import struct
import sys

SEED = 9173
RAW_LEN = 1 << 20          # 1 MiB 原样
I16_MIN = -32768
I16_MAX = 32767


class DirDevice(object):
    """目录即文件设备：names/read/write/delete。"""

    def __init__(self, path):
        self._path = os.fspath(path)
        os.makedirs(self._path, exist_ok=True)

    def _full(self, name):
        if not isinstance(name, str) or not name or os.path.basename(name) != name:
            raise ValueError("非法件名: %r" % (name,))
        return os.path.join(self._path, name)

    def names(self):
        return sorted(os.listdir(self._path))

    def read(self, name):
        fd = os.open(self._full(name), os.O_RDONLY)
        try:
            parts = []
            while True:
                chunk = os.read(fd, 1 << 20)
                if not chunk:
                    break
                parts.append(chunk)
            return b"".join(parts)
        finally:
            os.close(fd)

    def write(self, name, offset, data):
        # 偏移写；o=0 可建件；不截断。写成即持久（对强停而言）。
        fd = os.open(self._full(name), os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            os.lseek(fd, offset, os.SEEK_SET)
            view = memoryview(data)
            while view:
                n = os.write(fd, view)
                view = view[n:]
        finally:
            os.close(fd)

    def delete(self, name):
        os.unlink(self._full(name))


class CountingDevice(object):
    """包装设备，统计逻辑占用（含暂存及未释放字节）与峰值。"""

    def __init__(self, dev):
        self._dev = dev
        self._sizes = {}
        for n in dev.names():
            self._sizes[n] = len(dev.read(n))
        self.usage = sum(self._sizes.values())
        self.peak = self.usage

    def names(self):
        return self._dev.names()

    def read(self, name):
        return self._dev.read(name)

    def write(self, name, offset, data):
        self._dev.write(name, offset, data)
        self._sizes[name] = max(self._sizes.get(name, 0), offset + len(data))
        self.usage = sum(self._sizes.values())
        if self.usage > self.peak:
            self.peak = self.usage

    def delete(self, name):
        self._dev.delete(name)
        self._sizes.pop(name, None)
        self.usage = sum(self._sizes.values())


def make_rng():
    return random.Random(SEED)


def gen_raw(rng, nbytes=RAW_LEN, full_range=False):
    """种子确定性生成偶长原样；full_range 时置满量程两端点。"""
    if not full_range:
        return rng.randbytes(nbytes)
    data = bytearray(rng.randbytes(nbytes))
    struct.pack_into("<h", data, 0, I16_MIN)
    struct.pack_into("<h", data, 2, I16_MAX)
    return bytes(data)


def i16_span(raw):
    """实读小端 i16 录波，返回 (min, max, 极差)。"""
    vals = array.array("h")
    vals.frombytes(raw)
    if sys.byteorder == "big":
        vals.byteswap()
    lo = min(vals)
    hi = max(vals)
    return lo, hi, hi - lo
