"""revstore —— 压力容器质检录波修订库。

在文件设备 d 上保存质检修订：补传（父号可后到）的录波按在案关系复核；
一件的全部祖先（经父号链可证）均在案时即为已确认、退出待核，证据限已
确认件，未待核的迟到件亦作证。compact() 回收号序起始处已退出待核件的
原样。持久变更经追加日志落盘：写成即持久，强停只可能截断末笔，冷开保全
已回执修订及关系，失答末笔整笔有或无，可续收整理。

设备接口（仅依赖文件设备）：
    names() -> 字符串名列表
    read(n) -> 该件全部字节
    write(n, o, b) -> 偏移 o 写 b（o=0 可建件，不截断）
    delete(n) -> 原子删
"""

import hashlib
import struct
import threading
import zlib

__all__ = ["open"]

MAX_ID = 0xFFFFFFFF          # 号为正 u32
MAX_PARENTS = 2              # 父号 0–2 个
MIN_RAW = 2                  # 原样最短 2B
MAX_RAW = 1 << 20            # 原样最长 1 MiB

_MAGIC = b"RS"
_T_COMMIT = 1                # 收录一笔修订
_T_RECLAIM = 2               # 回收若干件的原样
_HDR = struct.Struct("<2sBI")        # 魔数、类型、载荷长
_CRC = struct.Struct("<I")
_COMMIT_HEAD = struct.Struct("<IBI")  # 号、父数、原样长
_SHA_LEN = 20
_LOG = "log"
_PREFIX = "r"
_SUFFIX = ".raw"
_MAX_PAYLOAD = 1 << 26       # 载荷上限，仅用于识别损毁


def _raw_name(rid):
    return "%s%d%s" % (_PREFIX, rid, _SUFFIX)


def _raw_id(name):
    if not (name.startswith(_PREFIX) and name.endswith(_SUFFIX)):
        return None
    core = name[len(_PREFIX):len(name) - len(_SUFFIX)]
    if core.isdigit():
        return int(core)
    return None


def _validate(rid, parents, raw):
    """校验字段；任何错误抛 ValueError，且此时尚未触碰盘面。"""
    if isinstance(rid, bool) or not isinstance(rid, int):
        raise ValueError("号须为整数: %r" % (rid,))
    if not 1 <= rid <= MAX_ID:
        raise ValueError("号越界（正 u32）: %r" % (rid,))
    try:
        pts = tuple(parents)
    except TypeError:
        raise ValueError("父号须为可迭代: %r" % (parents,))
    if len(pts) > MAX_PARENTS:
        raise ValueError("父号至多 %d 个" % MAX_PARENTS)
    for p in pts:
        if isinstance(p, bool) or not isinstance(p, int):
            raise ValueError("父号须为整数: %r" % (p,))
        if not 1 <= p <= MAX_ID:
            raise ValueError("父号越界（正 u32）: %r" % (p,))
        if p >= rid:
            raise ValueError("父号须小于号: %r >= %r" % (p, rid))
    if len(set(pts)) != len(pts):
        raise ValueError("父号须互异")
    try:
        view = memoryview(raw)
    except TypeError:
        raise ValueError("原样须为字节类: %r" % (type(raw),))
    n = view.nbytes
    if n < MIN_RAW or n > MAX_RAW or (n & 1):
        raise ValueError("原样须为 2B–1MiB 偶长，实得 %d" % n)
    data = raw if type(raw) is bytes else view.tobytes()
    return tuple(sorted(pts)), data


class _Rec:
    __slots__ = ("parents", "raw_len", "sha1", "compacted")

    def __init__(self, parents, raw_len, sha1, compacted=False):
        self.parents = parents
        self.raw_len = raw_len
        self.sha1 = sha1
        self.compacted = compacted


class _Store(object):
    def __init__(self, dev):
        self._dev = dev
        self._lock = threading.RLock()          # 状态与设备操作的互斥
        self._compact_lock = threading.Lock()   # 整理互斥
        self._index = {}                        # 号 -> _Rec（含已回收件的关系）
        self._log_end = 0                       # 有效日志末尾（追加点）
        self._memo = None                       # 确认状态缓存，None 表示失效
        self._load()

    # ---------------- 日志 ----------------

    def _append(self, rtype, payload):
        rec = _HDR.pack(_MAGIC, rtype, len(payload)) + payload
        rec += _CRC.pack(zlib.crc32(rec) & 0xFFFFFFFF)
        self._dev.write(_LOG, self._log_end, rec)
        self._log_end += len(rec)

    def _apply(self, rtype, payload):
        """重放一条记录；返回 (是否有效, 提交号或 None)。"""
        if rtype == _T_COMMIT:
            if len(payload) < _COMMIT_HEAD.size:
                return False, None
            rid, nparents, raw_len = _COMMIT_HEAD.unpack_from(payload, 0)
            if nparents > MAX_PARENTS or rid < 1:
                return False, None
            want = _COMMIT_HEAD.size + 4 * nparents + _SHA_LEN
            if len(payload) != want:
                return False, None
            if nparents:
                pts = struct.unpack_from("<%dI" % nparents, payload,
                                         _COMMIT_HEAD.size)
            else:
                pts = ()
            pts = tuple(sorted(pts))
            sha = payload[_COMMIT_HEAD.size + 4 * nparents:want]
            old = self._index.get(rid)
            if old is not None:
                # 同一笔不会记两次；容忍完全相同的重复记录
                if (old.parents == pts and old.raw_len == raw_len
                        and old.sha1 == sha):
                    return True, rid
                return False, None
            self._index[rid] = _Rec(pts, raw_len, sha)
            self._memo = None
            return True, rid
        if rtype == _T_RECLAIM:
            if len(payload) < 4:
                return False, None
            (count,) = struct.unpack_from("<I", payload, 0)
            if len(payload) != 4 + 4 * count:
                return False, None
            for rid in struct.unpack_from("<%dI" % count, payload, 4):
                rec = self._index.get(rid)
                if rec is not None:
                    rec.compacted = True
            return True, None
        return False, None

    def _load(self):
        names = set(self._dev.names())
        last_commit = None
        if _LOG in names:
            data = self._dev.read(_LOG)
            off, end = 0, len(data)
            while off + _HDR.size <= end:
                magic, rtype, plen = _HDR.unpack_from(data, off)
                if magic != _MAGIC or plen > _MAX_PAYLOAD:
                    break
                nxt = off + _HDR.size + plen + _CRC.size
                if nxt > end:
                    break
                body = data[off:nxt - _CRC.size]
                (crc,) = _CRC.unpack_from(data, nxt - _CRC.size)
                if zlib.crc32(body) & 0xFFFFFFFF != crc:
                    break
                ok, rid = self._apply(rtype, data[off + _HDR.size:
                                                  nxt - _CRC.size])
                if not ok:
                    break
                last_commit = (rid, off) if rtype == _T_COMMIT else None
                off = nxt
            self._log_end = off
        # 末笔若为提交，核对其原样完整（整笔有或无；缺失/受损则整笔撤销）
        if last_commit is not None:
            rid, roff = last_commit
            rec = self._index.get(rid)
            if rec is not None and not rec.compacted:
                name = _raw_name(rid)
                good = False
                if name in names:
                    blob = self._dev.read(name)
                    good = (len(blob) == rec.raw_len
                            and hashlib.sha1(blob).digest() == rec.sha1)
                if not good:
                    del self._index[rid]
                    self._memo = None
                    self._log_end = roff
        # 清理孤儿原样：截断的末笔、已回收但删除未完成的
        for name in names:
            rid = _raw_id(name)
            if rid is None:
                continue
            rec = self._index.get(rid)
            if rec is None or rec.compacted:
                self._dev.delete(name)

    # ---------------- 复核 ----------------

    def _confirmed(self, rid):
        """已确认 <=> 全部可证祖先在案（已回收件仍在案）。证据限已确认件，
        未待核迟到件亦作证：迟到件自身在案链完整时，其后裔随之退出待核。"""
        memo = self._memo
        if memo is None:
            memo = self._memo = {}
        got = memo.get(rid)
        if got is not None:
            return got
        ok = True
        seen = set()
        stack = [rid]
        while stack and ok:
            x = stack.pop()
            if x in seen:
                continue
            seen.add(x)
            rec = self._index.get(x)
            if rec is None:
                ok = False
                break
            for p in rec.parents:
                if p not in self._index:
                    ok = False
                    break
                stack.append(p)
        if ok:
            for x in seen:
                memo[x] = True
        memo[rid] = ok
        return ok

    # ---------------- 接口 ----------------

    def accept(self, rid, parents, raw):
        pts, data = _validate(rid, parents, raw)
        with self._lock:
            old = self._index.get(rid)
            if old is not None:
                # 原参重投只计一次；同号异参视为错字段，盘面不变
                if old.parents != pts:
                    raise ValueError("号 %d 已在案，父号不符" % rid)
                if old.raw_len != len(data):
                    raise ValueError("号 %d 已在案，原样不符" % rid)
                if old.compacted:
                    if hashlib.sha1(data).digest() != old.sha1:
                        raise ValueError("号 %d 已在案，原样不符" % rid)
                elif self._dev.read(_raw_name(rid)) != data:
                    raise ValueError("号 %d 已在案，原样不符" % rid)
                return rid
            sha = hashlib.sha1(data).digest()
            name = _raw_name(rid)
            self._dev.write(name, 0, data)          # 先落原样
            payload = _COMMIT_HEAD.pack(rid, len(pts), len(data))
            if pts:
                payload += struct.pack("<%dI" % len(pts), *pts)
            payload += sha
            try:
                self._append(_T_COMMIT, payload)    # 后落提交，末笔整笔有或无
            except Exception:
                try:
                    self._dev.delete(name)
                except Exception:
                    pass
                raise
            self._index[rid] = _Rec(pts, len(data), sha)
            self._memo = None
            return rid

    def snapshot(self):
        """调用内同刻按号升序的 ((号, 原样), ...)；旧快照不受影响。"""
        with self._lock:
            ids = sorted(r for r, rec in self._index.items()
                         if not rec.compacted)
            return tuple((rid, self._dev.read(_raw_name(rid))) for rid in ids)

    def compact(self):
        """回收号序起始处已退出待核件的原样。整理互斥；持久变更分两阶段，
        暂停期间单采录线程仍可办完接收和快照。"""
        with self._compact_lock:
            with self._lock:
                prefix = []
                for rid in sorted(self._index):
                    if not self._confirmed(rid):
                        break
                    prefix.append(rid)
                reclaim = [r for r in prefix
                           if not self._index[r].compacted]
                if not reclaim:
                    return
                payload = struct.pack("<I", len(reclaim))
                payload += struct.pack("<%dI" % len(reclaim), *reclaim)
                self._append(_T_RECLAIM, payload)
                for rid in reclaim:
                    self._index[rid].compacted = True
            # 阶段二：删除原样文件；采录与快照可在删除间隙办完
            for rid in reclaim:
                with self._lock:
                    self._dev.delete(_raw_name(rid))


def open(dev):
    """在文件设备 d 上开盘（新建或冷开恢复）。"""
    return _Store(dev)
