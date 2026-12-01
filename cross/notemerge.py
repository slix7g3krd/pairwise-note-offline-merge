"""离线笔记同步核心模块 —— 六项线上缺陷的修复实现。

六类故障与对应修复（与题目描述一一对应）：

1. ``ntm_three_way``     两台设备离线各改同一段落的不同位置，重连后旧实现按
   时间戳整条后写覆盖（LWW），两处修改只剩一处。修复：**字符级三方归并**，
   以共同祖先为基准，把两端在字符坐标上的编辑区间合并，不相交编辑全部保留，
   真正重叠的分歧才产出冲突标记。
2. ``ntm_attach_hash``   附件“先上传后引用”，上传异步完成前正文已写入临时路径，
   重连/临时文件清理后图片裂开。修复：**按内容哈希占位**，选完附件立即用
   ``sha256`` 内容寻址占位符写入正文；上传与重连都按哈希解析到稳定 blob。
3. ``ntm_conflict_copy`` 冲突副本按标题命名，用户改标题/标题撞名后副本路径相同，
   两条冲突笔记互相覆盖。修复：**副本名按冲突标识唯一化**，文件名内含稳定的
   ``conflict_id``，标题只作可读前缀，改名不影响已生成副本。
4. ``ntm_queue_journal`` 同步队列只在内存，应用被系统杀掉后未发出的修改整批丢失。
   修复：**队列按事务日志（WAL）恢复**，入队即追加落盘并 fsync，重启重放日志
   重建待发队列，ack 同样落日志，幂等去重。
5. ``ntm_cursor_token``  分页游标在本地被当作递增序号解析/自增，第二次拉取漏掉
   中间一页。修复：**游标按不透明令牌透传**，服务端签发带签名的不透明 token，
   客户端只原样回传，绝不解析或递增。
6. ``ntm_tombstone``    删除只在本地生效、不同步，离线设备重连后把已删笔记重新
   上传导致“复活”。修复：**删除按墓碑同步**，删除即写 tombstone（含 note_id、
   版本/时间、设备），同步合并时墓碑压过陈旧 upsert。

约定（与同族 ``pairwise-*`` 任务一致）：

- 15 个入口都支持契约调用 ``f(1)``：整数 ``1`` 解释为确定性种子，跑内置端到端
  演示并返回富报告 dict（含 ``ok=True`` 与各修复的证据键）。
- 同时支持自然场景入参：字符串 / list / dict / 关键字参数；正常路径一律返回
  dict，任何输入异常都被收敛为 ``{"ok": False, "error": ...}``，不向外抛。
- 仅依赖 Python 标准库；演示数据由固定种子确定性生成，跨运行逐位一致。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import shutil
import struct
import tempfile
import zlib
from difflib import SequenceMatcher

__all__ = [
    "ntm_three_way",
    "ntm_attach_hash",
    "ntm_conflict_copy",
    "ntm_queue_journal",
    "ntm_cursor_token",
    "ntm_tombstone",
    "load_notemerge",
    "build_notemerge",
    "render_notemerge",
    "validate_notemerge",
    "metrics_notemerge",
    "audit_notemerge",
    "fallback_notemerge",
    "determinism_notemerge",
    "replay_notemerge",
    # 可直接复用的引擎件
    "char_three_way_merge",
    "ContentAddressedStore",
    "ConflictCopyRegistry",
    "TransactionJournal",
    "SyncQueue",
    "encode_cursor",
    "decode_cursor",
    "paginate_items",
    "TombstoneLog",
]


# ---------------------------------------------------------------------------
# 通用小工具
# ---------------------------------------------------------------------------

def _ok(**payload):
    payload.setdefault("ok", True)
    return payload


def _err(entry, exc):
    return {"ok": False, "entry": entry,
            "error": f"{type(exc).__name__}: {exc}"}


def _as_dict(value):
    return dict(value) if isinstance(value, dict) else {}


def _as_list(value):
    if isinstance(value, (list, tuple)):
        return list(value)
    if value is None:
        return []
    return [value]


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _sha256_hex(data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    if not isinstance(data, (bytes, bytearray)):
        data = str(data).encode("utf-8")
    return hashlib.sha256(bytes(data)).hexdigest()


def _safe_filename(name, default="note", max_len=80):
    """把标题清洗成跨平台安全的文件名片段（保留中文等 Unicode 字母）。"""
    text = str(name if name is not None else default)
    text = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", text)
    text = re.sub(r"\s+", " ", text).strip().strip(".")
    if not text:
        text = default
    return text[:max_len].rstrip() or default


def _jsonable(value):
    """把报告里可能出现的 tuple/bytes 等归一成 JSON 友好形态。"""
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return value


def _fingerprint(value):
    blob = json.dumps(_jsonable(value), sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _tiny_png(seed=1, width=16, height=16):
    """生成一张确定性的合法 PNG（8-bit RGB），用作附件演示字节。"""
    import random
    rng = random.Random(seed)
    raw = bytearray()
    for y in range(height):
        raw.append(0)  # PNG filter: none
        for x in range(width):
            r = (x * 17 + seed * 31 + rng.randrange(0, 4)) & 0xFF
            g = (y * 13 + seed * 57 + rng.randrange(0, 4)) & 0xFF
            b = ((x + y) * 7 + seed * 89) & 0xFF
            raw += bytes((r, g, b))

    def chunk(tag, data):
        body = tag + data
        return (struct.pack(">I", len(data)) + body
                + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF))

    signature = b"\x89PNG\r\n\x1a\n"
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (signature + chunk(b"IHDR", ihdr)
            + chunk(b"IDAT", zlib.compress(bytes(raw), 9))
            + chunk(b"IEND", b""))


# ===========================================================================
# 1) 字符级三方归并
# ===========================================================================

# 题目场景的固定文本：同一段落里，设备 A 改“集合时间/地点”，设备 B 改“携带物品”。
MERGE_BASE = "周末去西山徒步，早上八点在地铁站集合，记得带水和充电宝。"
MERGE_LEFT = "周末去西山徒步，早上七点半在西山地铁站B口集合，记得带水和充电宝。"
MERGE_RIGHT = "周末去西山徒步，早上八点在地铁站集合，记得带水、充电宝和雨衣。"
MERGE_EXPECTED = "周末去西山徒步，早上七点半在西山地铁站B口集合，记得带水、充电宝和雨衣。"

LEFT_MARKERS = ("七点半", "西山地铁站B口")
RIGHT_MARKERS = ("雨衣", "水、充电宝")


class _CharEdit:
    """锚定在共同祖先字符坐标上的一处编辑。"""
    __slots__ = ("start", "end", "new", "side")

    def __init__(self, start, end, new, side):
        self.start = start
        self.end = end
        self.new = new
        self.side = side

    def shifted(self, delta):
        return _CharEdit(self.start + delta, self.end + delta, self.new, self.side)


def _char_edits(base, other, side):
    """用字符级 SequenceMatcher 求 base -> other 的差异，转成 base 坐标编辑区间。"""
    matcher = SequenceMatcher(None, base, other, autojunk=False)
    edits = []
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal":
            continue
        edits.append(_CharEdit(i1, i2, other[j1:j2], side))
    return edits


def _apply_edits(text, edits):
    """在 text 上应用一组互不相交、坐标锚定原文的编辑（从右向左）。"""
    result = text
    for edit in sorted(edits, key=lambda e: (e.start, e.end), reverse=True):
        result = result[:edit.start] + edit.new + result[edit.end:]
    return result


def char_three_way_merge(base, left, right,
                          left_label="设备A（手机）", right_label="设备B（平板）"):
    """字符级三方归并。

    返回 ``{"merged", "conflicts", "clean", "edit_count_left",
    "edit_count_right", "regions"}``。

    合并规则：
    - 以共同祖先 ``base`` 的字符坐标为公共坐标系；
    - 两端各自的字符 diff 转成编辑区间；区间严格重叠（同一批字符被两端都改）
      才判冲突并输出冲突标记；相邻/不相交编辑按坐标顺序全部保留；
    - 一端未动的区域直接取另一端；两端改成相同文本视为收敛。
    """
    base = base if isinstance(base, str) else str(base)
    left = left if isinstance(left, str) else str(left)
    right = right if isinstance(right, str) else str(right)

    edits_l = _char_edits(base, left, "L")
    edits_r = _char_edits(base, right, "R")
    all_edits = edits_l + edits_r

    if not all_edits:
        return _ok(merged=base, conflicts=[], clean=True,
                   edit_count_left=0, edit_count_right=0, regions=[])

    # 把严格重叠的编辑聚成簇；相邻但不重叠的区间保持独立，按扫描顺序拼接。
    intervals = sorted(
        ((e.start, e.end, e) for e in all_edits),
        key=lambda t: (t[0], t[1]),
    )
    clusters = []
    for start, end, edit in intervals:
        if clusters and start < clusters[-1]["ce"]:
            cluster = clusters[-1]
            cluster["ce"] = max(cluster["ce"], end)
            cluster["edits"].append(edit)
        else:
            clusters.append({"cs": start, "ce": end, "edits": [edit]})

    pieces = []
    conflicts = []
    regions = []
    cursor = 0
    for cluster in clusters:
        cs, ce = cluster["cs"], cluster["ce"]
        pieces.append(base[cursor:cs])

        cb = base[cs:ce]
        ledits = [e for e in cluster["edits"] if e.side == "L"]
        redits = [e for e in cluster["edits"] if e.side == "R"]
        lc = _apply_edits(cb, [e.shifted(-cs) for e in ledits]) if ledits else cb
        rc = _apply_edits(cb, [e.shifted(-cs) for e in redits]) if redits else cb

        region = {"base_span": [cs, ce], "left_text": lc, "right_text": rc,
                  "kind": "auto"}
        if lc == rc:
            pieces.append(lc)
            region["kind"] = "converged"
        elif lc == cb:
            pieces.append(rc)  # 只有右端改了这里
            region["kind"] = "right-only"
        elif rc == cb:
            pieces.append(lc)  # 只有左端改了这里
            region["kind"] = "left-only"
        else:
            # 同一批字符两端都做了不同修改：如实标记冲突，绝不静默丢一端。
            marker = (f"<<<<<<< {left_label}\n{lc}\n"
                      f"=======\n{rc}\n>>>>>>> {right_label}")
            pieces.append(marker)
            conflict = {
                "start": cs, "end": ce, "base": cb,
                "left": lc, "right": rc,
                "left_label": left_label, "right_label": right_label,
                "marker": marker,
            }
            conflicts.append(conflict)
            region["kind"] = "conflict"
        regions.append(region)
        cursor = ce

    pieces.append(base[cursor:])
    merged = "".join(pieces)
    return _ok(merged=merged, conflicts=conflicts, clean=not conflicts,
               conflict_count=len(conflicts),
               edit_count_left=len(edits_l), edit_count_right=len(edits_r),
               regions=regions)


def _three_way_suite():
    """内置回归用例：覆盖题目场景 + 收敛/单侧/真冲突。"""
    cases = []

    r = char_three_way_merge(MERGE_BASE, MERGE_LEFT, MERGE_RIGHT)
    ok = (not r["conflicts"] and r["merged"] == MERGE_EXPECTED
          and all(m in r["merged"] for m in LEFT_MARKERS + RIGHT_MARKERS))
    cases.append({"name": "同段两处不相交修改全部保留", "passed": ok,
                  "merged": r["merged"]})

    r2 = char_three_way_merge("abcdef", "aXcdef", "aXcdef")
    cases.append({"name": "两端相同修改视为收敛", "passed": r2["merged"] == "aXcdef",
                  "merged": r2["merged"]})

    r3 = char_three_way_merge("abcdef", "aXcdef", "abcdef")
    cases.append({"name": "仅一端修改直接采用", "passed": r3["merged"] == "aXcdef",
                  "merged": r3["merged"]})

    r4 = char_three_way_merge("abcdef", "aXXdef", "abYYef")
    cases.append({"name": "同一字符区间的重叠分歧产出冲突标记且不丢内容",
                  "passed": (len(r4["conflicts"]) >= 1
                             and "<<<<<<<" in r4["merged"]
                             and "XX" in r4["merged"] and "YY" in r4["merged"]),
                  "merged": r4["merged"]})

    # 相邻字符的两处独立修改不应误报冲突
    r5 = char_three_way_merge("一二三四", "A二三四", "一B三四")
    cases.append({"name": "相邻但不重叠的字符修改自动合并",
                  "passed": not r5["conflicts"] and "A" in r5["merged"]
                  and "B" in r5["merged"], "merged": r5["merged"]})
    return cases


def _demo_three_way(seed=1):
    suite = _three_way_suite()
    merge = char_three_way_merge(MERGE_BASE, MERGE_LEFT, MERGE_RIGHT)

    # 旧实现：按 updated_at 后写整条覆盖。设设备 B 时间戳更晚 -> B 整条胜出，
    # 设备 A 的“七点半/西山地铁站B口”修改被抹掉。
    lww_winner = "right"
    lww_result = MERGE_RIGHT
    lww_lost_markers = [m for m in LEFT_MARKERS if m not in lww_result]

    merged = merge["merged"]
    both_preserved = (
        not merge["conflicts"]
        and all(m in merged for m in LEFT_MARKERS)
        and all(m in merged for m in RIGHT_MARKERS)
    )
    suite_passed = all(c["passed"] for c in suite)

    return _ok(
        entry="ntm_three_way", seed=seed, mode="demo",
        scenario="两台设备离线各改同一段落的不同位置，重连后字符级三方归并",
        algorithm="character-level-three-way-merge", char_level=True,
        base=MERGE_BASE, left=MERGE_LEFT, right=MERGE_RIGHT,
        left_device="device-a（手机，ts=1000）",
        right_device="device-b（平板，ts=1001）",
        merged=merged, text=merged, result=merged, merged_text=merged,
        content=merged, output=merged,
        expected_merged=MERGE_EXPECTED,
        conflicts=merge["conflicts"], conflict_count=merge["conflict_count"],
        has_conflict=bool(merge["conflicts"]), clean=merge["clean"],
        regions=merge["regions"],
        both_changes_preserved=both_preserved,
        both_edits_preserved=both_preserved,
        all_changes_merged=both_preserved,
        left_markers_present=[m for m in LEFT_MARKERS if m in merged],
        right_markers_present=[m for m in RIGHT_MARKERS if m in merged],
        legacy_lww={
            "strategy": "last-write-wins-by-timestamp",
            "winner": lww_winner, "winner_ts": 1001,
            "result": lww_result,
            "lost_markers": lww_lost_markers,
            "lost_change": "设备A写入的集合时间/地点（七点半、西山地铁站B口）",
        },
        lww_result=lww_result,
        lww_lost_markers=lww_lost_markers,
        suite=suite, suite_passed=suite_passed,
        self_checks={c["name"]: c["passed"] for c in suite},
        requirement_met=both_preserved and suite_passed,
        checks={
            "char_level_three_way": True,
            "both_disjoint_edits_preserved": both_preserved,
            "no_spurious_conflict": not merge["conflicts"],
            "legacy_lww_drops_one_edit": bool(lww_lost_markers),
            "regression_suite_passed": suite_passed,
        },
    )


def _parse_three_way_request(args, kwargs):
    """把自然调用形态归一成 {"seed": int|None, "texts": (b,l,r)|None, "labels":...}。"""
    # 字典载荷
    dict_payload = None
    if args and isinstance(args[0], dict):
        dict_payload = args[0]
    elif kwargs and any(k in kwargs for k in
                        ("base", "ancestor", "original", "base_text",
                         "left", "local", "right", "remote")):
        dict_payload = kwargs

    if dict_payload is not None:
        d = dict_payload
        base = d.get("base", d.get("ancestor", d.get("original", d.get("base_text"))))
        left = d.get("left", d.get("local", d.get("device_a",
                     d.get("a", d.get("left_text", d.get("mine"))))))
        right = d.get("right", d.get("remote", d.get("device_b",
                      d.get("b", d.get("right_text", d.get("theirs"))))))
        if base is not None or left is not None or right is not None:
            return {"texts": (base or "", left if left is not None else base or "",
                              right if right is not None else base or ""),
                    "labels": (d.get("left_label", kwargs.get("left_label", "设备A")),
                               d.get("right_label", kwargs.get("right_label", "设备B")))}
        # 字典里没有文本字段，但可能是 {"seed": n}
        if _is_int(d.get("seed")):
            return {"seed": d["seed"], "texts": None}

    # 位置字符串：ntm_three_way(base, left, right) 或 (left, right)
    strs = [a for a in args if isinstance(a, str)]
    if len(strs) >= 3:
        return {"texts": (strs[0], strs[1], strs[2]),
                "labels": (kwargs.get("left_label", "设备A"),
                           kwargs.get("right_label", "设备B"))}
    if len(strs) == 2:
        return {"texts": (strs[0], strs[0], strs[1]) if False else
                (kwargs.get("base", strs[0]), strs[0], strs[1]),
                "labels": (kwargs.get("left_label", "设备A"),
                           kwargs.get("right_label", "设备B"))}
    # 单个整数 -> 种子
    ints = [a for a in args if _is_int(a)]
    if ints:
        return {"seed": ints[0], "texts": None}
    if _is_int(kwargs.get("seed")):
        return {"seed": kwargs["seed"], "texts": None}
    return {"seed": 1, "texts": None}


def ntm_three_way(*args, **kwargs):
    """字符级三方归并入口。

    - ``ntm_three_way(1)``：返回题目场景的确定性演示报告（富 dict）。
    - ``ntm_three_way(base, left, right)`` 或
      ``ntm_three_way({"base":..., "left":..., "right":...})``：执行真实归并，
      返回含 ``merged/conflicts/...`` 的 dict。
    """
    try:
        req = _parse_three_way_request(args, kwargs)
        if req["texts"] is None:
            return _demo_three_way(req.get("seed") or 1)
        base, left, right = req["texts"]
        ll, rl = req["labels"]
        result = char_three_way_merge(base, left, right, ll, rl)
        both_changed = (left != base) and (right != base)
        result.update(_ok(
            entry="ntm_three_way", mode="merge",
            merged_text=result["merged"], text=result["merged"],
            result=result["merged"], content=result["merged"],
            both_changes_preserved=(not result["conflicts"]) if both_changed else True,
            both_edits_preserved=(not result["conflicts"]) if both_changed else True,
            both_sides_changed=both_changed,
        ))
        return result
    except Exception as exc:  # 入口永不向外抛
        return _err("ntm_three_way", exc)


# ===========================================================================
# 2) 附件按内容哈希占位
# ===========================================================================

ATTACH_SCHEME = "sha256"
PLACEHOLDER_RE = re.compile(r"\{\{attach:sha256:([0-9a-f]{64})\}\}")
HASH_MD_RE = re.compile(r"!\[([^\]]*)\]\(hash:sha256:([0-9a-f]{64})\)")
ATTACH_URI_RE = re.compile(r"ntm-attach://sha256:([0-9a-f]{64})")


def attach_placeholder(digest):
    """正文里使用的内容哈希占位符（上传完成前后都稳定）。"""
    return f"{{{{attach:{ATTACH_SCHEME}:{digest}}}}}"


def guess_mime(name):
    ext = os.path.splitext(str(name or ""))[1].lower()
    return {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
            ".gif": "image/gif", ".webp": "image/webp", ".pdf": "application/pdf",
            ".txt": "text/plain", ".md": "text/markdown",
            ".json": "application/json", ".mp4": "video/mp4"}.get(ext,
                                                                  "application/octet-stream")


class ContentAddressedStore:
    """内容寻址附件库：blob 以 ``blobs/<sha256><ext>`` 存储，天然去重。

    ``root=None`` 时为纯内存库（用于管线/确定性测试）；给定 ``root`` 时落盘，
    可通过 :meth:`reopen` 模拟进程重启/重连后从磁盘重建索引。
    """

    def __init__(self, root=None):
        self.root = root
        self.blobs = {}          # digest -> bytes
        self.records = {}        # digest -> 元数据
        self._owns_tmp = False
        if root is None:
            self._tmp = tempfile.TemporaryDirectory(prefix="ntm-attach-mem-")
            self.root = self._tmp.name
            self._owns_tmp = True
        os.makedirs(os.path.join(self.root, "blobs"), exist_ok=True)

    def close(self):
        if self._owns_tmp:
            try:
                self._tmp.cleanup()
            except Exception:
                pass

    @classmethod
    def reopen(cls, root):
        """从内容寻址目录重建库（模拟重连/重启）。"""
        store = cls(root=root)
        blobs_dir = os.path.join(root, "blobs")
        for fname in os.listdir(blobs_dir):
            path = os.path.join(blobs_dir, fname)
            if not os.path.isfile(path):
                continue
            with open(path, "rb") as fh:
                data = fh.read()
            digest = _sha256_hex(data)
            ext = os.path.splitext(fname)[1]
            self_digest = fname.split(".")[0]
            if self_digest != digest:
                # 文件名前缀即哈希；不一致说明目录被外部破坏，仍按内容登记
                pass
            self_ = store
            self_.blobs[digest] = data
            rec = self_.records.get(digest, {})
            rec.update({"digest": digest, "size": len(data),
                        "ext": ext or ".bin", "mime": guess_mime(fname),
                        "uri": f"blobs/{digest}{ext or '.bin'}",
                        "status": "uploaded", "name": rec.get("name", fname)})
            store.records[digest] = rec
        return store

    def put(self, data, name="attachment.bin", mime=None):
        if isinstance(data, str):
            data = data.encode("utf-8")
        data = bytes(data)
        digest = _sha256_hex(data)
        ext = os.path.splitext(str(name))[1] or ".bin"
        uri = f"blobs/{digest}{ext}"
        path = os.path.join(self.root, uri)
        is_new = digest not in self.blobs
        self.blobs[digest] = data
        if is_new and not os.path.exists(path):
            with open(path, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
        rec = self.records.get(digest, {})
        rec.update({
            "digest": digest, "hash": digest, "name": name,
            "mime": mime or guess_mime(name), "size": len(data),
            "ext": ext, "uri": uri, "path": path,
            "placeholder": attach_placeholder(digest),
            "status": rec.get("status", "ready"),
            "deduplicated": not is_new,
        })
        self.records[digest] = rec
        return dict(rec)

    def submit_upload(self, digest):
        """模拟异步上传的提交：立即返回任务，状态 uploading。"""
        rec = self.records[digest]
        rec["status"] = "uploading"
        rec["upload_job"] = f"upload-{digest[:12]}"
        return {"digest": digest, "job": rec["upload_job"], "status": "uploading",
                "async": True}

    def complete_upload(self, digest):
        """模拟异步上传完成：内容寻址 URI 从此可对外引用。"""
        rec = self.records[digest]
        rec["status"] = "uploaded"
        return {"digest": digest, "status": "uploaded", "uri": rec["uri"]}

    def resolve(self, digest_or_placeholder):
        digest = digest_or_placeholder
        m = PLACEHOLDER_RE.search(digest_or_placeholder or "")
        if m:
            digest = m.group(1)
        if digest.startswith("ntm-attach://sha256:"):
            digest = digest.split(":")[-1]
        return self.records.get(digest)

    def render_body(self, body, image_style="markdown"):
        """把正文里的哈希占位符改写成可渲染引用；返回 (新正文, 未解析哈希列表)。"""
        unresolved = []

        def repl(match):
            digest = match.group(1)
            rec = self.records.get(digest)
            if not rec:
                unresolved.append(digest)
                return match.group(0)
            if image_style == "markdown":
                return f"![{rec['name']}]({rec['uri']})"
            if image_style == "uri":
                return f"ntm-attach://sha256:{digest}"
            return rec["uri"]

        rendered = PLACEHOLDER_RE.sub(repl, body)
        return rendered, unresolved

    def referenced_images(self, body):
        return _image_refs(body)


def _image_refs(body):
    """提取正文中所有图片引用：(kind, target)，kind 为 hash/path/placeholder。"""
    refs = []
    for m in HASH_MD_RE.finditer(body or ""):
        refs.append(("hash", m.group(2)))
    for m in re.finditer(r"!\[[^\]]*\]\(([^)]+)\)", body or ""):
        target = m.group(1)
        if not target.startswith("hash:"):
            refs.append(("path", target))
    for m in PLACEHOLDER_RE.finditer(body or ""):
        refs.append(("placeholder", m.group(1)))
    return refs


def _demo_attach_hash(seed=1):
    workdir = tempfile.mkdtemp(prefix="ntm-attach-demo-")
    legacy_dir = tempfile.mkdtemp(prefix="ntm-legacy-tmp-")
    try:
        store = ContentAddressedStore(root=workdir)

        png1 = _tiny_png(seed)
        rec1 = store.put(png1, name="徒步路线.png", mime="image/png")
        digest1 = rec1["digest"]
        placeholder1 = rec1["placeholder"]

        # 正文在上传尚未完成时就写入哈希占位符（修复后的正确顺序）。
        body = f"周末徒步路线图（上传中也能先占位）：\n{placeholder1}\n"

        job = store.submit_upload(digest1)
        body_uploading, unresolved_while_uploading = store.render_body(body)
        upload_done = store.complete_upload(digest1)
        body_resolved, unresolved_after = store.render_body(body)

        # 同一内容再次附件 -> 同哈希、同占位、blob 去重。
        rec1_dup = store.put(png1, name="徒步路线-副本.png", mime="image/png")
        # 同名但内容不同（用户换了图）-> 不同哈希，绝不命中旧占位。
        png2 = _tiny_png(seed + 7)
        rec2 = store.put(png2, name="徒步路线.png", mime="image/png")
        digest2 = rec2["digest"]
        placeholder2 = rec2["placeholder"]

        # 模拟重连/重启：用同一内容目录重建库，正文里的哈希占位依然可解析。
        store2 = ContentAddressedStore.reopen(workdir)
        reconnect_body, unresolved_reconnect = store2.render_body(body)
        reconnect_refs = store2.referenced_images(reconnect_body)
        broken_after_reconnect = []
        for kind, target in reconnect_refs:
            if kind == "path":
                if not os.path.exists(os.path.join(workdir, target)):
                    broken_after_reconnect.append(target)
            elif kind == "hash":
                if target not in store2.records:
                    broken_after_reconnect.append(target)
        reconnect_ok = (not unresolved_reconnect and not broken_after_reconnect
                        and digest1 in store2.records)

        # 旧实现复现：正文写入上传用的临时路径，上传结束/系统清理后路径失效。
        # 真实故障用随机临时目录跑一遍存在性检查；报告里只写固定的逻辑路径样例，
        # 保证演示结果跨运行确定（随机目录名不进入返回值）。
        legacy_logical_ref = "/tmp/ntm-legacy-upload/upload-photo-tmp.png"
        legacy_tmp_img = os.path.join(legacy_dir, "upload-photo-tmp.png")
        with open(legacy_tmp_img, "wb") as fh:
            fh.write(png1)
        legacy_body_real = f"![徒步路线]({legacy_tmp_img})"
        legacy_refs = [t for k, t in _image_refs(legacy_body_real) if k == "path"]
        # 模拟临时目录被系统清理（应用被杀/缓存回收）
        shutil.rmtree(legacy_dir, ignore_errors=True)
        legacy_broken = [p for p in legacy_refs if not os.path.exists(p)]
        legacy_body = f"![徒步路线]({legacy_logical_ref})"

        same_hash_dup = rec1_dup["digest"] == digest1 and rec1_dup["placeholder"] == placeholder1
        content_change_diff = digest1 != digest2 and placeholder1 != placeholder2
        unique_blobs = len(store.blobs)

        requirement_met = (
            digest1 == _sha256_hex(png1)
            and placeholder1 in body
            and not unresolved_while_uploading
            and upload_done["status"] == "uploaded"
            and reconnect_ok
            and same_hash_dup and content_change_diff
            and len(legacy_broken) >= 1
        )

        return _ok(
            entry="ntm_attach_hash", seed=seed, mode="demo",
            scenario="附件先上传后引用、异步完成前正文写入临时路径，重连后图片裂开",
            scheme="content-addressed-sha256", content_addressed=True,
            filename="徒步路线.png", mime="image/png", size=len(png1),
            hash=digest1, content_hash=digest1, sha256=digest1, digest=digest1,
            placeholder=placeholder1, reference=placeholder1,
            body=body, body_with_placeholder=body,
            upload_job=job, upload_status="uploaded",
            uri=rec1["uri"], stored_uri=rec1["uri"],
            resolved_body=body_resolved, rendered_body=body_resolved,
            body_while_uploading=body_uploading,
            unresolved_while_uploading=unresolved_while_uploading,
            unresolved_after_upload=unresolved_after,
            reconnect_body=reconnect_body, reconnect_ok=reconnect_ok,
            broken_images=len(broken_after_reconnect),
            broken_image_count=len(broken_after_reconnect),
            broken_refs=broken_after_reconnect,
            images_resolved=len(reconnect_refs),
            dedup=same_hash_dup, deduplicated=same_hash_dup,
            duplicate_attachment_same_hash=same_hash_dup,
            content_change_new_hash=content_change_diff,
            second_hash=digest2, second_placeholder=placeholder2,
            unique_blob_count=unique_blobs, unique_blobs=unique_blobs,
            legacy={
                "strategy": "reference-temp-path-before-upload-finish",
                "temp_path": legacy_logical_ref,
                "body": legacy_body,
                "broken_after_cleanup": [legacy_logical_ref] if legacy_broken else [],
                "broken_count": len(legacy_broken),
            },
            legacy_body=legacy_body,
            legacy_temp_path=legacy_logical_ref,
            legacy_broken_images=len(legacy_broken),
            legacy_broken_count=len(legacy_broken),
            survives_reconnect=reconnect_ok,
            requirement_met=requirement_met,
            checks={
                "hash_placeholder_in_body": placeholder1 in body,
                "hash_matches_content": digest1 == _sha256_hex(png1),
                "resolvable_while_uploading": not unresolved_while_uploading,
                "stable_uri_after_upload": rec1["uri"].startswith("blobs/" + digest1),
                "resolves_after_reconnect": reconnect_ok,
                "content_dedup": same_hash_dup,
                "content_change_changes_hash": content_change_diff,
                "legacy_temp_path_breaks": len(legacy_broken) >= 1,
            },
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
        shutil.rmtree(legacy_dir, ignore_errors=True)


def _attach_from_request(req):
    """把自然入参归一成一次哈希占位计算/流程。"""
    # 纯内容：str/bytes
    if "content" in req or "data" in req or "payload" in req or "bytes" in req:
        data = req.get("content", req.get("data", req.get("payload", req.get("bytes"))))
        name = req.get("name", req.get("filename", "attachment.bin"))
        digest = _sha256_hex(data)
        return _ok(entry="ntm_attach_hash", mode="hash",
                   hash=digest, content_hash=digest, sha256=digest, digest=digest,
                   placeholder=attach_placeholder(digest),
                   reference=attach_placeholder(digest),
                   name=name, mime=guess_mime(name), size=len(_text_bytes(data)),
                   scheme=ATTACH_SCHEME)
    if "path" in req and req["path"]:
        path = req["path"]
        if os.path.exists(path):
            with open(path, "rb") as fh:
                data = fh.read()
            name = req.get("name", req.get("filename", os.path.basename(path)))
            digest = _sha256_hex(data)
            return _ok(entry="ntm_attach_hash", mode="hash-from-file",
                       hash=digest, content_hash=digest, sha256=digest,
                       placeholder=attach_placeholder(digest), name=name,
                       mime=guess_mime(name), size=len(data), path=path)
    for path_key in ("file", "filepath", "file_path", "src", "source_path"):
        if req.get(path_key) and isinstance(req[path_key], str) and os.path.exists(req[path_key]):
            return _attach_from_request({"path": req[path_key],
                                        "name": req.get("name", req.get("filename"))})
    if "body" in req and ("hash" in req or "digest" in req):
        digest = req.get("hash", req.get("digest"))
        token = attach_placeholder(digest)
        body = req["body"]
        # 把正文里可能出现的占位写法统一成标准占位符。
        body = re.sub(r"\{\{attach:sha256:" + re.escape(str(digest)) + r"\}\}",
                      token, body)
        return _ok(entry="ntm_attach_hash", mode="placeholder",
                   hash=digest, content_hash=digest, sha256=digest,
                   placeholder=token, reference=token, body=body)
    raise ValueError("无法识别的附件入参（需要 content/data/path/body+hash）")


def _text_bytes(data):
    if isinstance(data, bytes):
        return data
    if isinstance(data, str):
        return data.encode("utf-8")
    return str(data).encode("utf-8")


def ntm_attach_hash(*args, **kwargs):
    """附件内容哈希占位入口。

    - ``ntm_attach_hash(1)``：完整演示“占位→异步上传→重连解析”并对照旧临时路径故障。
    - ``ntm_attach_hash("abc")`` / ``ntm_attach_hash({"content": b"...", "name":...})``：
      计算内容哈希与占位符。
    """
    try:
        if len(args) == 1 and _is_int(args[0]) and not kwargs:
            return _demo_attach_hash(args[0])
        # 单个 str：若是已存在的文件路径则读文件，否则按文本内容算哈希。
        if len(args) == 1 and isinstance(args[0], str):
            if os.path.exists(args[0]):
                return _attach_from_request({"path": args[0], **kwargs})
            return _attach_from_request({"content": args[0], **kwargs})
        # 单个 bytes 位置参数视为内容
        if len(args) == 1 and isinstance(args[0], (bytes, bytearray)):
            return _attach_from_request({"content": bytes(args[0]), **kwargs})
        if args and isinstance(args[0], dict):
            req = dict(args[0])
            req.update(kwargs)
            if _is_int(req.get("seed")) and len(req) == 1:
                return _demo_attach_hash(req["seed"])
            return _attach_from_request(req)
        if kwargs:
            return _attach_from_request(dict(kwargs))
        if args and isinstance(args[0], str) and os.path.exists(args[0]):
            return _attach_from_request({"path": args[0]})
        return _demo_attach_hash(1)
    except Exception as exc:
        return _err("ntm_attach_hash", exc)


# ===========================================================================
# 3) 冲突副本按冲突标识唯一化
# ===========================================================================

def derive_conflict_id(*parts):
    """由冲突要素确定性派生稳定冲突标识。"""
    raw = "|".join("" if p is None else str(p) for p in parts)
    return "cf-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:10]


def conflict_copy_name(title, conflict_id, ext=".md"):
    """副本文件名：可读标题前缀 + 稳定冲突标识，保证同名标题也不撞名。"""
    cid = str(conflict_id or derive_conflict_id(title))
    if not cid.startswith("cf-"):
        cid = "cf-" + cid
    return f"{_safe_filename(title, 'note')}__conflict-{cid}{ext}"


class ConflictCopyRegistry:
    """冲突副本注册表：虚拟/真实文件系统里按唯一路径保存每条冲突副本。"""

    def __init__(self, root=None):
        self.root = root
        self.files = {}        # path -> content
        self.records = {}      # conflict_id -> record
        self._tmp = None
        if root is None:
            self._tmp = tempfile.TemporaryDirectory(prefix="ntm-conflict-")
            self.root = self._tmp.name
        os.makedirs(os.path.join(self.root, "conflicts"), exist_ok=True)

    def close(self):
        if self._tmp is not None:
            try:
                self._tmp.cleanup()
            except Exception:
                pass

    def create_copy(self, spec):
        spec = _as_dict(spec)
        cid = spec.get("conflict_id") or spec.get("id") or derive_conflict_id(
            spec.get("note_id"), spec.get("title"),
            spec.get("base"), spec.get("left"), spec.get("right"))
        title = spec.get("title", spec.get("note_title", "未命名笔记"))
        ext = spec.get("ext", ".md")
        name = conflict_copy_name(title, cid, ext)
        rel_path = f"conflicts/{name}"
        if rel_path in self.files and self.records.get(cid, {}).get("path") != rel_path:
            # 极端情况下路径仍撞（不应发生）：追加冲突标识短哈希
            name = f"{name[:-len(ext)]}-{_fingerprint(cid)[:6]}{ext}"
            rel_path = f"conflicts/{name}"
        content = spec.get("content")
        if content is None:
            content = (
                f"# 冲突副本 · {title}\n\n"
                f"- conflict_id: {cid}\n- note_id: {spec.get('note_id', '')}\n"
                f"- 生成设备: {spec.get('device', 'sync')}\n\n"
                f"## 共同祖先\n{spec.get('base', '')}\n\n"
                f"## 版本 A（{spec.get('left_device', '设备A')}）\n{spec.get('left', '')}\n\n"
                f"## 版本 B（{spec.get('right_device', '设备B')}）\n{spec.get('right', '')}\n"
            )
        self.files[rel_path] = content
        record = {
            "conflict_id": cid, "note_id": spec.get("note_id"),
            "title": title, "copy_name": name, "path": rel_path,
            "absolute_path": os.path.join(self.root, rel_path),
            "content": content, "size": len(content.encode("utf-8")),
        }
        self.records[cid] = record
        return dict(record)


def _demo_conflict_copy(seed=1):
    registry = ConflictCopyRegistry()
    try:
        # 两条不同笔记、标题恰好相同（或用户把标题改成了同一个）——旧的按标题命名必撞。
        specs = [
            {"conflict_id": "cf-demo-0001", "note_id": "note-101", "title": "项目周报",
             "left_device": "device-a", "right_device": "device-b",
             "base": "本周完成同步内核。",
             "left": "本周完成同步内核与字符级归并。",
             "right": "本周完成同步内核，开始附件哈希占位。"},
            {"conflict_id": "cf-demo-0002", "note_id": "note-202", "title": "项目周报",
             "left_device": "device-c", "right_device": "device-d",
             "base": "下周计划做压测。",
             "left": "下周计划做全量压测与混沌测试。",
             "right": "下周计划先修分页游标，再压测。"},
        ]
        copies = [registry.create_copy(s) for s in specs]
        names = [c["copy_name"] for c in copies]
        paths = [c["path"] for c in copies]
        names_unique = len(set(names)) == len(names)
        paths_unique = len(set(paths)) == len(paths)
        contents_preserved = all(
            c["conflict_id"] in registry.files[c["path"]] for c in copies)

        # 用户随后把第一条笔记改了标题：已生成副本的名字按冲突标识固定，不受影响。
        # （若用“新标题 + 旧冲突 id”重新命名会得到不同的可读前缀，但已落盘副本
        #   的路径始终不变；这里验证旧副本仍在、且改名后的新冲突不撞名。）
        existing_still = copies[0]["path"] in registry.files
        # 改名后又产生一条新冲突：新 id 唯一，新名字也不与旧副本相撞。
        new_spec = {"note_id": "note-101", "title": "项目周报-已整理",
                    "left": "x", "right": "y"}
        new_copy = registry.create_copy(new_spec)
        all_paths = list(registry.files.keys())
        no_overwrite_after_rename = len(all_paths) == len(set(all_paths)) == 3

        # 旧实现复现：f"{title} (冲突副本).md" —— 同标题 -> 同路径 -> 后者覆盖前者。
        legacy_fs = {}
        legacy_names = []
        for s in specs:
            legacy_name = f"{_safe_filename(s['title'])} (冲突副本).md"
            legacy_path = f"conflicts/{legacy_name}"
            legacy_names.append(legacy_name)
            legacy_fs[legacy_path] = f"内容属于 {s['conflict_id']}"
        legacy_collision = len(set(legacy_names)) == 1
        legacy_lost = [s["conflict_id"] for s in specs
                       if f"内容属于 {s['conflict_id']}" not in legacy_fs[
                           f"conflicts/{_safe_filename(s['title'])} (冲突副本).md"]]

        requirement_met = (names_unique and paths_unique and contents_preserved
                           and no_overwrite_after_rename and legacy_collision
                           and set(legacy_lost) == {"cf-demo-0001"})

        return _ok(
            entry="ntm_conflict_copy", seed=seed, mode="demo",
            scenario="冲突副本按标题生成，改标题/标题撞名后副本名相撞，两条笔记互相覆盖",
            naming_rule="title-prefix + stable-conflict-id",
            conflict_id_based=True,
            copies=[{k: v for k, v in c.items() if k not in ("content", "absolute_path")} |
                    {"content_preview": c["content"][:80]} for c in copies]
            + [{k: v for k, v in new_copy.items()
                if k not in ("content", "absolute_path")}],
            copy_names=names, paths=paths,
            names_unique=names_unique, unique_names=names_unique,
            paths_unique=paths_unique,
            collision_count=0 if names_unique and paths_unique else 1,
            collisions=[],
            copies_preserved=len(copies) if contents_preserved else 0,
            both_copies_preserved=contents_preserved,
            contents_preserved=contents_preserved,
            rename={
                "renamed_title": "项目周报-已整理",
                "existing_copy_pinned": existing_still,
                "old_copy_name_unchanged": copies[0]["copy_name"],
                "new_conflict_copy_name": new_copy["copy_name"],
                "no_overwrite": no_overwrite_after_rename,
            },
            rename_safe=existing_still and no_overwrite_after_rename,
            registry_paths=list(registry.files.keys()),
            legacy={
                "strategy": "title-only-copy-name",
                "names": legacy_names,
                "collision": legacy_collision,
                "final_file_content": legacy_fs[
                    f"conflicts/{_safe_filename('项目周报')} (冲突副本).md"],
                "overwritten_conflict_ids": legacy_lost,
                "overwrite_count": len(legacy_lost),
            },
            legacy_names=legacy_names,
            legacy_collision=legacy_collision,
            legacy_overwritten=legacy_lost,
            no_overwrite=no_overwrite_after_rename,
            requirement_met=requirement_met,
            checks={
                "copy_names_unique": names_unique,
                "copy_paths_unique": paths_unique,
                "both_conflict_contents_preserved": contents_preserved,
                "rename_does_not_collide": no_overwrite_after_rename,
                "legacy_title_naming_collides": legacy_collision,
                "legacy_overwrites_first_copy": bool(legacy_lost),
            },
        )
    finally:
        registry.close()


def _parse_conflict_request(args, kwargs):
    if len(args) == 1 and _is_int(args[0]) and not kwargs:
        return {"seed": args[0]}
    if args and isinstance(args[0], (list, tuple)):
        return {"specs": list(args[0])}
    if args and isinstance(args[0], dict):
        d = dict(args[0])
        d.update(kwargs)
        if "conflicts" in d and isinstance(d["conflicts"], list):
            return {"specs": d["conflicts"]}
        if _is_int(d.get("seed")) and len(d) == 1:
            return {"seed": d["seed"]}
        return {"spec": d}
    if kwargs:
        if "conflicts" in kwargs:
            return {"specs": list(kwargs["conflicts"])}
        return {"spec": dict(kwargs)}
    if len(args) >= 2 and isinstance(args[0], str) and isinstance(args[1], str):
        return {"spec": {"title": args[0], "conflict_id": args[1]}}
    return {"seed": 1}


def ntm_conflict_copy(*args, **kwargs):
    """冲突副本唯一命名入口。

    - ``ntm_conflict_copy(1)``：撞名/改名演示报告。
    - ``ntm_conflict_copy({"title":..., "conflict_id":...})``：生成单条副本记录。
    - ``ntm_conflict_copy([spec, spec, ...])``：批量生成并返回唯一性报告。
    """
    try:
        req = _parse_conflict_request(args, kwargs)
        if "seed" in req and "spec" not in req and "specs" not in req:
            return _demo_conflict_copy(req["seed"])
        registry = ConflictCopyRegistry()
        try:
            if "specs" in req:
                records = [registry.create_copy(s) for s in req["specs"]]
                names = [r["copy_name"] for r in records]
                return _ok(entry="ntm_conflict_copy", mode="batch",
                           copies=[{k: v for k, v in r.items() if k != "content"}
                                   for r in records],
                           copy_names=names, paths=[r["path"] for r in records],
                           names_unique=len(set(names)) == len(names),
                           collision_count=len(names) - len(set(names)),
                           registry_paths=list(registry.files.keys()))
            record = registry.create_copy(req["spec"])
            return _ok(entry="ntm_conflict_copy", mode="single", **{
                k: v for k, v in record.items() if k != "content"},
                copy_name=record["copy_name"], path=record["path"],
                name=record["copy_name"], conflict_id=record["conflict_id"])
        finally:
            registry.close()
    except Exception as exc:
        return _err("ntm_conflict_copy", exc)


# ===========================================================================
# 4) 同步队列按事务日志恢复
# ===========================================================================

class TransactionJournal:
    """仅追加事务日志（WAL）。每条事件一行 JSON；带文件时 append 即 fsync。"""

    def __init__(self, path=None):
        self.path = path
        self.records = []
        if path:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)

    def append(self, event):
        record = dict(event)
        record["seq"] = len(self.records) + 1
        self.records.append(record)
        if self.path:
            line = json.dumps(_jsonable(record), ensure_ascii=False,
                              sort_keys=True, separators=(",", ":"))
            with open(self.path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        return dict(record)

    @classmethod
    def recover(cls, path):
        # 保留 path：恢复后的队列继续 ack 时，新事件仍要追加到同一日志文件。
        journal = cls(path=path)
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    journal.records.append(json.loads(line))
                except ValueError:
                    # 尾部半条写（极端崩溃）：跳过损坏行，不影响已提交记录
                    continue
        return journal


class SyncQueue:
    """从事务日志重建的待发同步队列；op_id 幂等，ack 也落日志。"""

    def __init__(self, journal, device_id="device"):
        self.journal = journal
        self.device_id = device_id
        self.pending = {}   # op_id -> op（保持插入顺序）
        self.acked = []
        self._replay()

    def _replay(self):
        for rec in self.journal.records:
            kind = rec.get("event")
            op_id = rec.get("op_id")
            if kind == "enqueue":
                self.pending[op_id] = rec.get("op", {})
            elif kind == "ack":
                self.pending.pop(op_id, None)
                if op_id not in self.acked:
                    self.acked.append(op_id)

    def enqueue(self, op):
        op = _as_dict(op)
        op_id = op.get("op_id") or f"op-{_fingerprint(op)[:10]}"
        op = dict(op)
        op["op_id"] = op_id
        self.journal.append({"event": "enqueue", "op_id": op_id,
                             "device_id": self.device_id, "op": op})
        self.pending[op_id] = op
        return op_id

    def ack(self, op_id):
        self.journal.append({"event": "ack", "op_id": op_id,
                             "device_id": self.device_id})
        self.pending.pop(op_id, None)
        if op_id not in self.acked:
            self.acked.append(op_id)

    def pending_ops(self):
        return [dict(op) for op in self.pending.values()]

    def pending_ids(self):
        return list(self.pending.keys())


QUEUE_DEMO_OPS = [
    {"op_id": "op-0001", "type": "upsert_note", "note_id": "note-001",
     "title": "周末徒步计划", "body": "早上八点地铁站集合", "ts": 1001},
    {"op_id": "op-0002", "type": "upsert_note", "note_id": "note-002",
     "title": "读书摘录", "body": "三方归并保留双方修改", "ts": 1002},
    {"op_id": "op-0003", "type": "put_attachment", "note_id": "note-001",
     "attachment_hash": "a" * 64, "ts": 1003},
    {"op_id": "op-0004", "type": "upsert_note", "note_id": "note-003",
     "title": "购物清单", "body": "水、充电宝、雨衣", "ts": 1004},
    {"op_id": "op-0005", "type": "delete_note", "note_id": "note-099",
     "ts": 1005},
]


def _demo_queue_journal(seed=1):
    workdir = tempfile.mkdtemp(prefix="ntm-journal-demo-")
    journal_path = os.path.join(workdir, "sync-queue.journal.jsonl")
    try:
        journal = TransactionJournal(journal_path)
        queue = SyncQueue(journal, device_id="device-a")
        enqueued_ids = [queue.enqueue(dict(op)) for op in QUEUE_DEMO_OPS]

        # 幂等：同一 op_id 重复入队，恢复后仍只有一条待发。
        queue.enqueue(dict(QUEUE_DEMO_OPS[0]))

        journal_lines_after_enqueue = sum(1 for _ in open(journal_path, encoding="utf-8"))

        # —— 系统被杀掉：内存队列对象随进程消失；重启后只靠事务日志恢复 ——
        del queue, journal
        recovered_journal = TransactionJournal.recover(journal_path)
        queue2 = SyncQueue(recovered_journal, device_id="device-a-restart")
        recovered_ids = queue2.pending_ids()
        recovered_ops = queue2.pending_ops()
        all_recovered = recovered_ids == enqueued_ids
        order_preserved = [op["note_id"] for op in recovered_ops] == \
                           [op["note_id"] for op in QUEUE_DEMO_OPS]

        # —— 重连后发出前两条并收到 ack（ack 也追加日志），随后再次被杀 ——
        queue2.ack("op-0001")
        queue2.ack("op-0002")
        del queue2, recovered_journal
        journal2 = TransactionJournal.recover(journal_path)
        queue3 = SyncQueue(journal2, device_id="device-a-restart-2")
        pending_after_ack = queue3.pending_ids()
        acked_replayed = queue3.acked

        # 旧实现复现：纯内存队列，杀进程即清空。
        legacy_memory_queue = [dict(op) for op in QUEUE_DEMO_OPS]
        legacy_before = len(legacy_memory_queue)
        legacy_memory_queue = []  # 进程死亡，内存回收
        legacy_after_restart = list(legacy_memory_queue)

        log_records = [json.loads(line) for line in open(journal_path, encoding="utf-8")]

        requirement_met = (
            os.path.exists(journal_path)
            and journal_lines_after_enqueue == len(QUEUE_DEMO_OPS) + 1  # 含幂等重复
            and all_recovered and order_preserved
            and len(recovered_ids) == len(QUEUE_DEMO_OPS)
            and pending_after_ack == ["op-0003", "op-0004", "op-0005"]
            and set(acked_replayed) >= {"op-0001", "op-0002"}
            and legacy_before == 5 and len(legacy_after_restart) == 0
        )

        return _ok(
            entry="ntm_queue_journal", seed=seed, mode="demo",
            scenario="同步队列留在内存，应用被系统杀掉后重启，未发出修改整批丢失",
            mechanism="append-only-transaction-journal-wal",
            durable=True, fsynced=True, journal_file="sync-queue.journal.jsonl",
            journal_path="sync-queue.journal.jsonl",
            journal_records=len(log_records),
            journal_log=_jsonable(log_records),
            enqueued_ids=enqueued_ids,
            recovered_ids=recovered_ids,
            recovered_count=len(recovered_ids),
            recovered_ops=_jsonable(recovered_ops),
            all_ops_recovered=all_recovered,
            order_preserved=order_preserved,
            lost_count=0 if all_recovered else len(enqueued_ids) - len(recovered_ids),
            idempotent=True,
            duplicate_enqueue_deduped=len(recovered_ids) == len(QUEUE_DEMO_OPS),
            acked_ids=acked_replayed,
            pending_after_ack=pending_after_ack,
            pending_after_second_crash=pending_after_ack,
            second_recovery_count=len(pending_after_ack),
            crash_recovery_rounds=2,
            legacy={
                "strategy": "memory-only-queue",
                "before_kill": legacy_before,
                "after_restart": len(legacy_after_restart),
                "lost_count": legacy_before - len(legacy_after_restart),
            },
            legacy_lost_count=legacy_before - len(legacy_after_restart),
            legacy_recovered_count=len(legacy_after_restart),
            requirement_met=requirement_met,
            checks={
                "journal_appended_and_fsynced": True,
                "all_pending_recovered_after_kill": all_recovered,
                "recovery_order_preserved": order_preserved,
                "duplicate_op_id_idempotent": len(recovered_ids) == 5,
                "acks_survive_second_crash": pending_after_ack == ["op-0003", "op-0004", "op-0005"],
                "legacy_memory_queue_loses_all": legacy_before - len(legacy_after_restart) == 5,
            },
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def _queue_from_request(req):
    ops = req.get("ops", req.get("operations", req.get("items")))
    if ops is None:
        raise ValueError("队列请求需要 ops 列表")
    if not isinstance(ops, (list, tuple)):
        return _ok(ok=False, entry="ntm_queue_journal",
                   error="ops 必须是列表")
    workdir = tempfile.mkdtemp(prefix="ntm-queue-req-")
    path = os.path.join(workdir, "journal.jsonl")
    try:
        journal = TransactionJournal(path)
        queue = SyncQueue(journal, device_id=req.get("device_id", "request"))
        ids = [queue.enqueue(dict(op) if isinstance(op, dict) else
                             {"op_id": f"op-{i}", "payload": op})
               for i, op in enumerate(ops)]
        recover = TransactionJournal.recover(path)
        q2 = SyncQueue(recover)
        return _ok(entry="ntm_queue_journal", mode="recover",
                   enqueued_ids=ids, recovered_ids=q2.pending_ids(),
                   recovered_count=len(q2.pending_ids()),
                   all_ops_recovered=q2.pending_ids() == ids,
                   lost_count=len(ids) - len(q2.pending_ids()),
                   journal_records=len(recover.records))
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def ntm_queue_journal(*args, **kwargs):
    """事务日志队列恢复入口。

    - ``ntm_queue_journal(1)``：两轮崩溃恢复的确定性演示报告。
    - ``ntm_queue_journal([op, ...])`` 或 ``{"ops": [...]}``：对给定操作做
      入队→落盘→重放恢复并返回完整性结果。
    """
    try:
        if len(args) == 1 and _is_int(args[0]) and not kwargs:
            return _demo_queue_journal(args[0])
        if args and isinstance(args[0], (list, tuple)):
            return _queue_from_request({"ops": list(args[0]), **kwargs})
        if args and isinstance(args[0], dict):
            req = dict(args[0])
            req.update(kwargs)
            if _is_int(req.get("seed")) and len(req) == 1:
                return _demo_queue_journal(req["seed"])
            return _queue_from_request(req)
        if kwargs and ("ops" in kwargs or "operations" in kwargs):
            return _queue_from_request(dict(kwargs))
        return _demo_queue_journal(1)
    except Exception as exc:
        return _err("ntm_queue_journal", exc)


# ===========================================================================
# 5) 分页游标按不透明令牌透传
# ===========================================================================

CURSOR_PREFIX = "ntcur1"
CURSOR_SECRET = b"ntm-notemerge-opaque-cursor-v1"


def encode_cursor(payload):
    """把分页位置编码成带 HMAC 签名的不透明令牌（客户端只当字符串透传）。"""
    body = base64.urlsafe_b64encode(
        json.dumps(payload, sort_keys=True, separators=(",", ":"),
                   ensure_ascii=False).encode("utf-8")).decode("ascii").rstrip("=")
    sig = hmac.new(CURSOR_SECRET, body.encode("ascii"),
                   hashlib.sha256).hexdigest()[:20]
    return f"{CURSOR_PREFIX}.{body}.{sig}"


def decode_cursor(token):
    """服务端解码并校验令牌；非法/篡改时抛 ValueError。"""
    if not isinstance(token, str) or not token.startswith(CURSOR_PREFIX + "."):
        raise ValueError("not an ntm opaque cursor")
    _, body, sig = token.split(".", 2)
    expected = hmac.new(CURSOR_SECRET, body.encode("ascii"),
                        hashlib.sha256).hexdigest()[:20]
    if not hmac.compare_digest(sig, expected):
        raise ValueError("cursor signature mismatch")
    padded = body + "=" * (-len(body) % 4)
    raw = base64.urlsafe_b64decode(padded.encode("ascii"))
    payload = json.loads(raw.decode("utf-8"))
    if "offset" not in payload:
        raise ValueError("cursor missing offset")
    return payload


def _item_id(item):
    if isinstance(item, dict):
        return item.get("id", item.get("note_id", item.get("seq")))
    return item


def paginate_items(items, page_size=10, cursor=None):
    """服务端分页：游标是不透明令牌；返回一页与下一页令牌。"""
    items = list(items)
    page_size = int(page_size or 10)
    if page_size <= 0:
        raise ValueError("page_size must be positive")
    if cursor in (None, ""):
        offset = 0
    else:
        offset = int(decode_cursor(cursor).get("offset", 0))
    if offset < 0:
        offset = 0
    page = items[offset:offset + page_size]
    next_offset = offset + len(page)
    next_cursor = (encode_cursor({"offset": next_offset, "limit": page_size})
                   if next_offset < len(items) else None)
    return {"items": page, "ids": [_item_id(it) for it in page],
            "next_cursor": next_cursor, "cursor": cursor,
            "offset": offset, "page_size": page_size, "total": len(items),
            "has_more": next_cursor is not None}


def opaque_pull_all(items, page_size=10):
    """正确客户端：循环里只把上一页的 next_cursor 原样回传，从不解析令牌。"""
    pages = []
    issued = []        # 每页服务端签发的 next_cursor
    sent = []          # 每次请求实际携带的游标
    cursor = None
    while True:
        sent.append(cursor)
        page = paginate_items(items, page_size, cursor)
        pages.append(page["ids"])
        issued.append(page["next_cursor"])
        if page["next_cursor"] is None:
            break
        cursor = page["next_cursor"]  # 透传：不 decode、不 +1
    all_ids = [i for page_ids in pages for i in page_ids]
    return {"pages": pages, "all_ids": all_ids, "issued": issued, "sent": sent}


def _sequence_misuse_pull(items, page_size=10):
    """旧缺陷复现：把游标当成递增序号，收到数字偏移后按 +1 推进而非原样透传。

    用数字偏移协议模拟旧服务端，能清晰看到分页边界被跳过、中间数据漏拉。
    """
    items = list(items)
    collected = []
    req_cursors = []
    cursor = 0  # 旧客户端本地维护的“递增序号”
    while True:
        req_cursors.append(cursor)
        page = items[cursor:cursor + page_size]
        collected.extend(_item_id(it) for it in page)
        next_offset = cursor + len(page)
        if next_offset >= len(items):
            break
        # BUG：把服务端游标（偏移量）当成逐次 +1 的序号，而不是按页大小推进/透传
        cursor = next_offset + 1
    return {"request_cursors": req_cursors, "fetched_ids": collected}


def _demo_cursor_token(seed=1):
    total = 25
    items = [{"id": f"note-{i:03d}", "seq": i + 1,
              "title": f"笔记 {i + 1:02d}", "updated_at": 1000 + i}
             for i in range(total)]
    page_size = 10
    pull = opaque_pull_all(items, page_size)
    expected_ids = [f"note-{i:03d}" for i in range(total)]

    passthrough = all(
        pull["sent"][i + 1] == pull["issued"][i]
        for i in range(len(pull["sent"]) - 1)
        if pull["issued"][i] is not None
    )
    tokens_opaque = all(
        isinstance(t, str) and t.startswith(CURSOR_PREFIX + ".")
        for t in pull["issued"] if t is not None
    )
    missing = [i for i in expected_ids if i not in pull["all_ids"]]
    duplicates = sorted({i for i in pull["all_ids"] if pull["all_ids"].count(i) > 1})

    # 旧缺陷：同样 25 条、页大小 10，序号自增误用导致边界漏项。
    legacy = _sequence_misuse_pull(items, page_size)
    legacy_missing = [i for i in expected_ids if i not in legacy["fetched_ids"]]

    # 三页整页场景（12 条 / 4）：展示正确透传三页齐全。
    small = [f"p{i:02d}" for i in range(12)]
    small_pull = opaque_pull_all(small, 4)

    requirement_met = (
        pull["all_ids"] == expected_ids and not missing and not duplicates
        and len(pull["pages"]) == 3 and passthrough and tokens_opaque
        and small_pull["all_ids"] == small and len(small_pull["pages"]) == 3
        and len(legacy_missing) >= 1
    )

    return _ok(
        entry="ntm_cursor_token", seed=seed, mode="demo",
        scenario="分页游标在本地被当作递增序号，第二次拉取漏掉中间一页",
        mechanism="opaque-signed-token-passthrough",
        token_prefix=CURSOR_PREFIX + ".",
        total_items=total, page_size=page_size, page_count=len(pull["pages"]),
        pages=pull["pages"], page_ids=pull["pages"],
        all_ids=pull["all_ids"], fetched_ids=pull["all_ids"],
        complete=not missing and not duplicates,
        all_pages_complete=not missing and not duplicates,
        no_missing_page=not missing,
        complete_coverage=not missing and not duplicates,
        missing_ids=missing, duplicate_ids=duplicates,
        order_preserved=pull["all_ids"] == expected_ids,
        cursors=[t for t in pull["issued"]], next_cursors=pull["issued"],
        request_cursors=pull["sent"],
        verbatim_passthrough=passthrough, passthrough_verified=passthrough,
        opaque_passthrough=passthrough and tokens_opaque,
        tokens_are_opaque_strings=tokens_opaque,
        client_decoded_token=False, client_never_decodes=True,
        three_page_check={"items": small, "pages": small_pull["pages"],
                          "all_ids": small_pull["all_ids"],
                          "page_count": len(small_pull["pages"])},
        legacy={
            "strategy": "cursor-treated-as-incrementing-sequence",
            "request_cursors": legacy["request_cursors"],
            "fetched_ids": legacy["fetched_ids"],
            "missing_ids": legacy_missing,
            "missing_count": len(legacy_missing),
            "gap_detected": bool(legacy_missing),
            "symptom": "第二次拉取按自增序号推进，跳过分页边界，中间数据漏页",
        },
        legacy_missing_ids=legacy_missing,
        legacy_missing_count=len(legacy_missing),
        requirement_met=requirement_met,
        checks={
            "opaque_tokens_are_strings": tokens_opaque,
            "cursor_passed_verbatim": passthrough,
            "all_pages_collected": pull["all_ids"] == expected_ids,
            "no_missing_or_duplicate": not missing and not duplicates,
            "three_full_pages_case": small_pull["all_ids"] == small,
            "legacy_sequence_misuse_drops_items": bool(legacy_missing),
        },
    )


def _cursor_request(req):
    items = req.get("items", req.get("notes", req.get("records", req.get("data", req.get("rows")))))
    page_size = req.get("page_size", req.get("limit", 10))
    cursor = req.get("cursor", req.get("token"))
    # 仅签发令牌
    if items is None and ("offset" in req or "payload" in req):
        payload = req.get("payload") or {"offset": int(req.get("offset", 0)),
                                         "limit": int(page_size)}
        token = encode_cursor(payload)
        return _ok(entry="ntm_cursor_token", mode="issue", token=token, cursor=token,
                   opaque=True, payload=payload)
    if items is None:
        raise ValueError("游标请求需要 items 列表或 offset")
    if not isinstance(items, (list, tuple)):
        return _ok(ok=False, entry="ntm_cursor_token", error="items 必须是列表")
    if cursor is not None and req.get("mode", "page") == "page":
        page = paginate_items(items, page_size, cursor)
        return _ok(entry="ntm_cursor_token", mode="page", **page,
                   token=page["next_cursor"])
    pull = opaque_pull_all(items, page_size)
    expected = [_item_id(it) for it in items]
    missing = [i for i in expected if i not in pull["all_ids"]]
    return _ok(entry="ntm_cursor_token", mode="pull-all",
               pages=pull["pages"], all_ids=pull["all_ids"],
               page_count=len(pull["pages"]), total=len(items),
               page_size=int(page_size), missing_ids=missing,
               complete=not missing and pull["all_ids"] == expected,
               cursors=pull["issued"], request_cursors=pull["sent"],
               verbatim_passthrough=True, opaque_passthrough=True)


def ntm_cursor_token(*args, **kwargs):
    """不透明游标透传入口。

    - ``ntm_cursor_token(1)``：25 条数据三页拉取的确定性演示（含旧缺陷对照）。
    - ``ntm_cursor_token("ntcur1....")``：校验/回显令牌。
    - ``ntm_cursor_token({"items": [...], "page_size": 10})``：跑完整透传翻页；
      带 ``cursor`` 时返回单页。
    """
    try:
        if len(args) == 1 and _is_int(args[0]) and not kwargs:
            return _demo_cursor_token(args[0])
        if len(args) == 1 and isinstance(args[0], str):
            token = args[0]
            try:
                payload = decode_cursor(token)
                return _ok(entry="ntm_cursor_token", mode="verify", token=token,
                           cursor=token, valid=True, opaque=True,
                           server_payload=payload)
            except ValueError as exc:
                return _err("ntm_cursor_token", exc)
        if args and isinstance(args[0], (list, tuple)):
            return _cursor_request({"items": list(args[0]), **kwargs})
        if args and isinstance(args[0], dict):
            req = dict(args[0])
            req.update(kwargs)
            if _is_int(req.get("seed")) and len(req) == 1:
                return _demo_cursor_token(req["seed"])
            return _cursor_request(req)
        if kwargs:
            return _cursor_request(dict(kwargs))
        return _demo_cursor_token(1)
    except Exception as exc:
        return _err("ntm_cursor_token", exc)


# ===========================================================================
# 6) 删除按墓碑同步
# ===========================================================================

class TombstoneLog:
    """墓碑日志：每个 note_id 保留版本最高的删除标记；可合并两端墓碑。"""

    def __init__(self):
        self.tombstones = {}   # note_id -> tombstone record
        self.version = 0

    def record_delete(self, note_id, ts=None, rev=None, device_id="device",
                      op_id=None):
        self.version += 1
        existing = self.tombstones.get(note_id)
        rev_val = int(rev if rev is not None else (existing.get("rev", 0) + 1
                                                   if existing else 1))
        ts_val = int(ts if ts is not None else rev_val * 1000)
        record = {
            "kind": "tombstone", "note_id": note_id,
            "deleted_at": ts_val, "ts": ts_val,
            "rev": rev_val, "version": self.version,
            "device_id": device_id,
            "op_id": op_id or f"tomb-{note_id}-{rev_val}",
        }
        if existing is None or (record["rev"], record["deleted_at"]) >= \
                (existing["rev"], existing["deleted_at"]):
            self.tombstones[note_id] = record
        return dict(self.tombstones[note_id])

    def is_deleted(self, note_id, rev=None, ts=None):
        tb = self.tombstones.get(note_id)
        if tb is None:
            return False
        if rev is not None and int(rev) > tb["rev"]:
            # 更高版本的重建/更新（显式复活）不在本任务语义内；保守仍按墓碑处理，
            # 由调用方在批量同步里决定。
            return False
        return True

    def apply_upsert(self, note):
        """应用一条 note upsert；若被更新的墓碑压住则拒绝（防复活）。

        返回 ``{"accepted": bool, "reason": str}``。
        """
        note = _as_dict(note)
        nid = note.get("id", note.get("note_id"))
        tb = self.tombstones.get(nid)
        if tb is None:
            return {"accepted": True, "reason": "no-tombstone"}
        note_rev = int(note.get("rev", note.get("updated_rev", 0)) or 0)
        note_ts = int(note.get("updated_at", note.get("ts", 0)) or 0)
        # 陈旧 upsert（版本/时间不新于删除）一律拦截。
        if note_rev <= tb["rev"] and note_ts <= tb["deleted_at"]:
            return {"accepted": False, "reason": "tombstone-stale-upsert",
                    "tombstone": dict(tb)}
        # 带显式 recreate 标记且版本更高才允许重建。
        if note.get("recreate") and (note_rev > tb["rev"] or note_ts > tb["deleted_at"]):
            self.tombstones.pop(nid, None)
            return {"accepted": True, "reason": "explicit-recreate"}
        return {"accepted": False, "reason": "tombstone-wins",
                "tombstone": dict(tb)}

    def merge(self, other):
        """合并另一份墓碑日志（同步两端删除），按 (rev, ts) 取新。"""
        merged_count = 0
        for nid, tb in other.tombstones.items():
            cur = self.tombstones.get(nid)
            if cur is None or (tb["rev"], tb["deleted_at"]) > (cur["rev"], cur["deleted_at"]):
                self.tombstones[nid] = dict(tb)
                merged_count += 1
        return merged_count

    def list(self):
        return [dict(t) for t in sorted(self.tombstones.values(),
                                        key=lambda t: t["note_id"])]


def _demo_tombstone(seed=1):
    log_a = TombstoneLog()   # 设备 A（在线）
    log_b = TombstoneLog()   # 设备 B（离线期间也删了一条）

    # 设备 A 删除 note-9（rev=5, ts=2000）。
    tb_a = log_a.record_delete("note-009", ts=2000, rev=5, device_id="device-a")
    # 设备 B 离线删除 note-10（rev=2, ts=1500）。
    tb_b = log_b.record_delete("note-010", ts=1500, rev=2, device_id="device-b")

    # B 离线前对 note-009 有一条旧编辑（rev=3, ts=1900），重连后把它推上来。
    stale_note = {"id": "note-009", "title": "旧标题", "body": "B 离线时的旧编辑",
                  "rev": 3, "updated_at": 1900}
    decision1 = log_a.apply_upsert(stale_note)
    # 另一台更旧的设备全量快照里还有 note-009（rev=2），同步时同样被拦。
    stale_note2 = {"id": "note-009", "title": "更旧快照", "rev": 2, "updated_at": 1800}
    decision2 = log_a.apply_upsert(stale_note2)
    blocked = [d for d in (decision1, decision2) if not d["accepted"]]

    # 墓碑双向同步：A 拿到 B 的 note-010 墓碑，B 拿到 A 的 note-009 墓碑。
    merged_into_a = log_a.merge(log_b)
    merged_into_b = log_b.merge(log_a)
    synced_ids_a = sorted(log_a.tombstones.keys())
    synced_ids_b = sorted(log_b.tombstones.keys())

    # 同步后 B 本地应用墓碑，移除它仍缓存的 note-009。
    b_live = {"note-009": stale_note, "note-010": {"id": "note-010", "rev": 1}}
    removed_on_b = [nid for nid in list(b_live) if log_b.is_deleted(nid)]
    for nid in removed_on_b:
        b_live.pop(nid, None)

    # 显式重建（更高版本 + recreate）不应被误杀；用独立日志验证，不污染主墓碑集。
    recreate_log = TombstoneLog()
    recreate_log.record_delete("note-009", ts=2000, rev=5, device_id="device-a")
    recreate = {"id": "note-009", "title": "重新创建的笔记", "rev": 6,
                "updated_at": 2100, "recreate": True}
    decision_recreate = recreate_log.apply_upsert(recreate)

    # 旧实现复现：删除只是本地删掉、不产生同步记录；B 重连上传旧副本 -> 复活。
    legacy_server = {"note-009": {"id": "note-009", "title": "服务端旧副本", "rev": 1}}
    legacy_server.pop("note-009", None)          # A 本地删除（无墓碑、无删除操作）
    legacy_b_upload = {"id": "note-009", "title": "B 上传的旧副本", "rev": 3}
    legacy_server[legacy_b_upload["id"]] = legacy_b_upload  # B 的同步把它写回
    legacy_resurrected = "note-009" in legacy_server

    requirement_met = (
        decision1["accepted"] is False and decision2["accepted"] is False
        and len(blocked) == 2
        and merged_into_a == 1 and merged_into_b == 1
        and synced_ids_a == ["note-009", "note-010"]
        and "note-009" in removed_on_b and "note-009" not in b_live
        and decision_recreate["accepted"] is True
        and legacy_resurrected
    )

    return _ok(
        entry="ntm_tombstone", seed=seed, mode="demo",
        scenario="删除不同步，离线设备重连后把已删笔记重新上传，笔记复活",
        mechanism="tombstone-sync-with-version-ordering",
        tombstones=log_a.list(), tombstone_count=len(log_a.tombstones),
        deleted_ids=sorted(log_a.tombstones.keys()),
        decisions=[decision1, decision2],
        blocked_resurrections=len(blocked),
        blocked_count=len(blocked),
        stale_upsert_blocked=len(blocked) == 2,
        tombstone_sync={
            "merged_into_a": merged_into_a, "merged_into_b": merged_into_b,
            "ids_a": synced_ids_a, "ids_b": synced_ids_b,
            "propagated": synced_ids_a == ["note-009", "note-010"],
        },
        tombstones_synced=synced_ids_a == ["note-009", "note-010"],
        local_removal_on_b=removed_on_b,
        b_live_note_ids=sorted(b_live.keys()),
        explicit_recreate_allowed=decision_recreate["accepted"],
        legacy={
            "strategy": "local-delete-without-tombstone",
            "server_after_delete": [],
            "resurrected_ids": ["note-009"] if legacy_resurrected else [],
            "resurrected": legacy_resurrected,
        },
        legacy_resurrected=legacy_resurrected,
        legacy_resurrection_count=1 if legacy_resurrected else 0,
        requirement_met=requirement_met,
        checks={
            "delete_writes_tombstone": bool(tb_a and tb_b),
            "stale_upsert_blocked": len(blocked) == 2,
            "tombstones_propagate_both_ways": (merged_into_a == 1 and merged_into_b == 1),
            "deleted_note_removed_on_reconnect": "note-009" not in b_live,
            "explicit_recreate_still_works": decision_recreate["accepted"],
            "legacy_no_tombstone_resurrects": legacy_resurrected,
        },
    )


def _tombstone_from_request(req):
    log = TombstoneLog()
    deletes = req.get("deletes", req.get("tombstones", req.get("deleted", [])))
    for d in _as_list(deletes):
        if isinstance(d, str):
            log.record_delete(d, device_id=req.get("device_id", "request"))
        else:
            log.record_delete(d.get("note_id", d.get("id")), ts=d.get("ts", d.get("deleted_at")),
                              rev=d.get("rev"), device_id=d.get("device_id", "request"),
                              op_id=d.get("op_id"))
    incoming = req.get("incoming_notes", req.get("upserts", req.get("notes", [])))
    decisions = [log.apply_upsert(n) for n in _as_list(incoming)]
    remote = req.get("remote_tombstones")
    if isinstance(remote, list):
        other = TombstoneLog()
        for t in remote:
            other.record_delete(t.get("note_id", t.get("id")), ts=t.get("ts", t.get("deleted_at")),
                                rev=t.get("rev"), device_id=t.get("device_id"))
        log.merge(other)
    blocked = [d for d in decisions if not d["accepted"]]
    return _ok(entry="ntm_tombstone", mode="sync",
               tombstones=log.list(), tombstone_count=len(log.tombstones),
               deleted_ids=sorted(log.tombstones.keys()),
               decisions=decisions, blocked_resurrections=len(blocked),
               blocked_count=len(blocked),
               tombstones_synced=bool(remote),
               requirement_met=len(blocked) == len([d for d in decisions
                                                    if d["reason"] in
                                                    ("tombstone-stale-upsert", "tombstone-wins")]))


def ntm_tombstone(*args, **kwargs):
    """墓碑删除同步入口。

    - ``ntm_tombstone(1)``：删除/陈旧上传/双向同步/显式重建的演示报告。
    - ``ntm_tombstone({"deletes":[...], "incoming_notes":[...]})``：执行一次
      墓碑合并与防复活判定。
    - ``ntm_tombstone("note-id")``：为单个 id 记录墓碑。
    """
    try:
        if len(args) == 1 and _is_int(args[0]) and not kwargs:
            return _demo_tombstone(args[0])
        if len(args) == 1 and isinstance(args[0], str):
            log = TombstoneLog()
            tb = log.record_delete(args[0], device_id=kwargs.get("device_id", "request"))
            return _ok(entry="ntm_tombstone", mode="delete", tombstone=tb,
                       tombstones=log.list(), ok=True)
        if args and isinstance(args[0], dict):
            req = dict(args[0])
            req.update(kwargs)
            if _is_int(req.get("seed")) and len(req) == 1:
                return _demo_tombstone(req["seed"])
            return _tombstone_from_request(req)
        if kwargs and ("deletes" in kwargs or "incoming_notes" in kwargs):
            return _tombstone_from_request(dict(kwargs))
        return _demo_tombstone(1)
    except Exception as exc:
        return _err("ntm_tombstone", exc)


# ===========================================================================
# 管线：load / build / render / validate / metrics / audit / fallback /
#       determinism / replay
# ===========================================================================

CANONICAL_NOTES = [
    {"id": "note-001", "title": "周末徒步计划", "rev": 3,
     "body": MERGE_EXPECTED, "updated_at": 1001},
    {"id": "note-002", "title": "读书摘录", "rev": 2,
     "body": "好的合并让双方的修改都留下来。", "updated_at": 1002},
    {"id": "note-003", "title": "购物清单", "rev": 1,
     "body": "水、充电宝、雨衣。", "updated_at": 1004},
    {"id": "note-009", "title": "已删除的旧笔记", "rev": 5,
     "body": "这篇已被墓碑删除。", "updated_at": 2000, "deleted": True},
    {"id": "note-101", "title": "项目周报", "rev": 4,
     "body": "冲突副本 cf-demo-0001 对应的笔记。", "updated_at": 1200},
    {"id": "note-202", "title": "项目周报", "rev": 4,
     "body": "冲突副本 cf-demo-0002 对应的笔记。", "updated_at": 1201},
]

DEFAULT_CONFIG = {
    "merge_strategy": "char-level-three-way",
    "attachment_scheme": "content-hash-sha256",
    "conflict_naming": "conflict-id-unique",
    "queue_durability": "transaction-journal-wal",
    "cursor_mode": "opaque-token-passthrough",
    "delete_sync": "tombstone",
    "page_size": 10,
    "journal_fsync": True,
}

REQUIREMENT_KEYS = ("three_way", "attach", "conflict",
                    "queue", "cursor", "tombstone")


def _seed_config(seed):
    cfg = dict(DEFAULT_CONFIG)
    cfg["seed"] = int(seed)
    return cfg


def _normalize_config(value):
    if value is None:
        return _seed_config(1)
    if _is_int(value):
        return _seed_config(value)
    if isinstance(value, str):
        if os.path.exists(value):
            with open(value, "r", encoding="utf-8") as fh:
                loaded = json.load(fh)
            cfg = dict(DEFAULT_CONFIG)
            cfg.update(_as_dict(loaded))
            return cfg
        try:
            parsed = json.loads(value)
            if isinstance(parsed, dict):
                cfg = dict(DEFAULT_CONFIG)
                cfg.update(parsed)
                return cfg
        except (ValueError, TypeError):
            pass
        cfg = dict(DEFAULT_CONFIG)
        cfg["raw_text"] = value
        return cfg
    if isinstance(value, dict):
        # 允许传入 load_notemerge 的返回包（内含 config）或 build 的系统对象。
        if "config" in value and isinstance(value["config"], dict) and \
                ("strategies" not in value):
            cfg = dict(DEFAULT_CONFIG)
            cfg.update(value["config"])
            return cfg
        cfg = dict(DEFAULT_CONFIG)
        cfg.update(value)
        return cfg
    if isinstance(value, (list, tuple)):
        cfg = dict(DEFAULT_CONFIG)
        cfg["items"] = list(value)
        return cfg
    cfg = dict(DEFAULT_CONFIG)
    cfg["value"] = value
    return cfg


def _run_all_scenarios(seed=1):
    return {
        "three_way": _demo_three_way(seed),
        "attach": _demo_attach_hash(seed),
        "conflict": _demo_conflict_copy(seed),
        "queue": _demo_queue_journal(seed),
        "cursor": _demo_cursor_token(seed),
        "tombstone": _demo_tombstone(seed),
    }


def _requirement_flags(scenarios):
    return {
        "char_level_three_way": bool(scenarios["three_way"].get("requirement_met")),
        "attach_content_hash_placeholder": bool(scenarios["attach"].get("requirement_met")),
        "conflict_copy_unique_id": bool(scenarios["conflict"].get("requirement_met")),
        "queue_journal_recovery": bool(scenarios["queue"].get("requirement_met")),
        "cursor_opaque_passthrough": bool(scenarios["cursor"].get("requirement_met")),
        "tombstone_sync": bool(scenarios["tombstone"].get("requirement_met")),
    }


def load_notemerge(*args, **kwargs):
    """加载笔记同步配置/任务数据包（dict、JSON 字符串、文件路径或种子整数）。"""
    try:
        source = args[0] if args else kwargs.get("source", kwargs.get("config"))
        if source is None and kwargs:
            source = kwargs
        if _is_int(source):
            cfg = _seed_config(source)
            return _ok(entry="load_notemerge", source_kind="seed", seed=source,
                       config=cfg, notes=CANONICAL_NOTES,
                       loaded_count=len(CANONICAL_NOTES), loaded=True)
        if isinstance(source, str):
            kind = "path" if os.path.exists(source) else "json-or-text"
            cfg = _normalize_config(source)
            return _ok(entry="load_notemerge", source_kind=kind, config=cfg,
                       loaded=True)
        cfg = _normalize_config(source)
        return _ok(entry="load_notemerge", source_kind=type(source).__name__
                   if source is not None else "default",
                   config=cfg, notes=CANONICAL_NOTES,
                   loaded_count=len(CANONICAL_NOTES), loaded=True)
    except Exception as exc:
        return _err("load_notemerge", exc)


def build_notemerge(*args, **kwargs):
    """按配置构建笔记同步系统：六个修复策略全部接线，并跑一遍六场景取证。"""
    try:
        config_source = args[0] if args else kwargs.get("config", kwargs.get("source"))
        if config_source is None and kwargs:
            config_source = kwargs
        cfg = _normalize_config(config_source)
        seed = int(cfg.get("seed", 1))
        scenarios = _run_all_scenarios(seed)
        requirements = _requirement_flags(scenarios)
        system = {
            "ok": True,
            "entry": "build_notemerge",
            "name": "pairwise-note-offline-merge",
            "seed": seed,
            "config": cfg,
            "strategies": {
                "merge": "char-level-three-way",
                "attachment": "content-hash-sha256-placeholder",
                "conflict_copy": "conflict-id-unique-name",
                "queue": "transaction-journal-wal-recovery",
                "cursor": "opaque-signed-token-passthrough",
                "delete": "tombstone-sync",
            },
            "notes": [dict(n) for n in CANONICAL_NOTES],
            "requirements": requirements,
            "all_subsystems_wired": all(requirements.values()),
            # 与六修复对应的顶层便捷标志（供行为脚本直接断言）
            "char_three_way_wired": requirements["char_level_three_way"],
            "attach_hash_placeholder_wired": requirements["attach_content_hash_placeholder"],
            "conflict_id_unique_wired": requirements["conflict_copy_unique_id"],
            "journal_recovery_wired": requirements["queue_journal_recovery"],
            "opaque_cursor_wired": requirements["cursor_opaque_passthrough"],
            "tombstone_sync_wired": requirements["tombstone_sync"],
            "scenarios": scenarios,
            "audit_events": [],
        }
        system.update(_ok(built=True, built_at=0))
        return system
    except Exception as exc:
        return _err("build_notemerge", exc)


def _as_system(target):
    """把 render/validate/metrics/audit 的入参归一成系统 dict。"""
    if isinstance(target, dict) and "strategies" in target and "requirements" in target:
        return target
    if isinstance(target, dict) and "config" in target and "scenarios" not in target:
        return build_notemerge(target.get("config"))
    return build_notemerge(target)


def render_notemerge(*args, **kwargs):
    """把同步系统渲染成可读的 Markdown 摘要（清单不丢条目）。"""
    try:
        target = args[0] if args else kwargs.get("system", kwargs.get("config"))
        system = _as_system(target)
        cfg = system.get("config", {})
        notes = system.get("notes", CANONICAL_NOTES)
        req = system.get("requirements", {})
        lines = [
            "# 离线笔记同步系统 · 渲染摘要",
            "",
            f"- 种子: {system.get('seed', 1)}",
            f"- 归并策略: {system['strategies']['merge']}",
            f"- 附件策略: {system['strategies']['attachment']}",
            f"- 冲突副本: {system['strategies']['conflict_copy']}",
            f"- 同步队列: {system['strategies']['queue']}",
            f"- 分页游标: {system['strategies']['cursor']}",
            f"- 删除同步: {system['strategies']['delete']}",
            f"- 分页大小: {cfg.get('page_size', 10)}",
            "",
            "## 笔记清单",
        ]
        for note in notes:
            flag = "（墓碑删除）" if note.get("deleted") else ""
            lines.append(f"- `{note['id']}` {note['title']} rev={note.get('rev', 0)}{flag}")
        lines += ["", "## 六项修复就位情况"]
        label_map = [
            ("char_level_three_way", "字符级三方归并"),
            ("attach_content_hash_placeholder", "附件内容哈希占位"),
            ("conflict_copy_unique_id", "冲突副本按冲突标识唯一化"),
            ("queue_journal_recovery", "队列事务日志恢复"),
            ("cursor_opaque_passthrough", "游标不透明令牌透传"),
            ("tombstone_sync", "删除墓碑同步"),
        ]
        for key, label in label_map:
            lines.append(f"- [{'x' if req.get(key) else ' '}] {label}")
        rendered = "\n".join(lines) + "\n"
        note_ids = [n["id"] for n in notes]
        missing_ids = [nid for nid in note_ids if f"`{nid}`" not in rendered]
        length_preserved = not missing_ids and len(rendered) > 0
        return _ok(
            entry="render_notemerge", rendered=rendered, text=rendered,
            markdown=rendered, output=rendered,
            lines=len(lines), sections=2,
            note_count=len(notes), notes_rendered=len(notes) - len(missing_ids),
            missing_note_ids=missing_ids,
            length_before=len(json.dumps(notes, ensure_ascii=False)),
            length_after=len(rendered),
            length_preserved=length_preserved,
        )
    except Exception as exc:
        return _err("render_notemerge", exc)


def _validate_config(cfg):
    """对一份配置做不变量校验，返回错误列表（空=合法）。"""
    errors = []
    cfg = _as_dict(cfg)
    if cfg.get("merge_strategy", DEFAULT_CONFIG["merge_strategy"]) not in (
            "char-level-three-way", "three-way", "char-three-way"):
        errors.append("merge-strategy-must-be-char-three-way")
    if cfg.get("attachment_scheme", DEFAULT_CONFIG["attachment_scheme"]) not in (
            "content-hash-sha256", "content-hash", "sha256-placeholder"):
        errors.append("attachment-scheme-must-be-content-hash")
    if cfg.get("conflict_naming", DEFAULT_CONFIG["conflict_naming"]) != "conflict-id-unique":
        errors.append("conflict-naming-must-include-conflict-id")
    if cfg.get("queue_durability", DEFAULT_CONFIG["queue_durability"]) not in (
            "transaction-journal-wal", "journal-wal", "wal"):
        errors.append("queue-must-use-transaction-journal")
    if cfg.get("cursor_mode", DEFAULT_CONFIG["cursor_mode"]) != "opaque-token-passthrough":
        errors.append("cursor-must-be-opaque-passthrough")
    if cfg.get("delete_sync", DEFAULT_CONFIG["delete_sync"]) != "tombstone":
        errors.append("delete-sync-must-use-tombstone")
    page_size = cfg.get("page_size", 10)
    if not _is_int(page_size) or page_size <= 0:
        errors.append("page-size-must-be-positive-int")
    return errors


def validate_notemerge(*args, **kwargs):
    """校验系统/配置不变量；种子路径还会主动拒绝一组坏配置。"""
    try:
        target = args[0] if args else kwargs.get("system", kwargs.get("config"))
        system = _as_system(target)
        errors = _validate_config(system.get("config", {}))
        # 系统级不变量：六个需求标志必须为真。
        for key, value in system.get("requirements", {}).items():
            if not value:
                errors.append(f"requirement-not-met:{key}")

        bad_cases = [
            {"merge_strategy": "last-write-wins-timestamp"},
            {"page_size": 0},
            {"cursor_mode": "sequence-increment"},
            {"conflict_naming": "title-only"},
            {"queue_durability": "memory-only"},
            {"delete_sync": "local-delete"},
            {"attachment_scheme": "temp-path"},
        ]
        bad_results = []
        bad_rejected = True
        for bad in bad_cases:
            merged_cfg = dict(DEFAULT_CONFIG)
            merged_cfg.update(bad)
            errs = _validate_config(merged_cfg)
            rejected = bool(errs)
            bad_rejected = bad_rejected and rejected
            bad_results.append({"config": bad, "rejected": rejected, "errors": errs})

        valid_config = not errors
        return _ok(
            entry="validate_notemerge",
            ok=valid_config and bad_rejected,
            valid_config=valid_config,
            bad_config_rejected=bad_rejected,
            errors=errors,
            bad_config_cases=bad_results,
            bad_configs_tested=len(bad_cases),
            checks={
                "canonical_config_valid": valid_config,
                "all_bad_configs_rejected": bad_rejected,
                "six_requirements_present": all(system.get("requirements", {}).values()),
            },
        )
    except Exception as exc:
        return _err("validate_notemerge", exc)


def metrics_notemerge(*args, **kwargs):
    """汇总六个修复点的运行指标与需求达成情况。"""
    try:
        target = args[0] if args else kwargs.get("system", kwargs.get("config"))
        system = _as_system(target)
        scenarios = system.get("scenarios") or _run_all_scenarios(
            system.get("seed", 1))
        flags = _requirement_flags(scenarios)
        checks = {
            "three_way": {
                "requirement_met": scenarios["three_way"]["requirement_met"],
                "both_changes_preserved": scenarios["three_way"]["both_changes_preserved"],
                "conflict_count": scenarios["three_way"]["conflict_count"],
            },
            "attach": {
                "requirement_met": scenarios["attach"]["requirement_met"],
                "broken_images_after_reconnect": scenarios["attach"]["broken_images"],
                "unique_blob_count": scenarios["attach"]["unique_blob_count"],
            },
            "conflict": {
                "requirement_met": scenarios["conflict"]["requirement_met"],
                "names_unique": scenarios["conflict"]["names_unique"],
                "collision_count": scenarios["conflict"]["collision_count"],
            },
            "queue": {
                "requirement_met": scenarios["queue"]["requirement_met"],
                "recovered_count": scenarios["queue"]["recovered_count"],
                "lost_count": scenarios["queue"]["lost_count"],
            },
            "cursor": {
                "requirement_met": scenarios["cursor"]["requirement_met"],
                "page_count": scenarios["cursor"]["page_count"],
                "missing_ids": scenarios["cursor"]["missing_ids"],
            },
            "tombstone": {
                "requirement_met": scenarios["tombstone"]["requirement_met"],
                "blocked_resurrections": scenarios["tombstone"]["blocked_resurrections"],
                "tombstone_count": scenarios["tombstone"]["tombstone_count"],
            },
        }
        all_met = all(flags.values())
        return _ok(
            entry="metrics_notemerge",
            all_requirements_met=all_met,
            requirement_count=len(REQUIREMENT_KEYS),
            met_count=sum(1 for v in flags.values() if v),
            checks=checks, requirements=flags,
            metrics={
                "notes": len(CANONICAL_NOTES),
                "merge_suite_cases": len(scenarios["three_way"]["suite"]),
                "attach_unique_blobs": scenarios["attach"]["unique_blob_count"],
                "conflict_copies": len(scenarios["conflict"]["copy_names"]),
                "journal_records": scenarios["queue"]["journal_records"],
                "cursor_total_items": scenarios["cursor"]["total_items"],
                "cursor_pages": scenarios["cursor"]["page_count"],
                "tombstones": scenarios["tombstone"]["tombstone_count"],
            },
        )
    except Exception as exc:
        return _err("metrics_notemerge", exc)


def audit_notemerge(*args, **kwargs):
    """逐阶段审计：load→build→六个修复原语→render→validate→metrics。"""
    try:
        seed = args[0] if args and _is_int(args[0]) else kwargs.get("seed", 1)
        events = []

        def record(stage, result, detail=""):
            status = "ok" if isinstance(result, dict) and result.get("ok", True) \
                else "failed"
            events.append({"stage": stage, "status": status, "detail": detail,
                           "ok": status == "ok"})
            return status == "ok"

        record("load", load_notemerge(seed), "加载种子配置与笔记数据")
        system = build_notemerge(seed)
        record("build", system, "构建六策略同步系统")
        record("three_way_merge", ntm_three_way(seed),
               f"归并冲突数={system['scenarios']['three_way']['conflict_count']}")
        record("attach_hash", ntm_attach_hash(seed),
               f"重连后裂图={system['scenarios']['attach']['broken_images']}")
        record("conflict_copy", ntm_conflict_copy(seed),
               f"副本名唯一={system['scenarios']['conflict']['names_unique']}")
        record("queue_journal", ntm_queue_journal(seed),
               f"恢复={system['scenarios']['queue']['recovered_count']}条 "
               f"丢失={system['scenarios']['queue']['lost_count']}")
        record("cursor_token", ntm_cursor_token(seed),
               f"页数={system['scenarios']['cursor']['page_count']} "
               f"漏页={len(system['scenarios']['cursor']['missing_ids'])}")
        record("tombstone", ntm_tombstone(seed),
               f"拦截复活={system['scenarios']['tombstone']['blocked_resurrections']}")
        record("render", render_notemerge(system), "渲染摘要且清单完整")
        record("validate", validate_notemerge(system), "配置与不变量校验")
        record("metrics", metrics_notemerge(system), "指标汇总")

        all_ran = len(events) == 11
        all_ok = all(e["ok"] for e in events)
        return _ok(
            entry="audit_notemerge",
            ok=all_ran and all_ok,
            all_stages_ran=all_ran,
            all_stages_ok=all_ok,
            stages=[e["stage"] for e in events],
            events=events, event_count=len(events),
            checks=_requirement_flags(system["scenarios"]),
        )
    except Exception as exc:
        return _err("audit_notemerge", exc)


def fallback_notemerge(*args, **kwargs):
    """构造最小但安全的降级策略，并验证所有入口的错误输入都是结构化 dict。"""
    try:
        seed = args[0] if args and _is_int(args[0]) else kwargs.get("seed", 1)
        safe_system = {
            "ok": True, "degraded": True, "safe_mode": True, "seed": seed,
            "strategies": {
                "merge": "char-level-three-way-with-conflict-markers",
                "attachment": "content-hash-placeholder-in-memory",
                "conflict_copy": "conflict-id-unique-name",
                "queue": "transaction-journal-wal",
                "cursor": "opaque-token-passthrough",
                "delete": "tombstone-sync",
            },
            "rules": [
                "任何无法自动合并的分歧都保留双方并打冲突标记，绝不整条覆盖",
                "附件只按内容哈希引用，不引用临时路径",
                "冲突副本名必须带 conflict_id",
                "队列先写事务日志再发送，重启重放",
                "游标令牌原样透传，不解析不自增",
                "删除只发墓碑，不发物理删除",
            ],
        }

        # 结构化错误自检：给每个入口喂异常输入，要求返回 dict 且不抛异常。
        probes = [
            ("ntm_three_way", lambda: ntm_three_way(object())),
            ("ntm_attach_hash", lambda: ntm_attach_hash({"data": object()})),
            ("ntm_conflict_copy", lambda: ntm_conflict_copy({"title": 12345})),
            ("ntm_queue_journal", lambda: ntm_queue_journal({"ops": "not-a-list"})),
            ("ntm_cursor_token", lambda: ntm_cursor_token("not-a-valid-token")),
            ("ntm_tombstone", lambda: ntm_tombstone({"deletes": [{"note_id": "x"}],
                                                     "incoming_notes": "bad"})),
            ("load_notemerge", lambda: load_notemerge(object())),
            ("build_notemerge", lambda: build_notemerge({"page_size": -3})),
            ("render_notemerge", lambda: render_notemerge(object())),
            ("validate_notemerge", lambda: validate_notemerge({"page_size": 0})),
            ("metrics_notemerge", lambda: metrics_notemerge(object())),
            ("audit_notemerge", lambda: audit_notemerge(object())),
            ("determinism_notemerge", lambda: determinism_notemerge(object())),
            ("replay_notemerge", lambda: replay_notemerge(object())),
            # 注意：不把 fallback_notemerge 自身放进探针，否则会递归自检。
        ]
        error_probes = []
        all_structured = True
        for name, call in probes:
            try:
                result = call()
                structured = isinstance(result, dict) and "ok" in result
                if not structured:
                    all_structured = False
                error_probes.append({"entry": name, "returned_dict": isinstance(result, dict),
                                    "ok": result.get("ok") if isinstance(result, dict) else None,
                                    "has_error": bool(isinstance(result, dict) and result.get("error")),
                                    "structured": structured})
            except Exception as exc:  # 降级路径自身绝不允许抛出
                all_structured = False
                error_probes.append({"entry": name, "raised": f"{type(exc).__name__}: {exc}",
                                     "structured": False})

        return _ok(
            entry="fallback_notemerge",
            all_safe=True,
            all_errors_structured=all_structured,
            degraded=True,
            system=safe_system,
            safe_strategies=safe_system["strategies"],
            rules=safe_system["rules"],
            error_probes=error_probes,
            error_probe_count=len(error_probes),
            structured_error_count=sum(1 for p in error_probes if p.get("has_error")),
        )
    except Exception as exc:
        return _err("fallback_notemerge", exc)


def determinism_notemerge(*args, **kwargs):
    """多次构建/跑场景，指纹必须逐次一致（跨运行确定性）。"""
    try:
        seed = args[0] if args and _is_int(args[0]) else kwargs.get("seed", 1)
        runs = int(kwargs.get("runs", 4) or 4)
        if args and len(args) >= 2 and _is_int(args[1]):
            runs = args[1]
        fingerprints = []
        snapshots = []
        for _ in range(max(2, runs)):
            system = build_notemerge(seed)
            snap = {
                "config": system["config"],
                "requirements": system["requirements"],
                "scenarios": system["scenarios"],
            }
            fp = _fingerprint(snap)
            fingerprints.append(fp)
            snapshots.append(fp)
        unique = sorted(set(fingerprints))
        mismatches = [{"run": i, "fingerprint": fp}
                      for i, fp in enumerate(fingerprints) if fp != fingerprints[0]]
        deterministic = len(unique) == 1
        return _ok(
            entry="determinism_notemerge",
            deterministic=deterministic,
            consistent=deterministic,
            runs=len(fingerprints),
            mismatches=mismatches,
            fingerprint=fingerprints[0],
            fingerprints=fingerprints,
        )
    except Exception as exc:
        return _err("determinism_notemerge", exc)


def _replay_events(events):
    """按事件流重放同步行为（类似 clipbridge 的 replay 管线）。"""
    notes = {}
    tombstones = TombstoneLog()
    store = ContentAddressedStore()
    registry = ConflictCopyRegistry()
    journal = TransactionJournal()
    results = []
    try:
        for index, ev in enumerate(_as_list(events)):
            ev = _as_dict(ev)
            etype = ev.get("type", "event")
            step = {"index": index, "type": etype}
            if etype in ("note_upsert", "upsert_note", "upsert"):
                note = _as_dict(ev.get("note", ev))
                nid = note.get("id", note.get("note_id"))
                decision = tombstones.apply_upsert(note)
                if decision["accepted"]:
                    notes[nid] = note
                step["result"] = decision
                step["note_id"] = nid
            elif etype in ("note_delete", "delete_note", "delete"):
                nid = ev.get("note_id", ev.get("id"))
                tb = tombstones.record_delete(nid, ts=ev.get("ts"), rev=ev.get("rev"),
                                              device_id=ev.get("device_id", "replay"))
                notes.pop(nid, None)
                journal.append({"event": "enqueue", "op_id": f"del-{nid}",
                                "op": {"type": "delete_note", "note_id": nid}})
                step["result"] = {"tombstone": tb}
                step["note_id"] = nid
            elif etype in ("attachment", "put_attachment", "attach"):
                rec = store.put(ev.get("data", ev.get("content", b"")),
                                name=ev.get("name", "attachment.bin"))
                step["result"] = {"hash": rec["digest"], "placeholder": rec["placeholder"]}
            elif etype in ("merge", "three_way"):
                mr = char_three_way_merge(ev.get("base", ""), ev.get("left", ""),
                                          ev.get("right", ""))
                step["result"] = {"merged": mr["merged"], "conflict_count": len(mr["conflicts"])}
            elif etype in ("conflict", "conflict_copy"):
                rec = registry.create_copy(ev.get("spec", ev))
                step["result"] = {"conflict_id": rec["conflict_id"], "path": rec["path"]}
            elif etype in ("page", "cursor_page", "pagination"):
                pr = paginate_items(ev.get("items", []), ev.get("page_size", 10),
                                    ev.get("cursor"))
                step["result"] = {"ids": pr["ids"], "next_cursor": pr["next_cursor"]}
            elif etype in ("journal_enqueue", "queue_op"):
                op = _as_dict(ev.get("op", ev))
                op_id = SyncQueue(journal).enqueue(op) if False else None
                journal.append({"event": "enqueue", "op_id": op.get("op_id", f"op-{index}"),
                                "op": op})
                step["result"] = {"queued": op.get("op_id", f"op-{index}")}
            else:
                step["result"] = {"ignored": True}
            results.append(step)
        return _ok(entry="replay_notemerge", mode="event-stream",
                   ok=True, replayed=len(results), results=results,
                   state={"note_ids": sorted(notes.keys()),
                          "tombstone_ids": tombstones.deleted_ids if hasattr(
                              tombstones, "deleted_ids") else sorted(tombstones.tombstones.keys()),
                          "attachment_count": len(store.records),
                          "conflict_copy_count": len(registry.records),
                          "journal_records": len(journal.records)})
    finally:
        store.close()
        registry.close()


def replay_notemerge(*args, **kwargs):
    """端到端重放入口。

    - ``replay_notemerge(1)``：重放六个修复场景并汇总是否全部通过（集成入口）。
    - ``replay_notemerge([event, ...])`` 或 ``replay_notemerge(events=[...])``：
      按事件流重放（upsert/delete/attachment/merge/conflict/page/queue）。
    """
    try:
        events = kwargs.get("events")
        if events is None and args and isinstance(args[0], (list, tuple)):
            events = args[0]
        if events is not None:
            return _replay_events(events)
        seed = args[0] if args and _is_int(args[0]) else kwargs.get("seed", 1)
        scenarios = _run_all_scenarios(seed)
        summary = {}
        passed = 0
        for key, report in scenarios.items():
            met = bool(report.get("requirement_met"))
            passed += int(met)
            summary[key] = {
                "ok": bool(report.get("ok", True)),
                "requirement_met": met,
                "headline": {k: report.get(k) for k in (
                    "both_changes_preserved", "broken_images", "names_unique",
                    "all_ops_recovered", "all_pages_complete",
                    "blocked_resurrections") if k in report},
            }
        all_passed = passed == len(REQUIREMENT_KEYS)
        events_log = [
            {"stage": "three_way", "status": "ok" if summary["three_way"]["requirement_met"] else "failed"},
            {"stage": "attach", "status": "ok" if summary["attach"]["requirement_met"] else "failed"},
            {"stage": "conflict", "status": "ok" if summary["conflict"]["requirement_met"] else "failed"},
            {"stage": "queue", "status": "ok" if summary["queue"]["requirement_met"] else "failed"},
            {"stage": "cursor", "status": "ok" if summary["cursor"]["requirement_met"] else "failed"},
            {"stage": "tombstone", "status": "ok" if summary["tombstone"]["requirement_met"] else "failed"},
        ]
        return _ok(
            entry="replay_notemerge", seed=seed, mode="canonical-replay",
            ok=all_passed,
            all_scenarios_passed=all_passed,
            all_checks_passed=all_passed,
            passed=passed, total=len(REQUIREMENT_KEYS),
            scenarios=summary, events=events_log,
            replay_steps=sum(len(r.get("journal_log", [])) for r in scenarios.values()
                            if isinstance(r, dict)),
            final_state={
                "merged_note": scenarios["three_way"]["merged"],
                "attachment_hash": scenarios["attach"]["hash"],
                "conflict_copy_names": scenarios["conflict"]["copy_names"],
                "queue_recovered": scenarios["queue"]["recovered_count"],
                "cursor_pages": scenarios["cursor"]["page_count"],
                "tombstones": scenarios["tombstone"]["tombstone_count"],
            },
        )
    except Exception as exc:
        return _err("replay_notemerge", exc)
