"""notemerge 六项修复的行为测试。

仓库自带的 ``test_notemerge.py`` 只做 15 个入口的非 None 契约检查；
本文件按题目描述的六类故障构造真实场景，验证修复后的可观察行为。
所有用例确定性、无外部服务依赖。
"""

import hashlib
import os
import tempfile

import pytest

import cross.notemerge as mod


# ---------------------------------------------------------------------------
# 0. 契约：15 个入口 f(1) 都返回带 ok 的 dict
# ---------------------------------------------------------------------------

ENTRY_NAMES = [
    "ntm_three_way", "ntm_attach_hash", "ntm_conflict_copy", "ntm_queue_journal",
    "ntm_cursor_token", "ntm_tombstone", "load_notemerge", "build_notemerge",
    "render_notemerge", "validate_notemerge", "metrics_notemerge", "audit_notemerge",
    "fallback_notemerge", "determinism_notemerge", "replay_notemerge",
]


@pytest.mark.parametrize("name", ENTRY_NAMES)
def test_seed_entries_return_ok_dict(name):
    result = getattr(mod, name)(1)
    assert isinstance(result, dict)
    assert result.get("ok", True) is True


# ---------------------------------------------------------------------------
# 1. 字符级三方归并：同一段落两处不相交修改都保留
# ---------------------------------------------------------------------------

def test_three_way_seed_scenario_preserves_both_edits():
    r = mod.ntm_three_way(1)
    assert r["requirement_met"] is True
    assert r["conflict_count"] == 0
    assert r["both_changes_preserved"] is True
    assert r["merged"] == r["expected_merged"]
    assert "七点半" in r["merged"] and "西山地铁站B口" in r["merged"]
    assert "雨衣" in r["merged"]
    # 旧的时间戳后写覆盖确实会丢一端
    assert r["lww_lost_markers"]
    assert r["suite_passed"] is True


def test_three_way_direct_positional_and_dict():
    base = "同一段开头，中间一处，结尾一处。"
    left = "同一段开头，中间被A改了，结尾一处。"
    right = "同一段开头，中间一处，结尾被B补了。"
    r1 = mod.ntm_three_way(base, left, right)
    assert r1["conflict_count"] == 0
    assert "被A改了" in r1["merged"] and "被B补了" in r1["merged"]

    r2 = mod.ntm_three_way({"base": "abcdef", "left": "aXcdef", "right": "abcdeY"})
    assert r2["ok"] and "X" in r2["merged"] and "Y" in r2["merged"]


def test_three_way_true_overlap_reports_conflict_markers():
    r = mod.char_three_way_merge("abcdef", "aXXdef", "abYYef")
    assert len(r["conflicts"]) == 1
    assert "<<<<<<<" in r["merged"] and "XX" in r["merged"] and "YY" in r["merged"]


def test_three_way_adjacent_independent_edits_auto_merge():
    r = mod.char_three_way_merge("一二三四", "A二三四", "一B三四")
    assert r["conflicts"] == []
    assert "A" in r["merged"] and "B" in r["merged"]


# ---------------------------------------------------------------------------
# 2. 附件按内容哈希占位
# ---------------------------------------------------------------------------

def test_attach_seed_flow_no_broken_after_reconnect():
    r = mod.ntm_attach_hash(1)
    assert r["requirement_met"] is True
    assert len(r["hash"]) == 64
    assert r["placeholder"] == f"{{{{attach:sha256:{r['hash']}}}}}"
    assert r["body"].count("{{attach:sha256:") == 1
    assert "/tmp/" not in r["body"]
    assert r["reconnect_ok"] is True and r["broken_images"] == 0
    assert r["dedup"] is True and r["content_change_new_hash"] is True
    # 旧临时路径流程在清理后必然裂图
    assert r["legacy_broken_images"] >= 1


def test_attach_content_hash_plain_text_and_bytes():
    assert mod.ntm_attach_hash("hello")["hash"] == \
        hashlib.sha256("hello".encode()).hexdigest()
    payload = b"\x89PNG\r\n\x1a\n-bytes"
    r = mod.ntm_attach_hash({"content": payload, "name": "a.png"})
    assert r["hash"] == hashlib.sha256(payload).hexdigest()
    assert r["placeholder"].startswith("{{attach:sha256:")


def test_content_addressed_store_reopen_resolves():
    with tempfile.TemporaryDirectory() as td:
        store = mod.ContentAddressedStore(root=td)
        data = mod._tiny_png(3)
        rec = store.put(data, name="图.png", mime="image/png")
        body = f"图：{rec['placeholder']}"
        rendered, unresolved = store.render_body(body)
        assert unresolved == [] and rec["uri"] in rendered
        store.complete_upload(rec["digest"])

        reopened = mod.ContentAddressedStore.reopen(td)
        body2, unresolved2 = reopened.render_body(body)
        refs = reopened.referenced_images(body2)
        path_refs = [t for k, t in refs if k == "path"]
        assert unresolved2 == []
        assert all(os.path.exists(os.path.join(td, ref)) for ref in path_refs)


# ---------------------------------------------------------------------------
# 3. 冲突副本按冲突标识唯一化
# ---------------------------------------------------------------------------

def test_conflict_seed_names_unique_and_contents_preserved():
    r = mod.ntm_conflict_copy(1)
    assert r["requirement_met"] is True
    assert r["names_unique"] is True and r["collision_count"] == 0
    names = r["copy_names"]
    assert any("cf-demo-0001" in n and "项目周报" in n for n in names)
    assert any("cf-demo-0002" in n and "项目周报" in n for n in names)
    assert r["both_copies_preserved"] is True
    assert r["rename_safe"] is True
    # 旧的标题命名法在同标题下撞名并覆盖第一条
    assert r["legacy_collision"] is True
    assert "cf-demo-0001" in r["legacy_overwritten"]


def test_conflict_batch_same_title_distinct_ids():
    r = mod.ntm_conflict_copy([
        {"title": "同名", "conflict_id": "cf-a", "left": "A", "right": "B"},
        {"title": "同名", "conflict_id": "cf-b", "left": "C", "right": "D"},
    ])
    assert r["names_unique"] is True and r["collision_count"] == 0
    assert r["copy_names"][0] != r["copy_names"][1]
    assert mod.conflict_copy_name("会议纪要", "cf-zzz").endswith(
        "__conflict-cf-zzz.md")


# ---------------------------------------------------------------------------
# 4. 队列按事务日志恢复
# ---------------------------------------------------------------------------

def test_queue_seed_two_crash_rounds():
    r = mod.ntm_queue_journal(1)
    assert r["requirement_met"] is True
    assert r["all_ops_recovered"] is True and r["recovered_count"] == 5
    assert r["lost_count"] == 0 and r["order_preserved"] is True
    assert r["pending_after_second_crash"] == ["op-0003", "op-0004", "op-0005"]
    assert r["idempotent"] is True
    assert r["legacy_lost_count"] == 5  # 纯内存队列被杀全丢


def test_queue_list_input_and_file_wal_recovery():
    r = mod.ntm_queue_journal([{"op_id": "a"}, {"op_id": "b"}])
    assert r["all_ops_recovered"] is True and r["recovered_ids"] == ["a", "b"]

    with tempfile.TemporaryDirectory() as td:
        path = os.path.join(td, "q.jsonl")
        q = mod.SyncQueue(mod.TransactionJournal(path))
        q.enqueue({"op_id": "z1"})
        q.enqueue({"op_id": "z2"})
        del q
        q2 = mod.SyncQueue(mod.TransactionJournal.recover(path))
        assert q2.pending_ids() == ["z1", "z2"]
        q2.ack("z1")
        del q2
        q3 = mod.SyncQueue(mod.TransactionJournal.recover(path))
        assert q3.pending_ids() == ["z2"]


# ---------------------------------------------------------------------------
# 5. 游标按不透明令牌透传
# ---------------------------------------------------------------------------

def test_cursor_seed_full_coverage_with_opaque_tokens():
    r = mod.ntm_cursor_token(1)
    assert r["requirement_met"] is True
    assert r["page_count"] == 3
    assert r["all_ids"] == [f"note-{i:03d}" for i in range(25)]
    assert r["missing_ids"] == [] and r["duplicate_ids"] == []
    assert r["verbatim_passthrough"] is True
    assert r["tokens_are_opaque_strings"] is True
    assert r["client_decoded_token"] is False
    assert r["legacy_missing_count"] >= 1  # 旧序号误用确实漏项


def test_cursor_custom_items_and_token_roundtrip():
    items = [{"id": f"x{i}"} for i in range(7)]
    r = mod.ntm_cursor_token({"items": items, "page_size": 3})
    assert r["complete"] is True and r["page_count"] == 3
    assert r["all_ids"] == [f"x{i}" for i in range(7)]

    page1 = mod.ntm_cursor_token({"items": items, "page_size": 3})
    token = page1["cursors"][0]
    verified = mod.ntm_cursor_token(token)
    assert verified["valid"] is True and verified["token"] == token

    bad = mod.ntm_cursor_token(token[:-4] + "0000")
    assert bad["ok"] is False

    p1 = mod.paginate_items(items, 3)
    p2 = mod.paginate_items(items, 3, p1["next_cursor"])
    assert p2["ids"] == ["x3", "x4", "x5"]


# ---------------------------------------------------------------------------
# 6. 删除按墓碑同步
# ---------------------------------------------------------------------------

def test_tombstone_seed_blocks_resurrection_and_propagates():
    r = mod.ntm_tombstone(1)
    assert r["requirement_met"] is True
    assert r["tombstone_count"] == 2
    assert r["deleted_ids"] == ["note-009", "note-010"]
    assert r["blocked_resurrections"] == 2
    assert r["tombstones_synced"] is True
    assert "note-009" not in r["b_live_note_ids"]
    assert r["explicit_recreate_allowed"] is True
    assert r["legacy_resurrected"] is True


def test_tombstone_request_guard():
    r = mod.ntm_tombstone({
        "deletes": [{"note_id": "n1", "rev": 5, "ts": 500}],
        "incoming_notes": [{"id": "n1", "rev": 2, "updated_at": 200},
                           {"id": "n2", "rev": 1}],
    })
    assert r["blocked_resurrections"] == 1
    assert r["tombstone_count"] == 1


# ---------------------------------------------------------------------------
# 7. 管线入口联动
# ---------------------------------------------------------------------------

def test_build_render_validate_metrics_audit():
    b = mod.build_notemerge(1)
    assert b["all_subsystems_wired"] is True
    assert all(b[k] for k in ("char_three_way_wired", "attach_hash_placeholder_wired",
                              "conflict_id_unique_wired", "journal_recovery_wired",
                              "opaque_cursor_wired", "tombstone_sync_wired"))

    rendered = mod.render_notemerge(b)
    assert rendered["length_preserved"] is True
    assert "note-001" in rendered["rendered"]

    v = mod.validate_notemerge(b)
    assert v["valid_config"] is True and v["bad_config_rejected"] is True and v["ok"] is True
    assert mod.validate_notemerge({"page_size": 0})["valid_config"] is False

    m = mod.metrics_notemerge(b)
    assert m["all_requirements_met"] is True and m["met_count"] == 6

    a = mod.audit_notemerge(1)
    assert a["all_stages_ran"] is True and a["ok"] is True and a["event_count"] == 11
    assert all(e["status"] == "ok" for e in a["events"])


def test_fallback_structured_errors_and_determinism():
    fb = mod.fallback_notemerge(1)
    assert fb["all_safe"] is True and fb["all_errors_structured"] is True
    assert all(p["structured"] for p in fb["error_probes"])

    d = mod.determinism_notemerge(1)
    assert d["deterministic"] is True and d["mismatches"] == [] and d["runs"] >= 4


def test_replay_canonical_and_event_stream():
    rp = mod.replay_notemerge(1)
    assert rp["all_scenarios_passed"] is True and rp["passed"] == 6

    ev = mod.replay_notemerge(events=[
        {"type": "note_upsert", "note": {"id": "e1"}},
        {"type": "note_delete", "note_id": "e1", "rev": 1},
        {"type": "note_upsert", "note": {"id": "e1", "rev": 0}},
        {"type": "merge", "base": "abcdef", "left": "aXXdef", "right": "abYYef"},
        {"type": "page", "items": [1, 2, 3, 4], "page_size": 2},
    ])
    assert ev["ok"] is True and ev["replayed"] == 5
    assert ev["results"][2]["result"]["accepted"] is False
    assert ev["results"][3]["result"]["conflict_count"] == 1
    assert len(ev["results"][4]["result"]["ids"]) == 2


def test_load_accepts_json_string_and_path():
    ld = mod.load_notemerge('{"page_size": 5, "seed": 2}')
    assert ld["ok"] and ld["config"]["page_size"] == 5 and ld["config"]["seed"] == 2
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as fh:
        fh.write('{"seed": 7, "page_size": 20}')
        path = fh.name
    try:
        lf = mod.load_notemerge(path)
        assert lf["config"]["seed"] == 7 and lf["config"]["page_size"] == 20
    finally:
        os.unlink(path)
