import pytest
import cross.notemerge as mod

CASES = [
    ("ntm_three_way", (1,)),
    ("ntm_attach_hash", (1,)),
    ("ntm_conflict_copy", (1,)),
    ("ntm_queue_journal", (1,)),
    ("ntm_cursor_token", (1,)),
    ("ntm_tombstone", (1,)),
    ("load_notemerge", (1,)),
    ("build_notemerge", (1,)),
    ("render_notemerge", (1,)),
    ("validate_notemerge", (1,)),
    ("metrics_notemerge", (1,)),
    ("audit_notemerge", (1,)),
    ("fallback_notemerge", (1,)),
    ("determinism_notemerge", (1,)),
    ("replay_notemerge", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
