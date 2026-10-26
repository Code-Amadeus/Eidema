"""Maintenance shares the exact core owner and never opens SQLite."""
import pytest
from eidema import MemoryConflict, MemoryStore, MemoryValidationError, source_policy_recovery_owner


def test_recovery_owner_refuses_missing_and_in_memory(tmp_path):
    for path in (tmp_path / "missing.sqlite3", ":memory:"):
        with pytest.raises(MemoryValidationError, match="existing_file_store"):
            with source_policy_recovery_owner(path):
                pass
    assert not list(tmp_path.iterdir())


def test_recovery_owner_preserves_even_unreadable_core_and_excludes_live_store(tmp_path):
    path = tmp_path / "core.sqlite3"
    with MemoryStore(path):
        with pytest.raises(MemoryConflict, match="store_already_owned"):
            with source_policy_recovery_owner(path):
                pass
    original = path.read_bytes()
    with source_policy_recovery_owner(path) as target:
        assert target == path.resolve()
        with pytest.raises(MemoryConflict, match="store_already_owned"):
            MemoryStore(path)
        assert path.read_bytes() == original
    path.write_bytes(b"unreadable core; maintenance must not initialize")
    with source_policy_recovery_owner(path):
        assert path.read_bytes() == b"unreadable core; maintenance must not initialize"
