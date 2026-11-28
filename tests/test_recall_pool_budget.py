"""Internal candidate quotas are independent of the final Host prompt budget."""
import pytest
from eidema import AccessScope, MemoryScope, MemoryStore, MemoryValidationError


def test_full_bounded_pool_includes_text_and_condition_without_early_character_loss(tmp_path):
    access = AccessScope("synthetic-user", "character")
    scope = MemoryScope("character", access.user_id, access.character_id)
    with MemoryStore(tmp_path / "pool.sqlite3", max_text_chars=32768) as store:
        for index in range(16):
            prefix = f"pooltag item{index} "
            store.remember(access,scope,text=prefix+"x"*(32768-len(prefix)),
                condition="c"*4096,operation_id=f"save-{index}",item_id="item",now_ms=1)
        budget = 16*(32768+4096)
        result = store.recall(access,"pooltag",now_ms=2,limit=16,max_chars=budget)
        assert len(result.candidates) == 16 and result.coverage.budget_omitted == 0
        assert sum(len(item.text)+len(item.condition) for item in result.candidates) == budget
        current = store.revalidate(access,result.candidates,now_ms=2,limit=16,max_chars=budget)
        assert len(current.candidates) == 16 and current.coverage.budget_omitted == 0
        assert store.recall(access,"pooltag",now_ms=2,limit=16,max_chars=1_000_000).candidates
        for call in (lambda:store.recall(access,"pooltag",now_ms=2,max_chars=1_000_001),
                lambda:store.revalidate(access,result.candidates,now_ms=2,max_chars=1_000_001)):
            with pytest.raises(MemoryValidationError):
                call()
