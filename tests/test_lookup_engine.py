"""A Host with its own originals can use the SDK without an Amadeus import."""
from unittest.mock import Mock

from eidema import LookupEngine, MemoryNotFound, SourceContent
from test_retrieval import ACCESS, A, SyntheticEmbedder, cache, change, saved, setup as setup


def test_lookup_uses_one_embedding_and_preserves_both_authorities(setup):
    store, maintenance, _, retrieval = setup
    embedder = SyntheticEmbedder()
    embedder.embed_query = Mock(wraps=embedder.embed_query)
    store.configure_embedder(embedder)
    original = "前回の面接で話した内容。"
    source, reference = cache(maintenance, retrieval, original, recorded=1000)
    note = saved(store, text="面试安排已经确认。")
    retrieval.run_index_batch(access=ACCESS, references=(reference,), limit=1)
    store.run_index_batch(access=ACCESS, limit=1)

    class OriginalPort:
        def view(self, access):
            assert access == ACCESS
            return self

        def authorized(self):
            return True

        def pin(self, item):
            assert item.reference == reference
            return source

        def read(self, pin, **_limits):
            if pin != source:
                raise MemoryNotFound("unavailable_original")
            return SourceContent(A, original, "user", "author")

        def position(self, pin):
            return "native-stream", 0

        def recorded_offset(self, pin):
            return 60

        def verify_reads(self, access, reads, view, *, purpose, record_watches):
            assert view is self
            store.capture_read_set(access, sources=reads.sources, memories=reads.memories, now_ms=2000, purpose=purpose)
            return ()

        def require_fresh(self, snapshot):
            assert snapshot == ()

    engine = LookupEngine(store, OriginalPort(), clock=lambda: 2000)
    ranked = engine.rank(ACCESS, "面试", current=None, question_time={})
    assembled = engine.assemble(ACCESS, ranked, counter=len, method="synthetic-character-count")
    embedder.embed_query.assert_called_once_with("面试")
    assert assembled.read_set.sources == (source,)
    assert tuple(ref.memory_id for ref in assembled.read_set.memories) == (note.memory_id,)
    assert assembled.payload["records"][0]["text"] == original
    assert list(assembled.pack.answer_time["offsets"].values()) == [60]

    change(maintenance, action="withdraw", lookup=False, recorded=1000)
    repeated = engine.assemble(ACCESS, ranked, counter=len, method="synthetic-character-count")
    assert not repeated.read_set.sources
    assert repeated.read_set.memories == assembled.read_set.memories
