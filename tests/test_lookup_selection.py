"""Selector groups must survive packing and the Host's one supplemental read."""
import json

import pytest

from eidema import LookupEngine, SourceContent, SourceSpan
from eidema.lookup import RankedLookup, apply_excerpt_choice, requested_pins
from test_retrieval import ACCESS, cache, setup as setup


def select(setup, costs, groups, *, extra=None, unresolved=()):
    store, maintenance, _, retrieval = setup
    pins, refs = {}, {}
    for name in costs:
        pins[name], refs[name] = cache(
            maintenance, retrieval, name, SourceSpan("synthetic-host", name, 1), recorded=1000)

    class Originals:
        def view(self, access):
            return self

        def authorized(self):
            return True

        def pin(self, item):
            return pins[item.source.record_key]

        def read(self, pin, **limits):
            return SourceContent(pin.source, pin.source.record_key, "user", "author")

        def position(self, pin):
            return pin.source.record_key, 0

        def recorded_offset(self, pin):
            return 0

        def verify_reads(self, access, reads, view, *, purpose, record_watches):
            store.capture_read_set(access, sources=reads.sources, now_ms=2000, purpose=purpose)
            return ()

    def count(raw):
        return sum(costs[row["text"]] for row in json.loads(raw)["records"])

    engine = LookupEngine(store, Originals(), clock=lambda: 2000, choice_prompts=("select", "excerpts"))
    ranked = RankedLookup(tuple(ref for key, ref in refs.items() if key != extra),
                          {"budget_omitted": 0}, {"status": "known", "utc": "1970-01-01T00:00:02Z"},
                          SourceSpan("synthetic-host", "question", 1))
    choices = []
    baseline = engine.assemble(ACCESS, ranked, counter=count, method="weights",
                               _original_choice=("question", choices))
    choice, = choices
    names = {pin.source.record_key: alias for alias, pin in choice.aliases.items()}
    proposal = {"groups": [[names[key] for key in group] for group in groups]}
    if unresolved:
        proposal["unresolved"] = [names[key] for key in unresolved]
    selected = apply_excerpt_choice(engine, ACCESS, baseline, choice, json.dumps(proposal), count, "weights")

    def supplement(action, result=extra):
        results = (retrieval.detail(ACCESS, refs[result]),) if result else ()
        updated, _ = engine.supplement(ACCESS, selected.pack, selected.read_set, action, results,
                                       payload=selected.payload, counter=count, method="weights",
                                       user_requested=True)
        return updated

    return selected, supplement


def records(assembly):
    return "".join(row["text"] for row in assembly.payload["records"])


@pytest.mark.parametrize("groups, release, expected", [
    (["AB", "C"], "A", None),       # Same records and order as the baseline.
    (["AB", "BC"], "B", None),      # Shared source.
    (["AB", "BC"], "C", None),      # Non-shared end of an overlapping group.
    (["C", "AB"], "B", None),       # Selector reordered the sources.
    (["AB", "C"], "C", "ABX"),      # A genuinely independent source can make room.
    (["AB", "C", "CD"], "C", "ABX"),  # CD was never delivered as a group.
])
def test_release_cannot_split_a_complete_selection(setup, groups, release, expected):
    selected, supplement = select(setup, dict(A=300, B=300, C=300, D=900, X=800), groups, extra="X")
    group = next(g for g in selected.pack.groups if g.reference.source.record_key == release)
    updated = supplement({"query": "extra", "release_group": group.group_id})
    if expected is None:
        assert updated is None
    else:
        assert records(updated) == expected
        assert set(selected.read_set.sources) <= set(updated.read_set.sources)


@pytest.mark.parametrize("groups", [["BC", "DE"], ["DE", "BC"], ["A", "BC", "DE"]])
def test_defer_first_deliverable_whole_group(setup, groups):
    # Neither BC nor DE fits the first packet. Only ADE fits the follow-up.
    selected, supplement = select(setup, dict(A=100, B=850, C=850, D=550, E=550), groups)
    assert records(selected) == "A"
    updated = supplement(None)
    assert records(updated) == "ADE"
    assert not updated.pack.deferred_group
    assert set(selected.read_set.sources) <= set(updated.read_set.sources)


def test_no_deliverable_selection_preserves_the_baseline(setup):
    selected, _ = select(setup, dict(A=100, B=850, C=850, D=800, E=800), ["BC", "DE"])
    assert records(selected) == "AB"
    assert not selected.pack.deferred_group


@pytest.mark.parametrize("ranking", ["ABC", "BAC", "CAB"])
@pytest.mark.parametrize("independent", ["D", ""])
def test_only_independent_records_can_seed_a_deferred_group(setup, independent, ranking):
    # The baseline includes A and one member of BC, in either order.
    costs = {key: 550 if key in "BC" else 100 for key in ranking + independent}
    selected, supplement = select(setup, costs, ["BC"], unresolved="A")
    assert records(selected) == independent
    updated = supplement(None)
    assert records(updated) == independent + "BC"
    assert {pin.source.record_key for pin in updated.read_set.sources} == set(costs)


@pytest.mark.parametrize("prefix, group", [("", "BCDEFGHI"), ("A", "BCDEFGH")])
def test_deferred_read_can_deliver_exactly_eight_originals(setup, prefix, group):
    costs = dict.fromkeys(prefix + group, 160)
    selected, supplement = select(setup, costs, [group])
    assert records(selected) == prefix
    updated = supplement(None)
    assert records(updated) == prefix + group
    assert updated.payload["coverage"]["context_budget"]["used_tokens"] == 1280


def test_prefix_counts_toward_the_eight_original_followup_limit(setup):
    # All nine would fit in 1,440 tokens. The independent prefix takes one slot.
    selected, _ = select(setup, dict.fromkeys("ABCDEFGHI", 160), ["BCDEFGHI"])
    assert not selected.pack.deferred_group
    assert records(selected) == "ABCDEF"


def test_selector_eight_original_limit_counts_distinct_ids_and_skips_whole_groups():
    aliases = {key: key for key in "ABCDEFGHI"}
    proposal = json.dumps({"groups": [list("ABCDEFG"), ["G", "H", "I"], ["G", "I"]]})
    assert requested_pins(proposal, aliases) == tuple("ABCDEFGI")


def test_unresolved_original_can_still_be_found_by_a_new_query(setup):
    selected, supplement = select(setup, dict(A=200, B=300, C=800), ["B"], unresolved="A")
    assert records(selected) == "B"
    assert records(supplement({"query": "other subject"}, result="A")) == "BA"


@pytest.mark.parametrize("groups", [[], ["A"], ["BC"]])
def test_unresolved_does_not_filter_the_baseline_on_fallback(setup, groups):
    # Empty proposal, contradictory proposal, or no deliverable whole group.
    selected, _ = select(setup, dict(A=100, B=850, C=850), groups, unresolved="A")
    assert records(selected) == "AB"
    assert not selected.pack.deferred_group
