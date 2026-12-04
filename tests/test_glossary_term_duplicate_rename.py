from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest

pytest.importorskip("datahub_actions")

from datahub.metadata.schema_classes import (  # noqa: E402
    GenericAspectClass,
    GlossaryTermInfoClass,
    MetadataChangeLogClass,
)
from datahub_actions.event.event_envelope import EventEnvelope  # noqa: E402
from datahub_actions.event.event_registry import (  # noqa: E402
    ENTITY_CHANGE_EVENT_V1_TYPE,
    METADATA_CHANGE_LOG_EVENT_V1_TYPE,
)

from steves_workflow_helpers.plugins.glossary_term_duplicate_rename import (  # noqa: E402
    GlossaryTermDuplicateRenameAction,
    GlossaryTermDuplicateRenameConfig,
    duplicate_free_name,
)

NEW = "urn:li:glossaryTerm:new"
OLD = "urn:li:glossaryTerm:old"


class FakeGraph:
    def __init__(self, terms: Dict[str, str]) -> None:
        self.terms: Dict[str, str] = dict(terms)
        self.emitted: List[Any] = []

    def get_urns_by_filter(self, *, entity_types: List[str], **_: Any) -> List[str]:
        assert entity_types == ["glossaryTerm"]
        return list(self.terms)

    def get_aspect(self, urn: str, aspect_type: type) -> Any:
        assert aspect_type is GlossaryTermInfoClass
        if urn not in self.terms:
            return None
        return info(self.terms[urn])

    def emit_mcps(self, mcps: List[Any]) -> None:
        self.emitted.extend(mcps)
        for mcp in mcps:
            self.terms[mcp.entityUrn] = mcp.aspect.name

    def renamed(self) -> Dict[str, str]:
        return {m.entityUrn: m.aspect.name for m in self.emitted}


def info(name: Optional[str]) -> GlossaryTermInfoClass:
    return GlossaryTermInfoClass(definition="a definition", termSource="INTERNAL", name=name)


def aspect(name: Optional[str]) -> Optional[GenericAspectClass]:
    if name is None:
        return None
    return GenericAspectClass(
        value=json.dumps(info(name).to_obj()).encode(), contentType="application/json"
    )


def make_action(graph: FakeGraph, **config: Any) -> GlossaryTermDuplicateRenameAction:
    ctx = SimpleNamespace(graph=SimpleNamespace(graph=graph))
    return GlossaryTermDuplicateRenameAction.create(config, ctx)  # type: ignore[arg-type]


def term_event(
    name: Optional[str],
    previous: Optional[str] = None,
    *,
    urn: str = NEW,
    entity_type: str = "glossaryTerm",
    aspect_name: str = "glossaryTermInfo",
    created: bool = True,
) -> EventEnvelope:
    mcl = MetadataChangeLogClass(
        entityType=entity_type,
        entityUrn=urn,
        changeType="UPSERT",
        aspectName=aspect_name,
        aspect=aspect(name),
        previousAspectValue=None if created else aspect(previous),
    )
    return EventEnvelope(METADATA_CHANGE_LOG_EVENT_V1_TYPE, mcl, {})


@pytest.mark.parametrize(
    "name, taken, expected",
    [
        ("Customer", ["Customer"], "Customer DUPLICATE"),
        ("Customer", ["Customer", "Customer DUPLICATE"], "Customer DUPLICATE2"),
        (
            "Customer",
            ["Customer", "Customer DUPLICATE", "Customer DUPLICATE2"],
            "Customer DUPLICATE3",
        ),
        ("Customer DUPLICATE", ["Customer DUPLICATE"], "Customer DUPLICATE2"),
        ("Customer DUPLICATE2", ["Customer DUPLICATE2"], "Customer DUPLICATE3"),
        ("Customer", ["customer", "CUSTOMER duplicate"], "Customer DUPLICATE2"),
    ],
)
def test_duplicate_free_name(name: str, taken: List[str], expected: str) -> None:
    assert duplicate_free_name(name, taken) == expected


def test_new_duplicate_is_renamed_and_keeps_its_urn() -> None:
    graph = FakeGraph({OLD: "Customer", NEW: "Customer"})
    make_action(graph).act(term_event("Customer"))
    assert graph.renamed() == {NEW: "Customer DUPLICATE"}


def test_existing_suffix_is_renamed_to_the_next_number() -> None:
    graph = FakeGraph({OLD: "Customer", "urn:li:glossaryTerm:x": "Customer DUPLICATE", NEW: "Customer"})
    make_action(graph).act(term_event("Customer"))
    assert graph.renamed() == {NEW: "Customer DUPLICATE2"}


def test_matching_ignores_case_and_surrounding_spaces() -> None:
    graph = FakeGraph({OLD: "customer", NEW: " Customer "})
    make_action(graph).act(term_event(" Customer "))
    assert graph.renamed() == {NEW: " Customer DUPLICATE"}


def test_unique_name_is_left_alone() -> None:
    graph = FakeGraph({OLD: "Customer", NEW: "Order"})
    make_action(graph).act(term_event("Order"))
    assert graph.emitted == []


def test_editing_an_existing_duplicate_is_left_alone() -> None:
    graph = FakeGraph({OLD: "Customer", NEW: "Customer"})
    event = term_event("Customer", previous="Customer", created=False)
    make_action(graph).act(event)
    assert graph.emitted == []


def test_renaming_a_term_onto_an_existing_name_is_renamed() -> None:
    graph = FakeGraph({OLD: "Customer", NEW: "Orders"})
    make_action(graph).act(term_event("Customer", previous="Orders", created=False))
    assert graph.renamed() == {NEW: "Customer DUPLICATE"}


def test_second_pass_after_rename_does_nothing() -> None:
    graph = FakeGraph({OLD: "Customer", NEW: "Customer"})
    action = make_action(graph)
    action.act(term_event("Customer"))
    assert graph.terms[NEW] == "Customer DUPLICATE"

    # The rename is itself a change log event: name went from "Customer" to "Customer DUPLICATE".
    graph.emitted.clear()
    action.act(term_event("Customer DUPLICATE", previous="Customer", urn=NEW, created=False))
    assert graph.emitted == []


def test_dry_run_writes_nothing() -> None:
    graph = FakeGraph({OLD: "Customer", NEW: "Customer"})
    make_action(graph, dry_run=True).act(term_event("Customer"))
    assert graph.emitted == []


@pytest.mark.parametrize(
    "event",
    [
        term_event("Customer", urn=NEW, entity_type="dataset"),
        term_event("Customer", aspect_name="glossaryTermKey"),
        EventEnvelope(ENTITY_CHANGE_EVENT_V1_TYPE, SimpleNamespace(), {}),
    ],
)
def test_unrelated_events_are_ignored(event: EventEnvelope) -> None:
    graph = FakeGraph({OLD: "Customer", NEW: "Customer"})
    make_action(graph).act(event)
    assert graph.emitted == []


def test_config_defaults_to_writing() -> None:
    assert GlossaryTermDuplicateRenameConfig().dry_run is False


def test_missing_connection_is_an_error() -> None:
    with pytest.raises(ValueError, match="DataHub connection"):
        GlossaryTermDuplicateRenameAction.create({}, SimpleNamespace(graph=None))  # type: ignore[arg-type]
