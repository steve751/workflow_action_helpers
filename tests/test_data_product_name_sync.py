from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, Dict, Iterable, List, Optional

import pytest

pytest.importorskip("datahub_actions")

from datahub.metadata.schema_classes import (  # noqa: E402
    DataProductAssociationClass,
    DataProductPropertiesClass,
    GenericAspectClass,
    MetadataChangeLogClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
    StructuredPropertyValueAssignmentClass,
)
from datahub_actions.event.event_envelope import EventEnvelope  # noqa: E402
from datahub_actions.event.event_registry import (  # noqa: E402
    ENTITY_CHANGE_EVENT_V1_TYPE,
    METADATA_CHANGE_LOG_EVENT_V1_TYPE,
)
from pydantic import ValidationError  # noqa: E402

from steves_workflow_helpers.plugins.data_product_name_sync import (  # noqa: E402
    DataProductNameSyncAction,
    DataProductNameSyncConfig,
)

PRODUCT = "urn:li:dataProduct:sales"
PROPERTY = "urn:li:structuredProperty:dataProducts"
STRING = "urn:li:dataType:datahub.string"
TABLE = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.t1,PROD)"
TABLE2 = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.t2,PROD)"
SCHEMA = "urn:li:container:schema_a"
CHART = "urn:li:chart:(looker,c1)"


def definition(cardinality: str = "MULTIPLE", entity_types: Optional[List[str]] = None) -> Any:
    return StructuredPropertyDefinitionClass(
        qualifiedName="dataProducts",
        valueType=STRING,
        entityTypes=entity_types
        or ["urn:li:entityType:datahub.dataset", "urn:li:entityType:datahub.container"],
        cardinality=cardinality,
    )


def assignment(values: List[Any], source: Optional[str] = None) -> StructuredPropertyValueAssignmentClass:
    from datahub.metadata.schema_classes import MetadataAttributionClass

    attribution = (
        MetadataAttributionClass(time=0, actor="urn:li:corpuser:x", source=source)
        if source
        else None
    )
    return StructuredPropertyValueAssignmentClass(
        propertyUrn=PROPERTY, values=values, attribution=attribution
    )


class FakeGraph:
    def __init__(self, definition_: Any = "default") -> None:
        self.definitions: Dict[str, Any] = {
            PROPERTY: definition() if definition_ == "default" else definition_
        }
        self.held: Dict[str, List[StructuredPropertyValueAssignmentClass]] = {}
        self.emitted: List[Any] = []

    def hold(self, asset: str, *values: str) -> None:
        self.held[asset] = [assignment(list(values))]

    def get_aspect(self, urn: str, aspect_type: type) -> Any:
        if aspect_type is StructuredPropertyDefinitionClass:
            return self.definitions.get(urn)
        assert aspect_type is StructuredPropertiesClass
        assignments = self.held.get(urn)
        return StructuredPropertiesClass(properties=assignments) if assignments else None

    def emit_mcps(self, mcps: Iterable[Any]) -> None:
        self.emitted.extend(mcps)

    def writes(self) -> Dict[str, Optional[List[str]]]:
        """asset -> the values written, or None when the property was removed."""
        result: Dict[str, Optional[List[str]]] = {}
        for mcp in self.emitted:
            assert mcp.aspectName == "structuredProperties"
            assert mcp.changeType == "PATCH"
            (op,) = json.loads(mcp.aspect.value)["patch"]
            # Values are serialized as a union: {"string": "Sales"}.
            result[mcp.entityUrn] = (
                [next(iter(v.values())) for v in op["value"]["values"]]
                if op["op"] == "add"
                else None
            )
        return result


def make_action(graph: FakeGraph, **config: Any) -> DataProductNameSyncAction:
    ctx = SimpleNamespace(graph=SimpleNamespace(graph=graph))
    return DataProductNameSyncAction.create(
        {"structured_property": "dataProducts", **config}, ctx  # type: ignore[arg-type]
    )


def aspect(urns: Iterable[str], name: Optional[str] = "Sales") -> GenericAspectClass:
    props = DataProductPropertiesClass(
        name=name, assets=[DataProductAssociationClass(destinationUrn=u) for u in urns]
    )
    return GenericAspectClass(
        value=json.dumps(props.to_obj()).encode(), contentType="application/json"
    )


def mcl_event(
    current: Optional[Iterable[str]],
    previous: Optional[Iterable[str]] = None,
    *,
    name: Optional[str] = "Sales",
    previous_name: Optional[str] = "Sales",
    entity_type: str = "dataProduct",
    aspect_name: str = "dataProductProperties",
) -> EventEnvelope:
    mcl = MetadataChangeLogClass(
        entityType=entity_type,
        entityUrn=PRODUCT,
        changeType="UPSERT" if current is not None else "DELETE",
        aspectName=aspect_name,
        aspect=aspect(current, name) if current is not None else None,
        previousAspectValue=aspect(previous, previous_name) if previous is not None else None,
    )
    return EventEnvelope(METADATA_CHANGE_LOG_EVENT_V1_TYPE, mcl, {})


def test_adding_an_asset_adds_the_product_name() -> None:
    graph = FakeGraph()
    make_action(graph).act(mcl_event([TABLE, SCHEMA], previous=[]))
    assert graph.writes() == {TABLE: ["Sales"], SCHEMA: ["Sales"]}


def test_a_second_product_name_is_appended_not_replacing_the_first() -> None:
    graph = FakeGraph()
    graph.hold(TABLE, "Finance")
    make_action(graph).act(mcl_event([TABLE], previous=[]))
    assert graph.writes() == {TABLE: ["Finance", "Sales"]}


def test_a_name_already_present_is_not_written_again() -> None:
    graph = FakeGraph()
    graph.hold(TABLE, "Sales")
    make_action(graph).act(mcl_event([TABLE], previous=[]))
    assert graph.emitted == []


def test_removing_an_asset_removes_only_that_products_name() -> None:
    graph = FakeGraph()
    graph.hold(TABLE, "Finance", "Sales")
    make_action(graph).act(mcl_event([], previous=[TABLE]))
    assert graph.writes() == {TABLE: ["Finance"]}


def test_removing_the_last_name_removes_the_property() -> None:
    graph = FakeGraph()
    graph.hold(TABLE, "Sales")
    make_action(graph).act(mcl_event([], previous=[TABLE]))
    assert graph.writes() == {TABLE: None}


def test_removing_an_asset_that_never_had_the_name_does_nothing() -> None:
    graph = FakeGraph()
    graph.hold(TABLE, "Finance")
    make_action(graph).act(mcl_event([], previous=[TABLE]))
    assert graph.emitted == []


def test_only_added_and_removed_assets_are_touched() -> None:
    graph = FakeGraph()
    graph.hold(TABLE2, "Sales")
    make_action(graph).act(mcl_event([TABLE, TABLE2], previous=[TABLE2, SCHEMA]))
    assert graph.writes() == {TABLE: ["Sales"]}


def test_deleting_a_product_takes_its_name_off_its_assets() -> None:
    graph = FakeGraph()
    graph.hold(TABLE, "Sales", "Finance")
    graph.hold(SCHEMA, "Sales")
    make_action(graph).act(mcl_event(None, previous=[TABLE, SCHEMA]))
    assert graph.writes() == {TABLE: ["Finance"], SCHEMA: None}


def test_renaming_a_product_replaces_the_old_name_on_its_assets() -> None:
    graph = FakeGraph()
    graph.hold(TABLE, "Finance", "Sales")
    graph.hold(TABLE2, "Other")
    make_action(graph).act(
        mcl_event([TABLE, TABLE2], previous=[TABLE, TABLE2], name="Revenue", previous_name="Sales")
    )
    assert graph.writes() == {TABLE: ["Finance", "Revenue"]}


def test_a_product_without_a_name_uses_the_urn_id() -> None:
    graph = FakeGraph()
    make_action(graph).act(mcl_event([TABLE], previous=[], name=None))
    assert graph.writes() == {TABLE: ["sales"]}


def test_assets_of_a_type_the_property_does_not_allow_are_skipped() -> None:
    graph = FakeGraph()
    make_action(graph).act(mcl_event([TABLE, CHART], previous=[]))
    assert graph.writes() == {TABLE: ["Sales"]}


def test_values_attributed_to_an_automation_are_left_alone() -> None:
    graph = FakeGraph()
    graph.held[TABLE] = [assignment(["Propagated"], source="urn:li:dataHubAction:x")]
    make_action(graph).act(mcl_event([TABLE], previous=[]))
    assert graph.writes() == {TABLE: ["Sales"]}


def test_a_single_valued_property_keeps_the_latest_name() -> None:
    graph = FakeGraph(definition("SINGLE"))
    graph.hold(TABLE, "Finance")
    make_action(graph).act(mcl_event([TABLE], previous=[]))
    assert graph.writes() == {TABLE: ["Sales"]}


def test_dry_run_writes_nothing() -> None:
    graph = FakeGraph()
    make_action(graph, dry_run=True).act(mcl_event([TABLE], previous=[]))
    assert graph.emitted == []


def test_one_failing_asset_does_not_stop_the_rest() -> None:
    graph = FakeGraph()
    real_get = graph.get_aspect

    def flaky(urn: str, aspect_type: type) -> Any:
        if urn == TABLE and aspect_type is StructuredPropertiesClass:
            raise ConnectionError("boom")
        return real_get(urn, aspect_type)

    graph.get_aspect = flaky  # type: ignore[method-assign]
    make_action(graph).act(mcl_event([TABLE, SCHEMA], previous=[]))
    assert graph.writes() == {SCHEMA: ["Sales"]}


@pytest.mark.parametrize(
    "event",
    [
        mcl_event([TABLE], previous=[], entity_type="dataset"),
        mcl_event([TABLE], previous=[], aspect_name="dataProductKey"),
        EventEnvelope(ENTITY_CHANGE_EVENT_V1_TYPE, SimpleNamespace(), {}),
    ],
)
def test_unrelated_events_are_ignored(event: EventEnvelope) -> None:
    graph = FakeGraph()
    make_action(graph).act(event)
    assert graph.emitted == []


def test_property_may_be_given_as_a_name_or_a_urn() -> None:
    graph = FakeGraph()
    assert make_action(graph).property_urn == PROPERTY
    assert make_action(graph, structured_property=PROPERTY).property_urn == PROPERTY


def test_missing_property_fails_at_start_up() -> None:
    graph = FakeGraph(definition_=None)
    with pytest.raises(ValueError, match="does not exist"):
        make_action(graph)


def test_create_requires_a_datahub_connection() -> None:
    with pytest.raises(ValueError, match="DataHub connection"):
        DataProductNameSyncAction.create(
            {"structured_property": "x"}, SimpleNamespace(graph=None)  # type: ignore[arg-type]
        )


def test_config_requires_a_property() -> None:
    with pytest.raises(ValidationError):
        DataProductNameSyncConfig.model_validate({})
    with pytest.raises(ValidationError):
        DataProductNameSyncConfig.model_validate({"structured_property": ""})
