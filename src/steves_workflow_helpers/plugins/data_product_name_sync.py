"""DataHub Action: mirror a data product's name into a structured property on its assets.

When an asset is added to a data product, the product's name is added to the structured property
you configure on that asset. When the asset is removed, the name is removed again. Only that
product's name is touched, so an asset in several data products keeps one value per product. If a
data product is renamed, the old name is replaced on every asset it still holds.

The structured property must already exist, accept string values, and list the asset types you
expect (datasets, containers, ...). Give it multiple cardinality if assets can be in more than one
data product. Assets of a type the property does not allow are skipped and logged.

Recipe::

    name: data_product_name_sync
    source:
      type: datahub-cloud
      config:
        topics: ["MetadataChangeLog_Versioned_v1"]
    filter:
      event_type: MetadataChangeLogEvent_v1
      event:
        entityType: dataProduct
        aspectName: dataProductProperties
    action:
      type: data_product_name_sync
      config:
        structured_property: dataProducts     # a qualified name or a full urn
        dry_run: true

The action only writes structured properties on assets, never ``dataProductProperties``, so its own
writes cannot trigger it again.
"""

from __future__ import annotations

import json
import logging
from typing import Any, List, Optional, Set

from pydantic import Field

from datahub.configuration.common import ConfigModel
from datahub.emitter.mcp_patch_builder import MetadataPatchProposal
from datahub.metadata.schema_classes import (
    DataProductPropertiesClass,
    GenericAspectClass,
    MetadataChangeLogClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
)
from datahub.specific.aspect_helpers.structured_properties import HasStructuredPropertiesPatch
from datahub.utilities.urns.structured_properties_urn import make_structured_property_urn
from datahub_actions.action.action import Action
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.event.event_registry import METADATA_CHANGE_LOG_EVENT_V1_TYPE
from datahub_actions.pipeline.pipeline_context import PipelineContext

logger = logging.getLogger(__name__)

STRING_TYPE_URN = "urn:li:dataType:datahub.string"
ENTITY_TYPE_URN_PREFIX = "urn:li:entityType:datahub."
# Assignments written by an automation carry an attribution source; ours do not, so we only ever
# read and replace the unattributed entry and leave attributed ones alone.
NO_SOURCE = ""


class DataProductNameSyncConfig(ConfigModel):
    structured_property: str = Field(
        min_length=1,
        description=(
            "The structured property that holds data product names, as a qualified name "
            "(e.g. 'dataProducts') or a full urn. It must already exist."
        ),
    )
    dry_run: bool = Field(
        default=False, description="Log what would change without writing anything."
    )


class _StructuredPropertyPatch(HasStructuredPropertiesPatch, MetadataPatchProposal):
    """A structured-property patch for an asset of any type."""


def _properties(aspect: Optional[GenericAspectClass]) -> DataProductPropertiesClass:
    if aspect is None:
        return DataProductPropertiesClass()
    return DataProductPropertiesClass.from_obj(json.loads(aspect.value))


def product_name(properties: DataProductPropertiesClass, product_urn: str) -> str:
    """The data product's display name, or the last part of its urn when it has none."""
    return properties.name or product_urn.rsplit(":", 1)[-1]


class DataProductNameSyncAction(Action):
    def __init__(self, config: DataProductNameSyncConfig, ctx: PipelineContext) -> None:
        self.config = config
        if ctx.graph is None:
            raise ValueError("data_product_name_sync needs a DataHub connection (`datahub:` block)")
        self.graph: Any = ctx.graph.graph
        self.property_urn = make_structured_property_urn(config.structured_property)
        self.single_valued = False
        self.allowed_entity_types: Optional[Set[str]] = None
        self._load_definition()

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "DataProductNameSyncAction":
        return cls(DataProductNameSyncConfig.model_validate(config_dict or {}), ctx)

    def _load_definition(self) -> None:
        definition = self.graph.get_aspect(self.property_urn, StructuredPropertyDefinitionClass)
        if definition is None:
            raise ValueError(
                f"structured property {self.property_urn} does not exist; create it first "
                "(string values, with the asset types you want it on)"
            )
        if definition.valueType != STRING_TYPE_URN:
            logger.warning(
                "%s has value type %s, not string; writing data product names will fail",
                self.property_urn,
                definition.valueType,
            )
        self.single_valued = str(definition.cardinality or "SINGLE").upper() == "SINGLE"
        if self.single_valued:
            logger.warning(
                "%s is single-valued: an asset in several data products keeps only the name of "
                "the last one added. Make it multiple-valued to keep every name.",
                self.property_urn,
            )
        self.allowed_entity_types = set(definition.entityTypes or [])

    def act(self, event: EventEnvelope) -> None:
        if event.event_type != METADATA_CHANGE_LOG_EVENT_V1_TYPE:
            return
        mcl = event.event
        if not isinstance(mcl, MetadataChangeLogClass):
            return
        if mcl.entityType != "dataProduct" or mcl.aspectName != "dataProductProperties":
            return
        if mcl.entityUrn is None:
            return

        product_urn = mcl.entityUrn
        current_props = _properties(mcl.aspect)
        previous_props = _properties(mcl.previousAspectValue)
        current = {a.destinationUrn for a in current_props.assets or []}
        previous = {a.destinationUrn for a in previous_props.assets or []}
        # A deleted product has no current aspect; its last name is the one to take off its assets.
        name = product_name(
            current_props if mcl.aspect is not None else previous_props, product_urn
        )

        for asset in sorted(current - previous):
            self._change(asset, name, product_urn, add=True)
        for asset in sorted(previous - current):
            self._change(asset, name, product_urn, add=False)

        old_name = product_name(previous_props, product_urn) if previous_props.name else None
        if mcl.aspect is not None and old_name and old_name != name:
            for asset in sorted(current & previous):
                self._rename(asset, old_name, name, product_urn)

    def _allowed(self, asset_urn: str) -> bool:
        if not self.allowed_entity_types:
            return True
        entity_type = asset_urn.split(":")[2] if asset_urn.count(":") >= 2 else ""
        if f"{ENTITY_TYPE_URN_PREFIX}{entity_type}" in self.allowed_entity_types:
            return True
        logger.info("Skipping %s: %s is not enabled for its entity type", asset_urn, self.property_urn)
        return False

    def _names(self, asset_urn: str) -> List[str]:
        """The names this action holds on the asset: the unattributed values of the property."""
        aspect = self.graph.get_aspect(asset_urn, StructuredPropertiesClass)
        names: List[str] = []
        for assignment in (aspect.properties if aspect else None) or []:
            if assignment.propertyUrn != self.property_urn:
                continue
            if assignment.attribution is not None and assignment.attribution.source:
                continue
            names.extend(v for v in assignment.values if isinstance(v, str))
        return names

    def _change(self, asset_urn: str, name: str, product_urn: str, *, add: bool) -> None:
        if not self._allowed(asset_urn):
            return
        try:
            names = self._names(asset_urn)
            if not add:
                wanted = [n for n in names if n != name]
            elif self.single_valued:
                wanted = [name]
            elif name in names:
                wanted = names
            else:
                wanted = [*names, name]
            self._write(asset_urn, names, wanted, f"{'add' if add else 'remove'} '{name}'", product_urn)
        except Exception:
            logger.warning(
                "Could not %s '%s' on %s for %s",
                "add" if add else "remove",
                name,
                asset_urn,
                product_urn,
                exc_info=True,
            )

    def _rename(self, asset_urn: str, old: str, new: str, product_urn: str) -> None:
        if not self._allowed(asset_urn):
            return
        try:
            names = self._names(asset_urn)
            if old not in names:
                return
            wanted = [new if n == old else n for n in names]
            wanted = list(dict.fromkeys(wanted))
            self._write(asset_urn, names, wanted, f"rename '{old}' to '{new}'", product_urn)
        except Exception:
            logger.warning(
                "Could not rename '%s' to '%s' on %s for %s",
                old,
                new,
                asset_urn,
                product_urn,
                exc_info=True,
            )

    def _write(
        self, asset_urn: str, current: List[str], wanted: List[str], what: str, product_urn: str
    ) -> None:
        if wanted == current:
            return
        logger.info(
            "%s%s on %s for %s: %s -> %s",
            "[dry run] " if self.config.dry_run else "",
            what,
            asset_urn,
            product_urn,
            current,
            wanted,
        )
        if self.config.dry_run:
            return
        patch = _StructuredPropertyPatch(asset_urn)
        if wanted:
            patch.set_structured_property(self.property_urn, list(wanted), NO_SOURCE)
        else:
            patch.remove_structured_property(self.property_urn, NO_SOURCE)
        self.graph.emit_mcps(patch.build())

    def close(self) -> None:
        pass
