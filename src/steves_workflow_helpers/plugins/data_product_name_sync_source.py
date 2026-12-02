"""Ingestion source that runs the ``data_product_name_sync`` action as a long-lived pipeline.

Same shape as ``schema-membership-sync``: create an ingestion source with this recipe and put this
package's zip in Extra Pip Libraries (see ``examples/data_product_name_sync_source.yaml``)::

    source:
      type: data-product-name-sync
      config:
        structured_property: dataProducts
        dry_run: true
"""

from __future__ import annotations

from typing import Any, Dict

from pydantic import Field

from steves_workflow_helpers.plugins.data_product_name_sync import DataProductNameSyncConfig
from steves_workflow_helpers.plugins.schema_membership_sync_source import (
    McLActionSource,
    build_mcl_pipeline_config,
)

DEFAULT_PIPELINE_NAME = "data-product-name-sync"


class DataProductNameSyncSourceConfig(DataProductNameSyncConfig):
    pipeline_name: str = Field(
        default=DEFAULT_PIPELINE_NAME,
        description=(
            "datahub-actions pipeline name. The Events API stores its read position under this "
            "name, so keep it stable and unique per running copy."
        ),
    )
    cloud_events: Dict[str, Any] = Field(
        default_factory=dict,
        description="Overrides for the datahub-cloud event source (lookback_days, reset_offsets, ...).",
    )


def build_pipeline_config(
    config: DataProductNameSyncSourceConfig, datahub: Dict[str, Any] | None
) -> Dict[str, Any]:
    """The datahub-actions pipeline recipe that this source runs."""
    return build_mcl_pipeline_config(
        pipeline_name=config.pipeline_name,
        action_type="data_product_name_sync",
        action_config={
            "structured_property": config.structured_property,
            "dry_run": config.dry_run,
        },
        cloud_events=config.cloud_events,
        datahub=datahub,
    )


class DataProductNameSyncSource(McLActionSource):
    label = "data-product-name-sync"

    @classmethod
    def create(cls, config_dict: dict, ctx: Any) -> "DataProductNameSyncSource":
        return cls(DataProductNameSyncSourceConfig.model_validate(config_dict or {}), ctx)

    def pipeline_config(self, datahub: Dict[str, Any]) -> Dict[str, Any]:
        return build_pipeline_config(self.config, datahub)
