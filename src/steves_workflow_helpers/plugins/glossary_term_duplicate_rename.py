"""DataHub Action: keep duplicate glossary term names unique by renaming the newer term.

When a glossary term is created, or renamed, to a name another glossary term already has, the term
that changed is renamed rather than removed. ``DUPLICATE`` is appended to its name (with a leading
space). If that name is taken too, the next free number is used:

    Customer        -> Customer DUPLICATE
    Customer        -> Customer DUPLICATE2   (when "Customer DUPLICATE" already exists)
    Customer DUPLICATE -> Customer DUPLICATE2

The term keeps its urn, so anything already attached to it (datasets, fields, ...) stays attached.
Only the term's display name changes.

Matching ignores case and surrounding whitespace. Only a change to the name (or a new term) is
checked, so editing the description of an existing duplicate does not rename it.

Recipe::

    name: glossary_term_duplicate_rename
    source:
      type: datahub-cloud
      config:
        topics: ["MetadataChangeLog_Versioned_v1"]
    filter:
      event_type: MetadataChangeLogEvent_v1
      event:
        entityType: glossaryTerm
        aspectName: glossaryTermInfo
    action:
      type: glossary_term_duplicate_rename
      config:
        dry_run: true

The rename is an update to ``glossaryTermInfo``, which fires this action again; the second pass
finds the name unique and does nothing, so the loop ends after one rename.
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any, Iterable, Optional

from pydantic import Field

from datahub.configuration.common import ConfigModel
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (
    GlossaryTermInfoClass,
    MetadataChangeLogClass,
)
from datahub_actions.action.action import Action
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.event.event_registry import METADATA_CHANGE_LOG_EVENT_V1_TYPE
from datahub_actions.pipeline.pipeline_context import PipelineContext

logger = logging.getLogger(__name__)

SUFFIX = " DUPLICATE"
_SUFFIX_RE = re.compile(r" DUPLICATE(\d*)$")


class GlossaryTermDuplicateRenameConfig(ConfigModel):
    dry_run: bool = Field(
        default=False, description="Log what would be renamed without writing anything."
    )


def _key(name: str) -> str:
    return name.strip().casefold()


def duplicate_free_name(name: str, taken: Iterable[str]) -> str:
    """Return a name based on ``name`` that is not in ``taken`` (compared ignoring case).

    ``name`` is assumed to already be taken. The suffix is `` DUPLICATE``, then ``DUPLICATE2``,
    ``DUPLICATE3``, ... If ``name`` already ends in `` DUPLICATE<n>`` the counter starts after it.
    """
    taken_keys = {_key(t) for t in taken}
    stem = name.rstrip()
    number = 1
    match = _SUFFIX_RE.search(stem)
    if match:
        stem = stem[: match.start()]
        number = int(match.group(1) or 1) + 1
    while True:
        candidate = f"{stem}{SUFFIX}" if number == 1 else f"{stem}{SUFFIX}{number}"
        if _key(candidate) not in taken_keys:
            return candidate
        number += 1


def _info(aspect: Any) -> Optional[GlossaryTermInfoClass]:
    if aspect is None:
        return None
    return GlossaryTermInfoClass.from_obj(json.loads(aspect.value))


class GlossaryTermDuplicateRenameAction(Action):
    def __init__(self, config: GlossaryTermDuplicateRenameConfig, ctx: PipelineContext) -> None:
        self.config = config
        if ctx.graph is None:
            raise ValueError(
                "glossary_term_duplicate_rename needs a DataHub connection (`datahub:` block)"
            )
        self.graph: Any = ctx.graph.graph

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "GlossaryTermDuplicateRenameAction":
        return cls(GlossaryTermDuplicateRenameConfig.model_validate(config_dict or {}), ctx)

    def act(self, event: EventEnvelope) -> None:
        if event.event_type != METADATA_CHANGE_LOG_EVENT_V1_TYPE:
            return
        mcl = event.event
        if not isinstance(mcl, MetadataChangeLogClass):
            return
        if mcl.entityType != "glossaryTerm" or mcl.aspectName != "glossaryTermInfo":
            return
        if mcl.entityUrn is None:
            return

        current = _info(mcl.aspect)
        if current is None or not current.name:
            return
        previous = _info(mcl.previousAspectValue)
        if previous is not None and _key(previous.name or "") == _key(current.name):
            return  # the name did not change, so this is not a new duplicate

        try:
            self._check(mcl.entityUrn, current)
        except Exception:
            logger.warning("Could not check glossary term %s for duplicates", mcl.entityUrn, exc_info=True)

    def _check(self, term_urn: str, info: GlossaryTermInfoClass) -> None:
        others = self._other_names(term_urn)
        if _key(info.name) not in {_key(n) for n in others.values()}:
            return
        new_name = duplicate_free_name(info.name, [*others.values(), info.name])
        logger.info(
            "%s%s has the same name as another glossary term; renaming '%s' to '%s'",
            "[dry run] " if self.config.dry_run else "",
            term_urn,
            info.name,
            new_name,
        )
        if self.config.dry_run:
            return
        # Re-read the aspect so only the name changes; the rest is written back as it is.
        latest = self.graph.get_aspect(term_urn, GlossaryTermInfoClass)
        if latest is None:
            return
        latest.name = new_name
        self.graph.emit_mcps(
            [MetadataChangeProposalWrapper(entityUrn=term_urn, aspect=latest)]
        )

    def _other_names(self, term_urn: str) -> dict[str, str]:
        """Map of every other glossary term urn to its name."""
        names: dict[str, str] = {}
        for urn in self.graph.get_urns_by_filter(entity_types=["glossaryTerm"]):
            if urn == term_urn:
                continue
            info = self.graph.get_aspect(urn, GlossaryTermInfoClass)
            if info is not None and info.name:
                names[urn] = info.name
        return names

    def close(self) -> None:
        pass
