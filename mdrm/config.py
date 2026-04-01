"""Configuration for the MDRM DataHub connector."""
from __future__ import annotations

from typing import List, Optional

from pydantic import Field

from datahub.configuration.source_common import EnvConfigMixin, PlatformInstanceConfigMixin
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)

from .reader import DEFAULT_MDRM_URL


class MDRMSourceConfig(
    StatefulIngestionConfigBase,
    EnvConfigMixin,
    PlatformInstanceConfigMixin,
):
    """Configuration for the Federal Reserve MDRM connector."""

    # --- Data source ---
    mdrm_url: str = Field(
        default=DEFAULT_MDRM_URL,
        description=(
            "URL of the MDRM ZIP file. Defaults to the official Federal Reserve URL. "
            "Ignored when local_file is set."
        ),
    )
    local_file: Optional[str] = Field(
        default=None,
        description=(
            "Path to a local MDRM ZIP or CSV file. "
            "When set, skips the HTTP download. Useful for air-gapped environments and CI."
        ),
    )

    # --- Report filtering ---
    reports: List[str] = Field(
        default_factory=list,
        description=(
            "List of reporting forms and/or series mnemonics to import. "
            "Accepts form names (e.g. 'FFIEC 031', 'FR Y-9C') and 4-char mnemonics "
            "(e.g. 'RCON', 'BHCK'). When empty, all active items are imported."
        ),
    )

    # --- Domain mapping ---
    domain_mapping_file: Optional[str] = Field(
        default=None,
        description=(
            "Path to a custom domain mapping YAML file. "
            "When omitted, the connector uses the bundled mapping that organises MDRM "
            "item codes into business domains (Credit Risk, Liquidity & Funding, etc.). "
            "See mdrm/data/domain_mapping.yml for the expected format."
        ),
    )

    # --- Taxonomy placement ---
    parent_domain_urn: Optional[str] = Field(
        default=None,
        description=(
            "URN of an existing DataHub Domain to assign all imported Containers and "
            "Datasets to (e.g. 'urn:li:domain:regulatory_reporting'). "
            "No sub-domains are created by this connector."
        ),
    )
    parent_term_group_urn: Optional[str] = Field(
        default=None,
        description=(
            "URN of an existing DataHub GlossaryNode to nest the MDRM Terms node under "
            "(e.g. 'urn:li:glossaryNode:RegulatoryData'). "
            "When omitted, MDRM Terms is created at the root of the glossary."
        ),
    )

    # --- Filtering ---
    include_historical: bool = Field(
        default=False,
        description=(
            "When False (default), only active items are imported "
            "(End Date = 12/31/9999). Set to True to include discontinued items."
        ),
    )

    # --- Stateful ingestion ---
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = Field(
        default=None,
        description="Stateful ingestion configuration for stale entity removal.",
    )
