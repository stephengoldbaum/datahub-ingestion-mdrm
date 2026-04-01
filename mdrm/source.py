"""DataHub connector for the Federal Reserve Micro Data Reference Manual (MDRM)."""
from __future__ import annotations

import logging
import urllib.parse
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Set, Tuple

from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey, add_dataset_to_container, gen_containers
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    SourceCapability,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StaleEntityRemovalSourceReport,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    DomainPropertiesClass,
    DomainsClass,
    GlossaryNodeInfoClass,
    GlossaryTermAssociationClass,
    GlossaryTermInfoClass,
    GlossaryTermsClass,
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StatusClass,
    StringTypeClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
    StructuredPropertyValueAssignmentClass,
    SubTypesClass,
)

from .config import MDRMSourceConfig
from .domain_classifier import DomainClassifier, DomainInfo, load_classifier
from .filer_type_mapper import get_filer_type
from .models import ITEM_TYPE_LABELS, MDRMRow
from .reader import read_mdrm

logger = logging.getLogger(__name__)

PLATFORM = "mdrm"

# Provider-level nodes — mirror the FIBO pattern (e.g. spec.edmcouncil.org).
# These are always created by the connector; parent_domain_urn / parent_term_group_urn
# become their parents rather than being assigned directly to datasets/terms.
PROVIDER_ID = "federalreserve.gov"
DOMAIN_ROOT_URN = f"urn:li:domain:{PROVIDER_ID}"
GLOSSARY_PROVIDER_URN = f"urn:li:glossaryNode:{PROVIDER_ID}"

# MDRM-specific glossary root (nested under GLOSSARY_PROVIDER_URN)
GLOSSARY_ROOT_URN = "urn:li:glossaryNode:MDRM"

_AUDIT_STAMP = AuditStampClass(time=0, actor="urn:li:corpuser:datahub")

# Structured property URNs for report-series membership on GlossaryTerms
PROP_REPORTING_FORMS_URN = "urn:li:structuredProperty:mdrm.reporting_forms"
PROP_MNEMONICS_URN = "urn:li:structuredProperty:mdrm.mnemonics"
_GLOSSARY_TERM_ENTITY_TYPE = "urn:li:entityType:datahub.glossaryTerm"

# Map MDRM ItemType to DataHub schema field types
_ITEM_TYPE_TO_FIELD_TYPE: Dict[str, object] = {
    "F": NumberTypeClass(),
    "D": NumberTypeClass(),
    "J": NumberTypeClass(),
    "R": NumberTypeClass(),
    "P": NumberTypeClass(),
    "E": NumberTypeClass(),
    "S": StringTypeClass(),
}
_ITEM_TYPE_NATIVE: Dict[str, str] = {
    "F": "NUMBER",
    "D": "NUMBER",
    "J": "NUMBER",
    "R": "DECIMAL",
    "P": "PERCENTAGE",
    "E": "NUMBER",
    "S": "STRING",
}


class ReportingFormKey(ContainerKey):
    """Container key for an MDRM reporting form (e.g. 'FFIEC 031')."""

    form: str


def _term_urn(item_code: str) -> str:
    safe = urllib.parse.quote(item_code, safe="")
    return f"urn:li:glossaryTerm:MDRM.{safe}"


def _node_urn(domain_id: str, subdomain_id: Optional[str] = None) -> str:
    if subdomain_id:
        return f"urn:li:glossaryNode:MDRM.{domain_id}.{subdomain_id}"
    return f"urn:li:glossaryNode:MDRM.{domain_id}"


@platform_name("Federal Reserve MDRM")
@config_class(MDRMSourceConfig)
@support_status(SupportStatus.INCUBATING)
@capability(SourceCapability.SCHEMA_METADATA, "Schema fields for each regulatory series")
@capability(SourceCapability.CONTAINERS, "One container per reporting form")
@capability(SourceCapability.DESCRIPTIONS, "Item descriptions from MDRM data dictionary")
@capability(SourceCapability.DELETION_DETECTION, "Via stateful ingestion")
class MDRMSource(StatefulIngestionSourceBase, TestableSource):
    """
    Ingests Federal Reserve MDRM metadata into DataHub.

    Creates:
    - One Container per reporting form (e.g. FFIEC 031, FR Y-9C)
    - One Dataset per series mnemonic (e.g. RCON, BHCK) with full schema
    - One GlossaryTerm per item-code concept (e.g. 2170 = Total Assets)
    - GlossaryTerms tagged on each matching SchemaField across all datasets
    """

    platform = PLATFORM

    def __init__(self, config: MDRMSourceConfig, ctx: PipelineContext) -> None:
        super().__init__(config, ctx)
        self.config = config
        self.report = StaleEntityRemovalSourceReport()
        self.stale_entity_removal_handler = StaleEntityRemovalHandler.create(
            self, self.config, self.ctx
        )
        self._classifier: DomainClassifier = load_classifier(config.domain_mapping_file)

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "MDRMSource":
        config = MDRMSourceConfig.parse_obj(config_dict)
        return cls(config, ctx)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        rows = list(
            read_mdrm(
                mdrm_url=self.config.mdrm_url,
                local_file=self.config.local_file,
                include_historical=self.config.include_historical,
                reports=self.config.reports or None,
            )
        )
        logger.info("Loaded %d MDRM rows", len(rows))

        # Build indexes in one pass
        item_code_index: Dict[str, MDRMRow] = {}      # item_code → canonical row
        series_index: Dict[str, List[MDRMRow]] = defaultdict(list)
        primary_form: Dict[str, str] = {}              # mnemonic → first form seen
        form_to_mnemonics: Dict[str, List[str]] = defaultdict(list)
        item_code_to_forms: Dict[str, Set[str]] = defaultdict(set)
        item_code_to_mnemonics: Dict[str, Set[str]] = defaultdict(set)

        for row in rows:
            if row.item_code not in item_code_index:
                item_code_index[row.item_code] = row
            series_index[row.mnemonic].append(row)
            if row.mnemonic not in primary_form:
                primary_form[row.mnemonic] = row.reporting_form
            item_code_to_forms[row.item_code].add(row.reporting_form)
            item_code_to_mnemonics[row.item_code].add(row.mnemonic)

        for mnemonic, form in primary_form.items():
            form_to_mnemonics[form].append(mnemonic)

        logger.info(
            "Indexed %d item codes, %d mnemonics, %d reporting forms",
            len(item_code_index),
            len(series_index),
            len(form_to_mnemonics),
        )

        # Classify every item code and collect which (domain, subdomain) pairs are used
        item_code_domain: Dict[str, DomainInfo] = {}
        used_nodes: Set[Tuple[str, str]] = set()
        for item_code, row in item_code_index.items():
            info = self._classifier.classify(row.item_code, row.item_type)
            item_code_domain[item_code] = info
            used_nodes.add((info.domain_id, info.subdomain_id))

        # --- Emit in topological order ---
        #
        # Structured property *values* (on GlossaryTerms) require their *definition*
        # to be committed first.  In ASYNC_BATCH sink mode, batches may be processed
        # in parallel, so definitions and values could race.  To guarantee the primary
        # catalog (nodes, terms, containers, datasets) always loads cleanly we defer
        # all structured-property emission to a final pass after everything else.

        # 1. Provider-level domain (federalreserve.gov) — must exist before containers/datasets
        yield from self._emit_root_domain()

        # 2. Glossary node hierarchy (provider node → MDRM root → domain nodes → subdomains)
        yield from self._emit_glossary_nodes(used_nodes)

        # 3. Glossary terms — info + status only; structured properties come later
        for item_code, row in sorted(item_code_index.items()):
            yield from self._emit_glossary_term(
                item_code=item_code,
                row=row,
                domain_info=item_code_domain[item_code],
            )

        # 4. Containers then datasets (container before its datasets)
        for form in sorted(form_to_mnemonics):
            mnemonics = form_to_mnemonics[form]
            yield from self._emit_reporting_form_container(form, mnemonics)
            for mnemonic in sorted(mnemonics):
                yield from self._emit_series_dataset(
                    mnemonic=mnemonic,
                    primary_form=form,
                    rows=series_index[mnemonic],
                )

        # 5. Structured property definitions, then values.
        #    Definitions are emitted first so that any sink mode (including SYNC)
        #    commits them before the values arrive at GMS.
        yield from self._emit_structured_property_defs()
        for item_code, row in sorted(item_code_index.items()):
            yield from self._emit_structured_property_values(
                item_code=item_code,
                reporting_forms=item_code_to_forms[item_code],
                mnemonics=item_code_to_mnemonics[item_code],
            )

    # ------------------------------------------------------------------
    # Root domain
    # ------------------------------------------------------------------

    def _emit_root_domain(self) -> Iterable[MetadataWorkUnit]:
        """Emit the federalreserve.gov domain, optionally nested under parent_domain_urn."""
        yield MetadataChangeProposalWrapper(
            entityUrn=DOMAIN_ROOT_URN,
            aspect=DomainPropertiesClass(
                name=PROVIDER_ID,
                description=(
                    "Federal Reserve regulatory reporting data published at "
                    f"{PROVIDER_ID}. Datasets represent series mnemonics from "
                    "the Micro Data Reference Manual (MDRM)."
                ),
                parentDomain=self.config.parent_domain_urn,
            ),
        ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=DOMAIN_ROOT_URN, aspect=StatusClass(removed=False)
        ).as_workunit()

    # ------------------------------------------------------------------
    # Glossary nodes
    # ------------------------------------------------------------------

    def _emit_glossary_nodes(
        self, used_nodes: Set[Tuple[str, str]]
    ) -> Iterable[MetadataWorkUnit]:
        """Emit provider → MDRM root → domain → subdomain GlossaryNodes."""
        # Provider node (federalreserve.gov) — groups all Fed data in the glossary
        yield from self._emit_single_node(
            urn=GLOSSARY_PROVIDER_URN,
            name=PROVIDER_ID,
            definition=(
                "Federal Reserve regulatory reporting concepts published at "
                f"{PROVIDER_ID}."
            ),
            parent_node_urn=self.config.parent_term_group_urn,
        )
        # MDRM root (nested under provider)
        yield from self._emit_single_node(
            urn=GLOSSARY_ROOT_URN,
            name="MDRM Terms",
            definition=(
                "Federal Reserve Micro Data Reference Manual — item-code concepts "
                "shared across regulatory reporting series. Each term represents a "
                "data concept (e.g. 'Total Assets') that is collected on one or more "
                "reporting forms under potentially different series mnemonics."
            ),
            parent_node_urn=GLOSSARY_PROVIDER_URN,
        )

        used_domains = {d for d, _ in used_nodes}
        for domain_id, domain_name in self._classifier.domains_in_order():
            if domain_id not in used_domains:
                continue
            domain_urn = _node_urn(domain_id)
            yield from self._emit_single_node(
                urn=domain_urn,
                name=domain_name,
                definition=f"MDRM terms classified under the {domain_name} business domain.",
                parent_node_urn=GLOSSARY_ROOT_URN,
            )

            used_subs = {sub for d, sub in used_nodes if d == domain_id}
            for subdomain_id, subdomain_name in self._classifier.subdomains_for(domain_id):
                if subdomain_id not in used_subs:
                    continue
                subdomain_urn = _node_urn(domain_id, subdomain_id)
                yield from self._emit_single_node(
                    urn=subdomain_urn,
                    name=subdomain_name,
                    definition=f"{domain_name} — {subdomain_name}.",
                    parent_node_urn=domain_urn,
                )

    def _emit_single_node(
        self,
        urn: str,
        name: str,
        definition: str,
        parent_node_urn: Optional[str],
    ) -> Iterable[MetadataWorkUnit]:
        yield MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=GlossaryNodeInfoClass(
                name=name, definition=definition, parentNode=parent_node_urn
            ),
        ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=StatusClass(removed=False)
        ).as_workunit()

    # ------------------------------------------------------------------
    # Structured property definitions
    # ------------------------------------------------------------------

    def _emit_structured_property_defs(self) -> Iterable[MetadataWorkUnit]:
        for prop_urn, qualified_name, display_name, description in [
            (
                PROP_REPORTING_FORMS_URN,
                "mdrm.reporting_forms",
                "Reporting Forms",
                "Federal Reserve regulatory reporting forms that collect this MDRM concept.",
            ),
            (
                PROP_MNEMONICS_URN,
                "mdrm.mnemonics",
                "Series Mnemonics",
                "4-character series mnemonics (e.g. RCON, BHCK) that carry this MDRM item code.",
            ),
        ]:
            yield MetadataChangeProposalWrapper(
                entityUrn=prop_urn,
                aspect=StructuredPropertyDefinitionClass(
                    qualifiedName=qualified_name,
                    displayName=display_name,
                    description=description,
                    valueType="urn:li:dataType:datahub.string",
                    cardinality="MULTIPLE",
                    entityTypes=[_GLOSSARY_TERM_ENTITY_TYPE],
                ),
            ).as_workunit()

    # ------------------------------------------------------------------
    # Glossary terms
    # ------------------------------------------------------------------

    def _emit_glossary_term(
        self,
        item_code: str,
        row: MDRMRow,
        domain_info: DomainInfo,
    ) -> Iterable[MetadataWorkUnit]:
        term_urn = _term_urn(item_code)
        subdomain_urn = _node_urn(domain_info.domain_id, domain_info.subdomain_id)
        term_info = GlossaryTermInfoClass(
            name=row.item_name,
            definition=row.description if row.description else row.item_name,
            termSource="INTERNAL",
            customProperties={
                "item_code": item_code,
                "item_type": row.item_type,
                "item_type_label": ITEM_TYPE_LABELS.get(row.item_type, row.item_type),
                "confidentiality": row.confidentiality,
            },
            parentNode=subdomain_urn,
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=term_urn, aspect=term_info
        ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=term_urn, aspect=StatusClass(removed=False)
        ).as_workunit()

    def _emit_structured_property_values(
        self,
        item_code: str,
        reporting_forms: Set[str],
        mnemonics: Set[str],
    ) -> Iterable[MetadataWorkUnit]:
        term_urn = _term_urn(item_code)
        yield MetadataChangeProposalWrapper(
            entityUrn=term_urn,
            aspect=StructuredPropertiesClass(
                properties=[
                    StructuredPropertyValueAssignmentClass(
                        propertyUrn=PROP_REPORTING_FORMS_URN,
                        values=sorted(reporting_forms),
                    ),
                    StructuredPropertyValueAssignmentClass(
                        propertyUrn=PROP_MNEMONICS_URN,
                        values=sorted(mnemonics),
                    ),
                ]
            ),
        ).as_workunit()

    # ------------------------------------------------------------------
    # Containers
    # ------------------------------------------------------------------

    def _emit_reporting_form_container(
        self, form: str, mnemonics: List[str]
    ) -> Iterable[MetadataWorkUnit]:
        form_key = self._form_key(form)
        extra: Dict[str, str] = {
            "reporting_form": form,
            "series_count": str(len(mnemonics)),
        }
        filer_type = get_filer_type(form)
        if filer_type:
            extra["filer_type"] = filer_type

        yield from gen_containers(
            container_key=form_key,
            name=form,
            sub_types=["Reporting Form"],
            description=f"Federal Reserve regulatory reporting form {form}.",
            external_url="https://www.federalreserve.gov/apps/mdrm/",
            domain_urn=DOMAIN_ROOT_URN,
            extra_properties=extra,
        )

    # ------------------------------------------------------------------
    # Datasets
    # ------------------------------------------------------------------

    def _emit_series_dataset(
        self,
        mnemonic: str,
        primary_form: str,
        rows: List[MDRMRow],
    ) -> Iterable[MetadataWorkUnit]:
        dataset_urn = make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=mnemonic,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

        # Human-friendly name from SeriesGlossary; fallback to "Form — Mnemonic"
        series_glossary = next(
            (r.series_glossary for r in rows if r.series_glossary.strip()), None
        )
        # Use series_glossary as the display name only when it looks like a short label
        # (≤ 80 chars). Longer values are free-form legend text, not names — e.g.
        # "The mnemonic prefixes in this file represent the following: RCFO = Head Office…"
        _sg = series_glossary or ""
        display_name = (
            _sg if _sg and len(_sg) <= 80 else f"{primary_form} — {mnemonic}"
        )

        all_forms = sorted({r.reporting_form for r in rows})
        filer_type = get_filer_type(primary_form)
        custom_props: Dict[str, str] = {
            "mnemonic": mnemonic,
            "primary_reporting_form": primary_form,
            "all_reporting_forms": ", ".join(all_forms),
            "item_count": str(len(rows)),
        }
        if filer_type:
            custom_props["filer_type"] = filer_type

        # DataPlatformInstance — always required
        yield self._make_data_platform_instance(dataset_urn)

        # Dataset properties
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=DatasetPropertiesClass(
                name=display_name,
                description=series_glossary or f"Regulatory series {mnemonic} on {primary_form}.",
                externalUrl="https://www.federalreserve.gov/apps/mdrm/",
                customProperties=custom_props,
            ),
        ).as_workunit()

        # Subtype
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=SubTypesClass(typeNames=["Regulatory Series"]),
        ).as_workunit()

        # Domain assignment
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=DomainsClass(domains=[DOMAIN_ROOT_URN]),
        ).as_workunit()

        # Schema
        yield from self._emit_schema_metadata(dataset_urn, mnemonic, rows)

        # Link to container
        yield from add_dataset_to_container(
            container_key=self._form_key(primary_form),
            dataset_urn=dataset_urn,
        )

        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn, aspect=StatusClass(removed=False)
        ).as_workunit()

    def _emit_schema_metadata(
        self,
        dataset_urn: str,
        mnemonic: str,
        rows: List[MDRMRow],
    ) -> Iterable[MetadataWorkUnit]:
        fields = []
        for row in sorted(rows, key=lambda r: r.item_code):
            field_type = _ITEM_TYPE_TO_FIELD_TYPE.get(row.item_type, StringTypeClass())
            native_type = _ITEM_TYPE_NATIVE.get(row.item_type, "STRING")
            description = (
                f"**{row.item_name}**\n\n{row.description}"
                if row.description
                else row.item_name
            )
            fields.append(
                SchemaFieldClass(
                    fieldPath=row.mdrm_id,  # e.g. RCON2170 — canonical technical key
                    type=SchemaFieldDataTypeClass(type=field_type),
                    nativeDataType=native_type,
                    nullable=True,
                    description=description,
                    glossaryTerms=GlossaryTermsClass(
                        terms=[
                            GlossaryTermAssociationClass(urn=_term_urn(row.item_code))
                        ],
                        auditStamp=_AUDIT_STAMP,
                    ),
                )
            )

        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=SchemaMetadataClass(
                schemaName=mnemonic,
                platform=make_data_platform_urn(self.platform),
                version=0,
                hash="",
                platformSchema=OtherSchemaClass(rawSchema=""),
                fields=fields,
            ),
        ).as_workunit()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _form_key(self, form: str) -> ReportingFormKey:
        return ReportingFormKey(
            form=form,
            platform=self.platform,
            instance=self.config.platform_instance,
            env=self.config.env,
        )

    def _make_data_platform_instance(self, entity_urn: str) -> MetadataWorkUnit:
        instance_urn: Optional[str] = None
        if self.config.platform_instance:
            instance_urn = make_dataplatform_instance_urn(
                self.platform, self.config.platform_instance
            )
        return MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=DataPlatformInstanceClass(
                platform=make_data_platform_urn(self.platform),
                instance=instance_urn,
            ),
        ).as_workunit()

    def get_report(self) -> StaleEntityRemovalSourceReport:
        return self.report

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        report = TestConnectionReport()
        try:
            config = MDRMSourceConfig.parse_obj(config_dict)
            if config.local_file:
                from pathlib import Path
                path = Path(config.local_file)
                if path.exists():
                    report.basic_connectivity = CapabilityReport(capable=True)
                else:
                    report.basic_connectivity = CapabilityReport(
                        capable=False,
                        failure_reason=f"local_file not found: {config.local_file}",
                    )
            else:
                import requests
                resp = requests.head(config.mdrm_url, timeout=10)
                if resp.ok:
                    report.basic_connectivity = CapabilityReport(capable=True)
                else:
                    report.basic_connectivity = CapabilityReport(
                        capable=False,
                        failure_reason=f"HTTP {resp.status_code} from {config.mdrm_url}",
                    )
        except Exception as exc:
            report.basic_connectivity = CapabilityReport(
                capable=False, failure_reason=str(exc)
            )
        return report
