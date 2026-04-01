"""Unit tests for the MDRM connector."""
from __future__ import annotations

import io
import zipfile
from pathlib import Path
from typing import List, Type
from unittest.mock import MagicMock, patch

import pytest

from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    DomainsClass,
    GlossaryNodeInfoClass,
    GlossaryTermInfoClass,
    SchemaMetadataClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
)

from mdrm.filer_type_mapper import get_filer_type
from mdrm.models import MDRMRow
from mdrm.reader import _lines_from_zip, _parse_lines, _split_report_filter, read_mdrm

FIXTURE = Path(__file__).parent.parent / "fixtures" / "mdrm_sample.csv"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_zip(csv_content: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("MDRM_CSV.csv", csv_content)
    return buf.getvalue()


def _source(config_overrides: dict = {}):
    """Instantiate MDRMSource pointed at the local fixture."""
    from datahub.ingestion.api.common import PipelineContext
    from mdrm.source import MDRMSource

    cfg = {"local_file": str(FIXTURE), **config_overrides}
    return MDRMSource.create(cfg, PipelineContext(run_id="test"))


def _workunits(config_overrides: dict = {}):
    return list(_source(config_overrides).get_workunits())


def _aspects(wus, aspect_type: Type, entity_urn_substr: str = ""):
    """Extract all aspects of a given type, optionally filtering by URN substring."""
    results = []
    for wu in wus:
        mcp = wu.metadata
        if not hasattr(mcp, "aspect"):
            continue
        if not isinstance(mcp.aspect, aspect_type):
            continue
        if entity_urn_substr and entity_urn_substr not in (mcp.entityUrn or ""):
            continue
        results.append(mcp.aspect)
    return results


# ---------------------------------------------------------------------------
# reader — CSV parsing
# ---------------------------------------------------------------------------

def _fixture_lines() -> list[str]:
    return FIXTURE.read_text(encoding="latin-1").splitlines()


def test_parse_all_rows():
    rows = list(_parse_lines(_fixture_lines()))
    assert len(rows) == 10  # 9 active + 1 historical


def test_active_filter():
    rows = list(read_mdrm(local_file=str(FIXTURE), include_historical=False))
    assert all(r.is_active for r in rows)
    assert len(rows) == 9  # discontinued RCON 9999 excluded


def test_historical_filter():
    rows = list(read_mdrm(local_file=str(FIXTURE), include_historical=True))
    assert len(rows) == 10


def test_report_form_filter():
    rows = list(read_mdrm(local_file=str(FIXTURE), reports=["FR Y-9C"]))
    assert all("FR Y-9C" in r.reporting_form for r in rows)
    assert {r.mnemonic for r in rows} == {"BHCK", "RSSD"}


def test_mnemonic_filter():
    rows = list(read_mdrm(local_file=str(FIXTURE), reports=["RCON"]))
    assert all(r.mnemonic == "RCON" for r in rows)
    assert len(rows) == 2  # active RCON rows only


def test_mixed_filter():
    rows = list(read_mdrm(local_file=str(FIXTURE), reports=["FR Y-9C", "RCON"]))
    mnemonics = {r.mnemonic for r in rows}
    assert "RCON" in mnemonics
    assert "BHCK" in mnemonics
    assert "RSSD" in mnemonics
    assert "RCFD" not in mnemonics


def test_empty_filter_returns_all_active():
    rows = list(read_mdrm(local_file=str(FIXTURE), reports=[]))
    assert len(rows) == 9


# ---------------------------------------------------------------------------
# reader — report filter splitting
# ---------------------------------------------------------------------------

def test_split_filter_mnemonics():
    forms, mnemonics = _split_report_filter(["RCON", "BHCK"])
    assert mnemonics == {"RCON", "BHCK"}
    assert forms == set()


def test_split_filter_forms():
    forms, mnemonics = _split_report_filter(["FFIEC 031", "FR Y-9C"])
    assert forms == {"FFIEC 031", "FR Y-9C"}
    assert mnemonics == set()


def test_split_filter_mixed():
    forms, mnemonics = _split_report_filter(["FFIEC 031", "BHCK"])
    assert "FFIEC 031" in forms
    assert "BHCK" in mnemonics


def test_split_filter_none():
    forms, mnemonics = _split_report_filter(None)
    assert forms == set()
    assert mnemonics == set()


# ---------------------------------------------------------------------------
# models
# ---------------------------------------------------------------------------

def test_mdrm_id():
    row = MDRMRow(
        mnemonic="RCON",
        item_code="2170",
        start_date="12/31/1978 12:00:00 AM",
        end_date="12/31/9999 12:00:00 AM",
        item_name="Total Assets",
        confidentiality="N",
        item_type="F",
        reporting_form="FFIEC 031",
        description="Sum of all assets.",
        series_glossary="Domestic data.",
    )
    assert row.mdrm_id == "RCON2170"
    assert row.is_active is True


def test_inactive_row():
    row = MDRMRow(
        mnemonic="RCON",
        item_code="9999",
        start_date="12/31/1978 12:00:00 AM",
        end_date="12/31/2010 12:00:00 AM",
        item_name="Discontinued Item",
        confidentiality="N",
        item_type="F",
        reporting_form="FFIEC 031",
        description="",
        series_glossary="",
    )
    assert row.is_active is False


# ---------------------------------------------------------------------------
# filer_type_mapper
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("form,expected", [
    ("FFIEC 031", "Commercial Banks"),
    ("FFIEC 041", "Commercial Banks"),
    ("FFIEC 051", "Commercial Banks"),
    ("FFIEC 002", "Foreign Banking Organizations"),
    ("FR Y-9C", "Holding Companies"),
    ("FR Y-9LP", "Holding Companies"),
    ("FR Y-14A", "Holding Companies"),
    ("FR Y-7", "Foreign Banking Organizations"),
    ("FR Y-7Q", "Foreign Banking Organizations"),
    ("FR 2886b", "Foreign Banking Organizations"),
    ("FR 2900", "Payments & Infrastructure"),
    ("FR 2644", "Payments & Infrastructure"),
    ("FR 2052a", "Payments & Infrastructure"),
    ("RSSD", None),
    ("UNKNOWN FORM XYZ", None),
])
def test_filer_type(form: str, expected):
    assert get_filer_type(form) == expected


# ---------------------------------------------------------------------------
# source — workunit smoke test (no DataHub server needed)
# ---------------------------------------------------------------------------

def test_source_workunits_smoke():
    """Verify the source emits the expected entity types for the sample fixture."""
    from datahub.ingestion.api.common import PipelineContext
    from mdrm.source import MDRMSource

    config_dict = {
        "local_file": str(FIXTURE),
        "reports": ["FFIEC 031", "FR Y-9C"],
    }
    ctx = PipelineContext(run_id="test")
    source = MDRMSource.create(config_dict, ctx)
    wus = list(source.get_workunits())

    urns = [wu.metadata.entityUrn for wu in wus if hasattr(wu.metadata, "entityUrn")]

    # Glossary root node
    assert any("glossaryNode" in u for u in urns), "missing glossary node"

    # Glossary terms — item codes 2170, 3210, 4340, 9001 from fixture
    term_urns = [u for u in urns if "glossaryTerm" in u]
    assert len(term_urns) > 0, "no glossary terms emitted"
    assert any("2170" in u for u in term_urns)
    assert any("4340" in u for u in term_urns)

    # Containers — FFIEC 031 and FR Y-9C
    container_urns = [u for u in urns if "container" in u]
    assert len(container_urns) > 0, "no containers emitted"

    # Datasets — RCON, RCFD, RIAD, BHCK, RSSD
    dataset_urns = [u for u in urns if "dataset" in u]
    expected_mnemonics = {"RCON", "RCFD", "RIAD", "BHCK", "RSSD"}
    found = {u.split(",")[1] for u in dataset_urns if "dataPlatform:mdrm" in u}
    assert expected_mnemonics == found, f"expected {expected_mnemonics}, got {found}"


# ---------------------------------------------------------------------------
# reader — ZIP input
# ---------------------------------------------------------------------------

def test_read_from_local_zip(tmp_path):
    """reader loads correctly from a local .zip file containing MDRM_CSV.csv."""
    csv_content = FIXTURE.read_text(encoding="latin-1")
    zip_path = tmp_path / "MDRM.zip"
    zip_path.write_bytes(_make_zip(csv_content))

    rows = list(read_mdrm(local_file=str(zip_path), include_historical=False))
    assert len(rows) == 9  # same as reading the CSV directly


def test_zip_missing_csv_raises(tmp_path):
    """ValueError when the ZIP doesn't contain MDRM_CSV.csv."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("wrong_file.csv", "data")
    zip_bytes = buf.getvalue()

    with pytest.raises(ValueError, match="Could not find MDRM_CSV.csv"):
        _lines_from_zip(zip_bytes)


def test_http_download(tmp_path):
    """reader downloads and parses from an HTTP URL when no local_file is given."""
    csv_content = FIXTURE.read_text(encoding="latin-1")
    zip_bytes = _make_zip(csv_content)

    mock_response = MagicMock()
    mock_response.content = zip_bytes
    mock_response.raise_for_status = MagicMock()

    with patch("mdrm.reader.requests.get", return_value=mock_response) as mock_get:
        rows = list(read_mdrm(
            mdrm_url="https://example.com/MDRM.zip",
            include_historical=False,
        ))

    mock_get.assert_called_once_with("https://example.com/MDRM.zip", timeout=60)
    assert len(rows) == 9


def test_http_error_propagates():
    """HTTP errors from requests.get propagate to the caller."""
    import requests as req

    mock_response = MagicMock()
    mock_response.raise_for_status.side_effect = req.HTTPError("403 Forbidden")

    with patch("mdrm.reader.requests.get", return_value=mock_response):
        with pytest.raises(req.HTTPError):
            list(read_mdrm(mdrm_url="https://example.com/MDRM.zip"))


# ---------------------------------------------------------------------------
# reader — malformed rows
# ---------------------------------------------------------------------------

def test_malformed_row_skipped():
    """Rows that fail Pydantic validation are silently skipped."""
    lines = FIXTURE.read_text(encoding="latin-1").splitlines()
    # Inject a row with an empty mnemonic (will be filtered by blank-mnemonic check)
    lines.append(",,,,,,,,,")   # blank mnemonic — skipped by blank check
    rows = list(_parse_lines(lines))
    # Should parse the same number as before (blank row silently dropped)
    assert len(rows) == 10


def test_parse_lines_empty_raises():
    """_parse_lines raises ValueError when given fewer than 2 lines."""
    with pytest.raises(ValueError, match="empty or malformed"):
        list(_parse_lines([]))
    with pytest.raises(ValueError, match="empty or malformed"):
        list(_parse_lines(["PUBLIC"]))


def test_pydantic_validation_error_row_skipped():
    """Rows with a non-empty mnemonic but missing required fields are silently skipped."""
    lines = FIXTURE.read_text(encoding="latin-1").splitlines()
    # Append a row with mnemonic but no other columns — Pydantic will raise on missing fields
    lines.append("RCON")  # non-empty mnemonic, but item_code and other required fields missing
    rows = list(_parse_lines(lines))
    # Malformed row silently dropped; count unchanged
    assert len(rows) == 10


# ---------------------------------------------------------------------------
# source — parent_domain_urn
# ---------------------------------------------------------------------------

def test_domain_urn_emitted_for_datasets():
    """DomainsClass is always emitted for datasets, pointing to the federalreserve.gov domain."""
    from mdrm.source import DOMAIN_ROOT_URN
    wus = _workunits({})

    domain_aspects = _aspects(wus, DomainsClass)
    assert len(domain_aspects) > 0, "no DomainsClass aspects emitted"
    assert all(DOMAIN_ROOT_URN in a.domains for a in domain_aspects)


def test_parent_domain_urn_becomes_parent_of_root_domain():
    """parent_domain_urn is set as the parentDomain of the auto-created federalreserve.gov domain."""
    from datahub.metadata.schema_classes import DomainPropertiesClass
    from mdrm.source import DOMAIN_ROOT_URN
    parent_urn = "urn:li:domain:regulatory_reporting"
    wus = _workunits({"parent_domain_urn": parent_urn})

    domain_props = _aspects(wus, DomainPropertiesClass)
    root_props = [p for p in domain_props
                  if any(wu.metadata.entityUrn == DOMAIN_ROOT_URN
                         for wu in wus
                         if hasattr(wu.metadata, "entityUrn")
                         and wu.metadata.entityUrn == DOMAIN_ROOT_URN
                         and wu.metadata.aspect is p)]
    # Verify the root domain entity carries the correct parentDomain
    all_urns_with_props = [
        wu for wu in wus
        if hasattr(wu.metadata, "entityUrn")
        and wu.metadata.entityUrn == DOMAIN_ROOT_URN
        and isinstance(wu.metadata.aspect, DomainPropertiesClass)
    ]
    assert len(all_urns_with_props) == 1
    assert all_urns_with_props[0].metadata.aspect.parentDomain == parent_urn


# ---------------------------------------------------------------------------
# source — platform_instance
# ---------------------------------------------------------------------------

def test_platform_instance_in_data_platform_instance():
    """Instance URN is populated in DataPlatformInstance when platform_instance is set."""
    wus = _workunits({"platform_instance": "fed-prod"})

    dpi_aspects = _aspects(wus, DataPlatformInstanceClass)
    assert len(dpi_aspects) > 0

    # At least some should carry the instance URN (datasets; containers use gen_containers)
    with_instance = [a for a in dpi_aspects if a.instance is not None]
    assert len(with_instance) > 0, "no DataPlatformInstance with instance URN found"
    assert all("fed-prod" in a.instance for a in with_instance)


# ---------------------------------------------------------------------------
# source — test_connection
# ---------------------------------------------------------------------------

def test_connection_local_file_exists():
    from mdrm.source import MDRMSource
    report = MDRMSource.test_connection({"local_file": str(FIXTURE)})
    assert report.basic_connectivity.capable is True


def test_connection_local_file_missing():
    from mdrm.source import MDRMSource
    report = MDRMSource.test_connection({"local_file": "/nonexistent/path/MDRM.csv"})
    assert report.basic_connectivity.capable is False
    assert "not found" in report.basic_connectivity.failure_reason


def test_connection_http_ok():
    from mdrm.source import MDRMSource
    mock_resp = MagicMock()
    mock_resp.ok = True
    with patch("requests.head", return_value=mock_resp):
        report = MDRMSource.test_connection({})
    assert report.basic_connectivity.capable is True


def test_connection_http_fail():
    from mdrm.source import MDRMSource
    mock_resp = MagicMock()
    mock_resp.ok = False
    mock_resp.status_code = 403
    with patch("requests.head", return_value=mock_resp):
        report = MDRMSource.test_connection({})
    assert report.basic_connectivity.capable is False
    assert "403" in report.basic_connectivity.failure_reason


def test_connection_exception():
    from mdrm.source import MDRMSource
    with patch("requests.head", side_effect=ConnectionError("timeout")):
        report = MDRMSource.test_connection({})
    assert report.basic_connectivity.capable is False
    assert "timeout" in report.basic_connectivity.failure_reason


# ---------------------------------------------------------------------------
# source — qualitative assertions
# ---------------------------------------------------------------------------

def test_filer_type_custom_property_on_container():
    """Containers for FFIEC 031 carry filer_type='Commercial Banks'."""
    wus = _workunits({"reports": ["FFIEC 031"]})
    container_props = _aspects(wus, ContainerPropertiesClass)
    ffiec_props = [p for p in container_props if p.customProperties.get("reporting_form") == "FFIEC 031"]
    assert len(ffiec_props) == 1
    assert ffiec_props[0].customProperties["filer_type"] == "Commercial Banks"


def test_filer_type_absent_for_unknown_form():
    """Containers for forms that don't match any rule have no filer_type property."""
    wus = _workunits({"reports": ["CUSM"]})
    container_props = _aspects(wus, ContainerPropertiesClass)
    custom_props = [p for p in container_props if p.customProperties.get("reporting_form") == "CUSTOM 001"]
    assert len(custom_props) == 1
    assert "filer_type" not in custom_props[0].customProperties


def test_glossary_term_linked_to_schema_field():
    """Each SchemaField references the GlossaryTerm for its item code."""
    wus = _workunits({"reports": ["RCON"]})
    schemas = _aspects(wus, SchemaMetadataClass)
    assert len(schemas) == 1

    schema = schemas[0]
    rcon2170 = next(f for f in schema.fields if f.fieldPath == "RCON2170")
    assert rcon2170.glossaryTerms is not None
    term_urns = [t.urn for t in rcon2170.glossaryTerms.terms]
    assert any("MDRM.2170" in u for u in term_urns)


def test_same_glossary_term_linked_across_datasets():
    """The Total Assets term (2170) is linked to fields in both RCON and RCFD."""
    wus = _workunits({"reports": ["FFIEC 031"]})
    schemas = _aspects(wus, SchemaMetadataClass)

    linked_mnemonics = set()
    for schema in schemas:
        for field in schema.fields:
            if field.glossaryTerms:
                for t in field.glossaryTerms.terms:
                    if "MDRM.2170" in t.urn:
                        linked_mnemonics.add(schema.schemaName)

    assert "RCON" in linked_mnemonics
    assert "RCFD" in linked_mnemonics


def test_series_glossary_used_as_dataset_name():
    """Dataset name comes from SeriesGlossary when present."""
    wus = _workunits({"reports": ["RCON"]})
    props = _aspects(wus, DatasetPropertiesClass)
    assert len(props) == 1
    assert props[0].name == "Domestic Office Data - Call Report"


def test_dataset_name_fallback_when_no_series_glossary():
    """Dataset name falls back to 'Form — Mnemonic' when SeriesGlossary is empty."""
    # RSSD row in fixture has a SeriesGlossary; patch it out to test the fallback
    original_csv = FIXTURE.read_text(encoding="latin-1")
    patched = original_csv.replace("RSSD Structural Data", "")

    with patch("mdrm.reader._load_csv_lines", return_value=patched.splitlines()):
        wus = _workunits({"reports": ["RSSD"]})

    props = _aspects(wus, DatasetPropertiesClass)
    assert len(props) == 1
    assert props[0].name == "FR Y-9C — RSSD"


def test_glossary_emitted_before_datasets():
    """GlossaryNodeInfo and GlossaryTermInfo aspects appear before any Dataset workunit.

    StructuredProperty value aspects for GlossaryTerms are intentionally deferred
    to after datasets so that the primary catalog loads cleanly in all sink modes.
    This test checks only the core definition aspects, not the deferred SP values.
    """
    wus = _workunits({"reports": ["RCON"]})

    # Build an index of (wu_index, aspect_type) pairs
    glossary_def_indices = [
        i for i, wu in enumerate(wus)
        if isinstance(wu.metadata.aspect, (GlossaryNodeInfoClass, GlossaryTermInfoClass))
    ]
    first_dataset = next(
        i for i, wu in enumerate(wus)
        if hasattr(wu.metadata, "entityUrn") and "dataset" in wu.metadata.entityUrn
    )

    assert glossary_def_indices, "No GlossaryNodeInfo/GlossaryTermInfo workunits found"
    last_glossary_def = max(glossary_def_indices)
    assert last_glossary_def < first_dataset, (
        f"GlossaryTermInfo at index {last_glossary_def} appears after Dataset at {first_dataset}"
    )


# ---------------------------------------------------------------------------
# domain_classifier
# ---------------------------------------------------------------------------

def test_classifier_numeric_range():
    """Numeric item codes are classified by range."""
    from mdrm.domain_classifier import load_classifier
    c = load_classifier()
    info = c.classify("2170", "F")
    assert info.domain_id == "liquidity_funding"
    assert info.subdomain_id == "balance_sheet_totals"


def test_classifier_alpha_prefix():
    """Alphanumeric codes starting with a letter use the alpha-prefix rule."""
    from mdrm.domain_classifier import load_classifier
    c = load_classifier()
    info = c.classify("A123", "F")
    assert info.domain_id == "market_risk"
    assert info.subdomain_id == "stress_testing"


def test_classifier_item_type_fallback():
    """ItemType is the fallback when no range or prefix rule matches."""
    from mdrm.domain_classifier import load_classifier
    c = load_classifier()
    # Use a code that doesn't match any numeric range (item_code with letters but unusual)
    # and rely on item_type S → Regulatory Identifiers
    info = c.classify("9001", "S")
    # 9001 falls in numeric range 9000-9399 → structural_data regardless of item_type
    assert info.domain_id == "regulatory_identifiers"

    # To hit item_type fallback, use an alpha code whose prefix isn't in the mapping —
    # but all prefixes are covered. Use the default catch-all via an unmapped item_type.
    # Patch the classifier with a minimal mapping that has only a default rule.
    import yaml, io as _io
    minimal_yaml = """
domains:
  - id: operational_data
    name: "Operational Data"
    subdomains:
      - id: other_assets
        name: "Other Assets"
rules:
  - type: item_type
    value: "S"
    domain: operational_data
    subdomain: other_assets
  - type: default
    domain: operational_data
    subdomain: other_assets
"""
    from mdrm.domain_classifier import DomainClassifier
    c2 = DomainClassifier(yaml.safe_load(minimal_yaml))
    # item_type S → matches item_type rule
    info2 = c2.classify("ZZZZ", "S")
    assert info2.domain_id == "operational_data"
    # item_type not in rules → hits default
    info3 = c2.classify("ZZZZ", "F")
    assert info3.domain_id == "operational_data"


def test_classifier_domains_in_order():
    """domains_in_order() returns all defined domains."""
    from mdrm.domain_classifier import load_classifier
    c = load_classifier()
    domains = c.domains_in_order()
    ids = [d for d, _ in domains]
    assert "credit_risk" in ids
    assert "liquidity_funding" in ids
    assert "regulatory_identifiers" in ids


def test_classifier_subdomains_for():
    """subdomains_for() returns the sub-groups for a domain."""
    from mdrm.domain_classifier import load_classifier
    c = load_classifier()
    subs = c.subdomains_for("credit_risk")
    sub_ids = [s for s, _ in subs]
    assert "loan_portfolio" in sub_ids
    assert "credit_quality" in sub_ids


# ---------------------------------------------------------------------------
# source — domain hierarchy
# ---------------------------------------------------------------------------

def test_domain_glossary_nodes_emitted():
    """Domain and subdomain GlossaryNodes are emitted for terms in the filtered import."""
    wus = _workunits({"reports": ["RCON"]})  # RCON 2170/3210 → liquidity_funding
    node_infos = _aspects(wus, GlossaryNodeInfoClass)
    node_names = {n.name for n in node_infos}

    assert "MDRM Terms" in node_names
    # RCON 2170 → liquidity_funding / balance_sheet_totals
    assert "Liquidity & Funding" in node_names
    assert "Balance Sheet Totals" in node_names


def test_domain_nodes_only_for_used_domains():
    """Only domains that actually have terms in the filtered import are emitted."""
    wus = _workunits({"reports": ["RSSD"]})  # RSSD 9001 → regulatory_identifiers
    node_infos = _aspects(wus, GlossaryNodeInfoClass)
    node_names = {n.name for n in node_infos}

    assert "Regulatory Identifiers" in node_names
    # Credit Risk terms are not in this import — that node should not appear
    assert "Credit Risk" not in node_names


def test_term_parented_to_subdomain_node():
    """Each GlossaryTerm's parentNode points to its subdomain GlossaryNode."""
    wus = _workunits({"reports": ["RCON"]})
    term_infos = _aspects(wus, GlossaryTermInfoClass)
    # All RCON terms are financial totals → expect a subdomain node URN as parent
    for info in term_infos:
        assert info.parentNode is not None
        assert "glossaryNode:MDRM." in info.parentNode
        # Must NOT be the root node itself
        assert info.parentNode != "urn:li:glossaryNode:MDRM"


def test_structured_property_defs_emitted():
    """StructuredPropertyDefinition aspects are emitted for reporting_forms and mnemonics."""
    wus = _workunits({"reports": ["RCON"]})
    prop_defs = _aspects(wus, StructuredPropertyDefinitionClass)
    qualified_names = {p.qualifiedName for p in prop_defs}
    assert "mdrm.reporting_forms" in qualified_names
    assert "mdrm.mnemonics" in qualified_names


def test_structured_properties_on_glossary_term():
    """Each GlossaryTerm has StructuredProperties with reporting forms and mnemonics."""
    wus = _workunits({"reports": ["FFIEC 031"]})
    sp_aspects = _aspects(wus, StructuredPropertiesClass)
    # Find the structured properties for item code 2170
    from mdrm.source import PROP_REPORTING_FORMS_URN, PROP_MNEMONICS_URN
    found_forms: list = []
    found_mnemonics: list = []
    for sp in sp_aspects:
        for assignment in sp.properties:
            if assignment.propertyUrn == PROP_REPORTING_FORMS_URN:
                found_forms.extend(assignment.values)
            elif assignment.propertyUrn == PROP_MNEMONICS_URN:
                found_mnemonics.extend(assignment.values)

    # FFIEC 031 should appear as a reporting form value
    assert "FFIEC 031" in found_forms
    # RCON and RCFD both carry item 2170 on FFIEC 031
    assert "RCON" in found_mnemonics
    assert "RCFD" in found_mnemonics


def test_custom_domain_mapping_file(tmp_path):
    """domain_mapping_file config option loads a user-supplied mapping."""
    import yaml
    custom_mapping = {
        "domains": [
            {"id": "test_domain", "name": "Test Domain",
             "subdomains": [{"id": "test_sub", "name": "Test Sub"}]}
        ],
        "rules": [
            {"type": "default", "domain": "test_domain", "subdomain": "test_sub"}
        ],
    }
    mapping_file = tmp_path / "custom_mapping.yml"
    mapping_file.write_text(yaml.dump(custom_mapping), encoding="utf-8")

    wus = _workunits({"reports": ["RCON"], "domain_mapping_file": str(mapping_file)})
    node_infos = _aspects(wus, GlossaryNodeInfoClass)
    node_names = {n.name for n in node_infos}

    assert "Test Domain" in node_names
    assert "Test Sub" in node_names
    # Default mapping domains should not appear
    assert "Credit Risk" not in node_names
