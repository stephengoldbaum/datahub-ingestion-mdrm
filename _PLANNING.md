# Federal Reserve MDRM Connector — Planning Document

**Created**: 2026-03-31
**Status**: APPROVED

---

## Overview

The Federal Reserve Micro Data Reference Manual (MDRM) is the authoritative catalog of
financial and structural regulatory reporting data collected from US depository institutions,
bank holding companies, and foreign banking organizations. It defines the metadata — labels,
descriptions, and data types — for every field on every regulatory reporting form (Call Report,
FR Y-9C, etc.).

This connector imports MDRM metadata into DataHub as a governed reference catalog:
reports become browsable Datasets grouped into Containers by reporting form, and item-code
concepts become GlossaryTerms shared across all series that collect the same concept.
The entire catalog slots into the user's existing governance structure via optional
`parent_domain_urn` and `parent_term_group_urn` config — no sub-domains are created.

**Data source**: Public ZIP at `https://www.federalreserve.gov/apps/mdrm/pdf/MDRM.zip`
containing `MDRM_CSV.csv` (~87,000 rows, 180 reporting forms, 847 series mnemonics).

---

## Research Summary

### Source Classification

- **Type**: File / HTTP (no authentication required)
- **Source Category**: Reference / Regulatory Metadata (custom — closest to `api` pattern)
- **Interface**: HTTP download → ZIP → CSV parsing (no live API, no SQL)
- **Standards File**: `standards/api.md` (API source base class pattern applies)
- **Documentation**:
  - Spec: https://www.federalreserve.gov/data/mdrm.htm
  - App: https://www.federalreserve.gov/apps/mdrm/
  - Data: https://www.federalreserve.gov/apps/mdrm/pdf/MDRM.zip

### CSV Structure

- **First line**: `PUBLIC` (classification marker — skip before reading headers)
- **Columns**: `Mnemonic`, `Item Code`, `Start Date`, `End Date`, `Item Name`,
  `Confidentiality`, `ItemType`, `Reporting Form`, `Description`, `SeriesGlossary`
- **Active filter**: `End Date = "12/31/9999 12:00:00 AM"`
- **Scale**: 87,354 rows total; ~847 unique mnemonics; ~47,229 unique item codes;
  180 unique reporting forms

### MDRM Identifier Structure

```
RCON2170
├── RCON  = Series mnemonic (4 chars) — identifies the series/schedule scope
│           e.g., RCON = domestic offices, RCFD = consolidated, RIAD = income
└── 2170  = Item code (4 chars, alphanumeric) — identifies the data concept
             e.g., 2170 = "Total Assets" (reused across all series)
```

A single **Reporting Form** (e.g., `FFIEC 031`) can contain many **series mnemonics**
(e.g., RCON, RCFD, RCFN, RIAD) representing different schedules/scopes. The item code
is the shared concept that enables cross-series comparison.

### Similar DataHub Connectors

| Connector            | Relevance | Key Patterns                                                    |
| -------------------- | --------- | --------------------------------------------------------------- |
| `rdf` (FIBO)         | High      | Imports an external ontology/taxonomy as Glossary Terms + Nodes |
| `datahub-business-glossary` | High | File-based glossary import with parent node nesting      |
| `looker`             | Medium    | Container → Dataset hierarchy, GlossaryTerm tagging on fields   |
| `mode`               | Low       | Space container + dataset pattern                               |

---

## Entity Mapping

| MDRM Concept | DataHub Entity | Subtype | URN Format | Notes |
|---|---|---|---|---|
| Reporting Form (`FFIEC 031`) | `Container` | `"Reporting Form"` | `urn:li:container:[guid]` | Guid from `ReportingFormKey(form_id)`; `filer_type` in custom properties |
| Series mnemonic (`RCON`) | `Dataset` | `"Regulatory Series"` | `urn:li:dataset:(urn:li:dataPlatform:mdrm,RCON,PROD)` | Linked to parent Container |
| MDRM item (`RCON2170`) | `SchemaField` | — | Embedded in Dataset schema | `fieldPath=RCON2170`, display name from `Item Name` |
| Item code concept (`2170` = Total Assets) | `GlossaryTerm` | — | `urn:li:glossaryTerm:MDRM.[item_code]` | One term per concept; tagged on all fields with that item code |
| ItemType group (F, D, S, R, P, J) | `GlossaryNode` | — | `urn:li:glossaryNode:MDRM.[group_slug]` | Nested under `parent_term_group_urn` if set |

No DataHub Domains are created by this connector. Filer-type categorization is surfaced
as a `filer_type` custom property on each Container, derived from form number patterns:

| Pattern | `filer_type` value |
|---|---|
| `FFIEC 031`, `FFIEC 041`, `FFIEC 051` | `"Commercial Banks"` |
| `FFIEC 002` | `"Foreign Banking Organizations"` |
| `FR Y-9C`, `FR Y-9LP`, `FR Y-9SP`, `FR Y-11*`, `FR Y-8` | `"Holding Companies"` |
| `FR Y-7`, `FR 2886b` | `"Foreign Banking Organizations"` |
| `FR 29xx`, `FR 26xx` | `"Payments & Infrastructure"` |
| Mnemonic `RSSD*` | `"Supervisory & Structural"` |
| Unmatched | omitted |

The entire MDRM catalog is placed under `parent_domain_urn` (if configured) via the
`domain` parameter on each Container and Dataset.

### GlossaryNode (Term Group) Structure

```
[parent_term_group_urn]  (optional user-specified parent)
└── MDRM Terms  (urn:li:glossaryNode:MDRM.root)
      ├── Total Assets          (GlossaryTerm: MDRM.2170)
      ├── Total Deposits        (GlossaryTerm: MDRM.3210)
      └── ...terms for imported reports only
```

Flat — no sub-groups. Analysis of the CSV showed no grouping structure in the data
produces a useful taxonomy: ItemType puts 89% of terms in one bucket; the 61 mnemonic
prefix groups are half-undocumented and heavily skewed. With report filtering a typical
institution gets 400–5,400 terms — search-navigable without hierarchy.

`ItemType` is exposed as a custom property on each GlossaryTerm for filtering.
Optional future config: `term_group_by: item_type` for the "import everything" edge case.

### Naming Convention

| Entity | Display Name Source | Technical ID |
|---|---|---|
| Domain | Human label (e.g., "Commercial Banks") | Slug in URN |
| Container | Reporting form number (e.g., "FFIEC 031") — append description if known | Form string as container key |
| Dataset | `SeriesGlossary` column; fallback: `"[Form] — [Mnemonic]"` | Mnemonic as dataset name in URN |
| GlossaryTerm | `Item Name` (e.g., "Total Assets") | Item code in URN (`MDRM.2170`) |
| SchemaField | `Item Name` as display name | `fieldPath` = full MDRM id (e.g., `RCON2170`) |

Mnemonics and item codes go into **custom properties** and **descriptions** to remain
searchable without cluttering display names.

---

## Architecture Decisions

### Base Class

**Chosen**: `StatefulIngestionSourceBase`

**Rationale**: This connector reads a public static file (no auth, no pagination, no live API).
The API source pattern applies: parse-and-emit rather than SQL query. Stateful ingestion
enables deletion detection when forms or series are retired across runs.

There is no `client.py` because there is no live API to wrap. Instead, a `reader.py`
module handles download + extraction + CSV parsing.

### Data Access Strategy

Support two modes, tried in order:

1. **`local_file`** (if configured): Read directly from a local ZIP or CSV path. Useful for
   air-gapped environments or CI testing.
2. **HTTP download** (default): Fetch `mdrm_url` (defaults to the official Fed URL) at
   runtime. No caching — the file is ~1 MB and the Fed updates it periodically; fresh data
   each run is correct behavior.

### Emission Order (Topological)

Emit in this order to satisfy DataHub's parent-before-child requirement:

```
1. GlossaryNode  (MDRM root node, nested under parent_term_group_urn if configured)
2. GlossaryTerms  (one per item code, flat under root node)
3. Containers  (one per reporting form; domain_urn set to parent_domain_urn if configured)
4. Datasets  (one per mnemonic, linked to container; domain_urn set if configured)
   └── SchemaMetadata  (fields with fieldPath=MDRM_id, tagged with GlossaryTerm)
```

### Report Filtering

The connector accepts a `reports` config list accepting both reporting form names
(`"FFIEC 031"`) and series mnemonics (`"RCON"`). Resolution:

- If a **reporting form** name is given, include all mnemonics that have that form in
  their `Reporting Form` column.
- If a **series mnemonic** is given, include that mnemonic directly.
- Filtering is applied after CSV load; unmatched rows are silently dropped (reported
  in the ingestion report).
- If `reports` is empty or omitted, **all** mnemonics are imported.

### Active vs. Historical Items

**Default**: Active-only (`End Date = "12/31/9999 12:00:00 AM"`).

**Rationale**: DataHub is a discovery catalog — users want to know what's being collected
now. Historical items (discontinued fields from retired forms) add noise and confuse
analysts. The option exists for historical analysis needs.

Config flag: `include_historical: bool = False`.

### SchemaField Type Mapping

Map `ItemType` to DataHub `SchemaFieldDataType`:

| ItemType | DataHub Type | Notes |
|---|---|---|
| F (Financial) | `NumberTypeClass` | Reported dollar/count values |
| D (Derived) | `NumberTypeClass` | Calculated from other fields |
| J (Projected) | `NumberTypeClass` | Forward-looking values |
| R (Rate) | `NumberTypeClass` | Decimal (e.g., 0.28 = 28%) |
| P (Percentage) | `NumberTypeClass` | Percentage (e.g., 28 = 28%) |
| S (Structure) | `StringTypeClass` | Entity descriptors, IDs, names |

---

## Configuration Design

```yaml
source:
  type: mdrm
  config:
    # Data source (one of these two)
    mdrm_url: "https://www.federalreserve.gov/apps/mdrm/pdf/MDRM.zip"
    # local_file: "/path/to/MDRM.zip"  # or MDRM_CSV.csv directly

    # Report filtering — accepts form names ("FFIEC 031") and/or mnemonics ("RCON")
    # Omit or leave empty to import everything
    reports:
      - "FFIEC 031"
      - "FR Y-9C"
      - "RCON"

    # Taxonomy placement — slots the entire catalog into your existing governance structure
    parent_domain_urn: "urn:li:domain:financial_services"       # optional; no sub-domains created
    parent_term_group_urn: "urn:li:glossaryNode:RegulatoryData" # optional

    # Filtering
    include_historical: false   # default: active items only (End Date = 9999)

    # Standard DataHub options
    env: "PROD"
    platform_instance: null  # optional

    # Stateful ingestion
    stateful_ingestion:
      enabled: true
      remove_stale_metadata: true
```

### Config Class Inheritance

```
MDRMSourceConfig
  extends StatefulIngestionConfigBase
  extends EnvConfigMixin
  extends PlatformInstanceConfigMixin
```

---

## Capabilities to Implement

| Capability | Priority | Implementation Notes |
|---|---|---|
| `SCHEMA_METADATA` | Required | SchemaFields per Dataset (mnemonic), typed by ItemType |
| `CONTAINERS` | Required | One Container per reporting form; gen_containers() pattern |
| `DOMAINS` | Optional | Single domain placement via `parent_domain_urn`; no sub-domains |
| `GLOSSARY_TERMS` | Required | One GlossaryTerm per item code; tagged on all matching fields |
| `DESCRIPTIONS` | Required | Dataset: SeriesGlossary; Field: Description column |
| `CUSTOM_PROPERTIES` | Required | Mnemonic, item code, confidentiality, item type, start/end dates |
| `DELETION_DETECTION` | Recommended | Via stateful ingestion — detects retired forms across runs |
| `PLATFORM_INSTANCE` | Optional | Multi-instance support |

No lineage capability — the MDRM is a reference catalog, not a data pipeline.

---

## File Structure

```
src/datahub/ingestion/source/mdrm/
├── __init__.py
├── config.py             # MDRMSourceConfig (StatefulIngestionConfigBase)
├── reader.py             # Download ZIP, extract CSV, parse rows → Pydantic models
├── models.py             # MDRMRow, MDRMSeries, ReportingForm (Pydantic)
├── filer_type_mapper.py  # Form number pattern → filer_type string (custom property)
└── source.py             # MDRMSource (StatefulIngestionSourceBase)

tests/
├── unit/
│   └── test_mdrm_source.py    # Config validation, CSV parsing, domain mapping
└── integration/
    └── mdrm/
        ├── config.yml
        └── mdrm_golden.json   # Golden file (>20 events, >5 KB)
```

---

## Known Limitations

| Limitation | Impact | Workaround |
|---|---|---|
| CSV first line is `PUBLIC`, not a header | Parser must skip line 1, treat line 2 as header | Hard-coded skip in `reader.py` |
| `SeriesGlossary` sometimes empty | Dataset display name fallback needed | Construct `"[Form] — [Mnemonic]"` |
| Item codes are alphanumeric, not purely numeric | URN-safe encoding required | URL-encode item code in GlossaryTerm URN |
| 75 mnemonics appear on more than one reporting form | A mnemonic maps to one Dataset but may belong to multiple Containers | Link Dataset to primary form's Container; note all forms in custom properties |
| No official form descriptions in the CSV | Container display names are just form numbers without context | Use form number as-is; community can add descriptions manually in DataHub |
| Fed may update the ZIP without versioning | Stale metadata possible between runs | Stateful ingestion removes retired entities on next run |

---

## Implementation Plan

### Phase 1: Data Access & Models

- [ ] Create `models.py` — `MDRMRow` Pydantic model matching CSV columns
- [ ] Create `reader.py` — HTTP download, ZIP extraction, CSV parse (skip PUBLIC line),
      filter by `include_historical` and `reports`
- [ ] Add unit tests for `reader.py` (local CSV fixture, active filter, report filter)

### Phase 2: Glossary Emission

- [ ] Create `filer_type_mapper.py` — form number pattern → `filer_type` string
- [ ] Implement `_emit_glossary_node()` — single MDRM root GlossaryNode,
      nested under `parent_term_group_urn` if configured
- [ ] Implement `_emit_glossary_terms()` — one GlossaryTerm per unique item code,
      placed under its ItemType node, with `Item Name` as display name and
      `Description` as definition

### Phase 3: Dataset Emission

- [ ] Create `config.py` — `MDRMSourceConfig` with all fields
- [ ] Define `ReportingFormKey(ContainerKey)` in `source.py`
- [ ] Implement `_emit_reporting_form_container()` — one Container per form,
      using `gen_containers()`; set `domain_urn=parent_domain_urn` if configured;
      add `filer_type` custom property; emit before child Datasets
- [ ] Implement `_emit_series_dataset()` — one Dataset per mnemonic;
      `SeriesGlossary` as description; link to Container via `add_dataset_to_container()`;
      emit `DataPlatformInstance` aspect (always required)
- [ ] Implement `_emit_schema_metadata()` — one SchemaField per MDRM row in the
      series; `fieldPath` = MDRM id (e.g., `RCON2170`); display name = `Item Name`;
      tag with `GlossaryTerm` URN; include custom properties for mnemonic, item code,
      confidentiality, start/end dates

### Phase 4: Registration & Wiring

- [ ] Register `mdrm` in `setup.py` entry points
- [ ] Implement `get_report()` and stale entity removal handler
- [ ] Implement `test_connection()` — verify URL is reachable (or local file exists)

### Phase 5: Testing

- [ ] Unit tests ≥ 80% coverage: config validation, domain mapping, CSV parsing,
      entity URN generation
- [ ] Integration test with golden file: use a small fixture CSV (2 forms, 4 mnemonics,
      20 items) to produce deterministic output; validate containers, datasets, schema
      fields, glossary terms all appear
- [ ] Verify GlossaryTerm is correctly tagged on SchemaFields across two different
      Datasets that share an item code

---

## Approval

- [x] User approved this plan on: 2026-03-31
- [x] Approval message: "yes"
