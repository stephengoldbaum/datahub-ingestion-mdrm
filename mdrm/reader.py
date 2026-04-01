"""Download and parse the MDRM ZIP/CSV from the Federal Reserve."""
from __future__ import annotations

import csv
import io
import logging
import zipfile
from pathlib import Path
from typing import Iterator, List, Optional, Set

import requests

from .models import MDRMRow

logger = logging.getLogger(__name__)

DEFAULT_MDRM_URL = "https://www.federalreserve.gov/apps/mdrm/pdf/MDRM.zip"
_CSV_FILENAME = "MDRM_CSV.csv"
_ENCODING = "latin-1"
# The CSV's first line is the classification marker "PUBLIC"; headers are on line 2.
_HEADER_LINE_INDEX = 1


def read_mdrm(
    *,
    mdrm_url: str = DEFAULT_MDRM_URL,
    local_file: Optional[str] = None,
    include_historical: bool = False,
    reports: Optional[List[str]] = None,
) -> Iterator[MDRMRow]:
    """
    Yield MDRMRow objects from the MDRM dataset.

    Args:
        mdrm_url:           URL of the MDRM ZIP (used when local_file is not set).
        local_file:         Path to a local .zip or .csv file; skips HTTP download.
        include_historical: When False (default) only rows whose end_date contains
                            '9999' (active items) are returned.
        reports:            Optional list of reporting form names (e.g. "FFIEC 031")
                            and/or series mnemonics (e.g. "RCON") to filter to.
                            When None or empty, all rows are returned.
    """
    raw_lines = _load_csv_lines(mdrm_url=mdrm_url, local_file=local_file)
    rows = _parse_lines(raw_lines)

    report_forms, report_mnemonics = _split_report_filter(reports)

    for row in rows:
        if not include_historical and not row.is_active:
            continue
        if report_forms or report_mnemonics:
            form_match = any(f in row.reporting_form for f in report_forms)
            mnemonic_match = row.mnemonic in report_mnemonics
            if not form_match and not mnemonic_match:
                continue
        yield row


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _load_csv_lines(*, mdrm_url: str, local_file: Optional[str]) -> list[str]:
    """Return raw lines from the CSV, using local_file if provided."""
    if local_file:
        path = Path(local_file)
        if path.suffix.lower() == ".zip":
            return _lines_from_zip(path.read_bytes())
        else:
            return path.read_text(encoding=_ENCODING).splitlines()

    logger.info("Downloading MDRM data from %s", mdrm_url)
    response = requests.get(mdrm_url, timeout=60)
    response.raise_for_status()
    return _lines_from_zip(response.content)


def _lines_from_zip(data: bytes) -> list[str]:
    """Extract MDRM_CSV.csv from a ZIP archive and return its lines."""
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        names = zf.namelist()
        csv_name = next((n for n in names if n.upper() == _CSV_FILENAME.upper()), None)
        if csv_name is None:
            raise ValueError(
                f"Could not find {_CSV_FILENAME} in ZIP. Contents: {names}"
            )
        raw = zf.read(csv_name).decode(_ENCODING)
        return raw.splitlines()


def _parse_lines(lines: list[str]) -> Iterator[MDRMRow]:
    """
    Parse CSV lines into MDRMRow objects.

    Line 0: "PUBLIC" classification marker — skipped.
    Line 1: column headers.
    Lines 2+: data rows.
    """
    if len(lines) < 2:
        raise ValueError("MDRM CSV appears empty or malformed.")

    header_line = lines[_HEADER_LINE_INDEX]
    headers = [h.strip() for h in header_line.split(",")]

    # Normalise header names to our model field names
    _HEADER_MAP = {
        "Mnemonic": "mnemonic",
        "Item Code": "item_code",
        "Start Date": "start_date",
        "End Date": "end_date",
        "Item Name": "item_name",
        "Confidentiality": "confidentiality",
        "ItemType": "item_type",
        "Reporting Form": "reporting_form",
        "Description": "description",
        "SeriesGlossary": "series_glossary",
    }

    reader = csv.DictReader(lines[_HEADER_LINE_INDEX + 1 :], fieldnames=headers)
    for raw in reader:
        mapped = {_HEADER_MAP[k]: v for k, v in raw.items() if k in _HEADER_MAP}
        # Skip rows that have no mnemonic (blank trailing lines)
        if not mapped.get("mnemonic", "").strip():
            continue
        try:
            yield MDRMRow(**mapped)
        except Exception as exc:
            logger.debug("Skipping malformed row %s: %s", raw, exc)


def _split_report_filter(
    reports: Optional[List[str]],
) -> tuple[Set[str], Set[str]]:
    """
    Separate a mixed list of report filters into two sets:
      - report_forms:     strings that look like form names ("FFIEC 031", "FR Y-9C")
      - report_mnemonics: 4-char uppercase alpha strings ("RCON", "BHCK")
    """
    if not reports:
        return set(), set()

    forms: Set[str] = set()
    mnemonics: Set[str] = set()
    for item in reports:
        item = item.strip()
        # A mnemonic is exactly 4 uppercase letters (possibly followed by digits)
        # but always starts with letters; form names contain spaces or digits
        if len(item) == 4 and item.isalpha() and item.isupper():
            mnemonics.add(item)
        else:
            forms.add(item)
    return forms, mnemonics
