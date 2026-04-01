"""Pydantic models for MDRM CSV rows."""
from __future__ import annotations

import html
from typing import Optional
from pydantic import BaseModel, Field, validator


class MDRMRow(BaseModel):
    """One row from MDRM_CSV.csv — a single (mnemonic, item_code) pair on a reporting form."""

    mnemonic: str = Field(description="4-char series prefix, e.g. RCON")
    item_code: str = Field(description="4-char item code, e.g. 2170 or A012")
    start_date: str = Field(description="Collection start date")
    end_date: str = Field(description="Collection end date; '9999' suffix = still active")
    item_name: str = Field(description="Human-readable label, e.g. 'Total Assets'")
    confidentiality: str = Field(description="Y = confidential, N = public")
    item_type: str = Field(description="F/D/J/R/S/E/P — see ITEM_TYPE_LABELS")
    reporting_form: str = Field(description="Regulatory form name, e.g. 'FFIEC 031'")
    description: str = Field(default="", description="Full item description from form instructions")
    series_glossary: str = Field(default="", description="Mnemonic-level description")

    @validator("mnemonic", "item_code", pre=True)
    def strip_whitespace(cls, v: str) -> str:
        return v.strip()

    @validator("item_name", "description", "series_glossary", "reporting_form", pre=True)
    def strip_text(cls, v: str) -> str:
        if not v:
            return ""
        # CSV descriptions use HTML entities (e.g. &#x0D; for CR) — unescape them,
        # then normalise Windows CRLF to LF so paragraphs render correctly.
        return html.unescape(v).replace("\r\n", "\n").replace("\r", "\n").strip()

    @property
    def mdrm_id(self) -> str:
        """Full 8-char MDRM identifier, e.g. RCON2170."""
        return f"{self.mnemonic}{self.item_code}"

    @property
    def is_active(self) -> bool:
        """True when end_date contains '9999' (the Fed's sentinel for 'still collected')."""
        return "9999" in self.end_date


# Human-readable labels for ItemType codes
ITEM_TYPE_LABELS: dict[str, str] = {
    "F": "Reported Financial",
    "D": "Derived",
    "J": "Projected",
    "R": "Rate",
    "S": "Structural",
    "E": "Examination/Supervisory",
    "P": "Percentage",
}
