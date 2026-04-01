"""Map reporting form names to human-readable filer type labels."""
from __future__ import annotations

import re
from typing import Optional

# Rules are evaluated in order; first match wins.
_RULES: list[tuple[re.Pattern[str], str]] = [
    # Foreign banking — check before generic FFIEC 002 rule
    (re.compile(r"^FR\s+Y-7", re.I), "Foreign Banking Organizations"),
    (re.compile(r"^FR\s+2886", re.I), "Foreign Banking Organizations"),
    (re.compile(r"^FFIEC\s+002\b", re.I), "Foreign Banking Organizations"),
    # Commercial bank call reports
    (re.compile(r"^FFIEC\s+0[345]\d\b", re.I), "Commercial Banks"),
    (re.compile(r"^FFIEC\s+00[12]\b", re.I), "Commercial Banks"),
    # Holding companies (FR Y-series, excluding Y-7)
    (re.compile(r"^FR\s+Y-", re.I), "Holding Companies"),
    # Payments & infrastructure
    (re.compile(r"^FR\s+29\d\d\b", re.I), "Payments & Infrastructure"),
    (re.compile(r"^FR\s+26\d\d\b", re.I), "Payments & Infrastructure"),
    (re.compile(r"^FR\s+2052", re.I), "Payments & Infrastructure"),
    # Supervisory / structural — RSSD series handled at mnemonic level in source
]


def get_filer_type(reporting_form: str) -> Optional[str]:
    """
    Return a human-readable filer type for a reporting form name, or None if
    no rule matches.

    Examples:
        >>> get_filer_type("FFIEC 031")
        'Commercial Banks'
        >>> get_filer_type("FR Y-9C")
        'Holding Companies'
        >>> get_filer_type("FR Y-7")
        'Foreign Banking Organizations'
    """
    for pattern, label in _RULES:
        if pattern.search(reporting_form):
            return label
    return None
