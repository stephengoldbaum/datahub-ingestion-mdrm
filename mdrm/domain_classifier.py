"""Classify MDRM item codes into business domain and sub-group."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import yaml

_DEFAULT_MAPPING = Path(__file__).parent / "data" / "domain_mapping.yml"


@dataclass(frozen=True)
class DomainInfo:
    domain_id: str
    domain_name: str
    subdomain_id: str
    subdomain_name: str


def load_classifier(mapping_file: Optional[str] = None) -> "DomainClassifier":
    path = Path(mapping_file) if mapping_file else _DEFAULT_MAPPING
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return DomainClassifier(data)


class DomainClassifier:
    def __init__(self, data: dict) -> None:
        # Build domain/subdomain name lookups keyed by id
        self._domains: Dict[str, str] = {}
        self._subdomains: Dict[str, str] = {}  # "{domain_id}.{subdomain_id}" → name
        self._domain_order: List[str] = []

        for domain in data["domains"]:
            did = domain["id"]
            self._domains[did] = domain["name"]
            self._domain_order.append(did)
            for sub in domain.get("subdomains", []):
                self._subdomains[f"{did}.{sub['id']}"] = sub["name"]

        self._rules: list = data["rules"]

    # ------------------------------------------------------------------
    # Classification
    # ------------------------------------------------------------------

    def classify(self, item_code: str, item_type: str) -> DomainInfo:
        code = item_code.strip().upper()
        is_numeric = code.isdigit()
        numeric_val = int(code) if is_numeric else None
        alpha_prefix = code[0] if code and not is_numeric else None

        for rule in self._rules:
            rtype = rule["type"]
            if rtype == "numeric_range" and is_numeric:
                if rule["min"] <= numeric_val <= rule["max"]:  # type: ignore[operator]
                    return self._make(rule["domain"], rule["subdomain"])
            elif rtype == "alpha_prefix" and alpha_prefix is not None:
                if alpha_prefix == rule["prefix"]:
                    return self._make(rule["domain"], rule["subdomain"])
            elif rtype == "item_type":
                if item_type.strip().upper() == rule["value"]:
                    return self._make(rule["domain"], rule["subdomain"])
            elif rtype == "default":
                return self._make(rule["domain"], rule["subdomain"])

        # Unreachable if mapping has a default rule, but satisfies type checker
        return self._make("operational_data", "other_assets")

    # ------------------------------------------------------------------
    # Introspection (used by source.py to emit all nodes)
    # ------------------------------------------------------------------

    def domains_in_order(self) -> List[Tuple[str, str]]:
        """Return (domain_id, domain_name) pairs in declaration order."""
        return [(did, self._domains[did]) for did in self._domain_order]

    def subdomains_for(self, domain_id: str) -> List[Tuple[str, str]]:
        """Return (subdomain_id, subdomain_name) pairs for a given domain."""
        prefix = f"{domain_id}."
        return [
            (key[len(prefix):], name)
            for key, name in self._subdomains.items()
            if key.startswith(prefix)
        ]

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _make(self, domain_id: str, subdomain_id: str) -> DomainInfo:
        sub_key = f"{domain_id}.{subdomain_id}"
        return DomainInfo(
            domain_id=domain_id,
            domain_name=self._domains[domain_id],
            subdomain_id=subdomain_id,
            subdomain_name=self._subdomains[sub_key],
        )
