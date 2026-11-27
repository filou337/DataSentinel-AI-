"""Chargement et validation des règles qualité (config/quality_rules.yaml)."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, model_validator

from src.common.config import CONFIG_DIR

CheckType = Literal["not_null", "unique", "regex", "accepted_values", "foreign_key", "range", "not_future", "expression", "freshness"]
REQUIRED_PARAMS: dict[str, set[str]] = {
    "regex": {"pattern"},
    "accepted_values": {"values"},
    "foreign_key": {"ref_dataset", "ref_column"},
    "expression": {"condition"},
    "freshness": {"max_age_hours"},
}
RANGE_PARAMS = {"min", "max", "min_exclusive", "max_exclusive"}
SEVERITY_WEIGHTS = {"LOW": 1, "MEDIUM": 2, "HIGH": 3, "CRITICAL": 4}


class Check(BaseModel):
    model_config = ConfigDict(extra="allow")
    type: CheckType

    @model_validator(mode="after")
    def _params(self) -> "Check":
        params = set(self.model_extra or {})
        missing = REQUIRED_PARAMS.get(self.type, set()) - params
        if missing:
            raise ValueError(f"check {self.type} : paramètres manquants {sorted(missing)}")
        if self.type == "range" and not params & RANGE_PARAMS:
            raise ValueError("check range : au moins une borne attendue")
        return self

    def param(self, name: str, default=None):
        return (self.model_extra or {}).get(name, default)


class Rule(BaseModel):
    model_config = ConfigDict(extra="forbid")
    rule_id: str
    rule_version: int
    dataset: str
    column: str
    dimension: Literal["completeness", "uniqueness", "validity", "integrity", "consistency", "freshness", "accuracy"]
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    blocking: bool
    description: str
    owner_role: str
    check: Check

    @property
    def row_level(self) -> bool:
        return self.check.type != "freshness"


def load_rules(path: Path | None = None) -> list[Rule]:
    raw = yaml.safe_load((path or CONFIG_DIR / "quality_rules.yaml").read_text(encoding="utf-8"))
    rules = [Rule(**r) for r in raw["rules"]]
    ids = [r.rule_id for r in rules]
    dup = {i for i in ids if ids.count(i) > 1}
    if dup:
        raise ValueError(f"rule_id en double : {sorted(dup)}")
    return rules
