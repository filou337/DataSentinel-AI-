"""Chargement et validation du catalogue, du lineage et du glossaire (config/*.yaml)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict

from src.common.config import CONFIG_DIR

Classification = Literal["public", "interne", "confidentiel", "personnel"]
Layer = Literal["raw", "bronze", "silver", "quarantine", "gold", "consumption"]
PHYSICAL_LAYERS = ("bronze", "silver", "quarantine", "gold")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Owner(_Strict):
    owner_id: str
    name_or_role: str
    team: str
    contact_reference: str


class ColumnDoc(_Strict):
    business_name: str
    definition: str
    classification: Classification | None = None
    nullable: bool


class Asset(_Strict):
    asset_id: str
    layer: Layer
    description: str = ""
    dataset: str | None = None  # jeu source dont le dictionnaire s'applique
    source_system: str | None = None
    owner_id: str | None = None
    steward_id: str | None = None
    refresh: str
    critical: bool
    columns: dict[str, ColumnDoc] = {}  # colonnes propres (ex. Gold)

    @property
    def table(self) -> str:
        """Nom de table physique : partie après le préfixe de couche."""
        return self.asset_id.split(".", 1)[1]


class Edge(_Strict):
    from_asset: str
    to_asset: str
    transformation_name: str
    pipeline_name: str


class Term(_Strict):
    term: str
    definition: str
    owner_id: str
    formula: str | None = None
    related_assets: list[str] = []


@dataclass
class Catalog:
    owners: dict[str, Owner]
    datasets: dict[str, dict[str, ColumnDoc]]
    technical_columns: dict[str, ColumnDoc]
    assets: dict[str, Asset]
    edges: list[Edge]
    terms: list[Term]

    def business_columns(self, asset: Asset) -> dict[str, ColumnDoc]:
        """Colonnes métier attendues pour l'asset (dictionnaire du jeu source ou colonnes propres)."""
        return {**self.datasets.get(asset.dataset or "", {}), **asset.columns}

    def column_doc(self, asset: Asset, column: str) -> ColumnDoc | None:
        return self.business_columns(asset).get(column) or self.technical_columns.get(column)

    def upstream(self, asset_id: str) -> list[Edge]:
        """Toutes les arêtes en amont d'un asset (parcours en largeur)."""
        seen, out, queue = {asset_id}, [], deque([asset_id])
        while queue:
            current = queue.popleft()
            for e in self.edges:
                if e.to_asset == current:
                    out.append(e)
                    if e.from_asset not in seen:
                        seen.add(e.from_asset)
                        queue.append(e.from_asset)
        return out

    def traces_to_source(self, asset_id: str) -> bool:
        return any(self.assets.get(e.from_asset) and self.assets[e.from_asset].layer == "raw" for e in self.upstream(asset_id))


def _read(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def load_catalog(config_dir: Path = CONFIG_DIR) -> Catalog:
    cat = _read(config_dir / "catalog.yaml")
    assets = [Asset(**a) for a in cat["assets"]]
    ids = [a.asset_id for a in assets]
    dup = sorted({i for i in ids if ids.count(i) > 1})
    if dup:
        raise ValueError(f"asset_id en double : {dup}")
    return Catalog(
        owners={o["owner_id"]: Owner(**o) for o in cat["owners"]},
        datasets={name: {c: ColumnDoc(**d) for c, d in cols.items()} for name, cols in cat["datasets"].items()},
        technical_columns={c: ColumnDoc(**d) for c, d in cat["technical_columns"].items()},
        assets={a.asset_id: a for a in assets},
        edges=[Edge(**e) for e in _read(config_dir / "lineage.yaml")["edges"]],
        terms=[Term(**t) for t in _read(config_dir / "glossary.yaml")["terms"]],
    )
