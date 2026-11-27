"""Chargement de la configuration (settings.yaml + datasets.yaml)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "config"


@dataclass(frozen=True)
class Paths:
    raw: Path
    bronze: Path
    silver: Path
    gold: Path
    quarantine: Path
    logs: Path
    tracking_db: Path

    @classmethod
    def under(cls, root: Path) -> "Paths":
        """Arborescence standard sous `root` (utile pour les tests)."""
        data = root / "data"
        return cls(
            raw=data / "raw",
            bronze=data / "bronze",
            silver=data / "silver",
            gold=data / "gold",
            quarantine=data / "quarantine",
            logs=root / "logs",
            tracking_db=data / "datasentinel.db",
        )


@dataclass(frozen=True)
class DatasetSpec:
    source_system: str  # ERP | CRM
    name: str  # orders, customers...
    file: str  # chemin relatif à data/raw
    business_key: str
    columns: dict[str, str]  # nom -> type Spark SQL

    @property
    def table(self) -> str:
        """Nom de table : <source>_<dataset>, ex. crm_customers."""
        return f"{self.source_system.lower()}_{self.name}"


def load_settings() -> dict:
    return yaml.safe_load((CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"))


def load_datasets(source: str | None = None) -> list[DatasetSpec]:
    raw = yaml.safe_load((CONFIG_DIR / "datasets.yaml").read_text(encoding="utf-8"))
    specs = [
        DatasetSpec(source_system=src.upper(), name=name, **spec)
        for src, datasets in raw.items()
        for name, spec in datasets.items()
    ]
    if source:
        specs = [s for s in specs if s.source_system == source.upper()]
    return specs


def default_paths() -> Paths:
    """Racine du projet, ou DATASENTINEL_ROOT si défini (tests, démo sur un autre jeu)."""
    return Paths.under(Path(os.environ.get("DATASENTINEL_ROOT", PROJECT_ROOT)))
