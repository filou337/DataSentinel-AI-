import shutil
import sqlite3

import pytest

from src.common.config import Paths
from src.datagen.generate import Config, generate, write


def pytest_collection_modifyitems(config, items):
    if shutil.which("java"):
        return
    skip = pytest.mark.skip(reason="Java absent : tests Spark ignorés")
    for item in items:
        if "spark" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(autouse=True)
def _no_retry_wait(monkeypatch):
    """Les relances automatiques n'attendent pas pendant les tests."""
    monkeypatch.setenv("DATASENTINEL_RETRY_DELAY_SECONDS", "0")


@pytest.fixture(scope="session")
def spark():
    from src.common.spark import get_spark

    session = get_spark("datasentinel-tests")
    yield session
    session.stop()


@pytest.fixture
def lake(tmp_path):
    """Arborescence data/ isolée, avec les CSV générés (seed par défaut)."""
    paths = Paths.under(tmp_path)
    write(paths.raw, *generate(Config()))
    return paths


def runs(paths: Paths) -> dict[str, sqlite3.Row]:
    """Dernier run de chaque pipeline."""
    conn = sqlite3.connect(paths.tracking_db)
    conn.row_factory = sqlite3.Row
    rows = conn.execute("SELECT * FROM pipeline_runs ORDER BY start_time").fetchall()
    return {r["pipeline_name"]: r for r in rows}
