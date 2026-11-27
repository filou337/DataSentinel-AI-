"""Le générateur doit être reproductible, et son manifeste doit décrire exactement
les anomalies présentes dans les CSV. Ces tests recalculent chaque anomalie de façon
indépendante avec pandas : ils servent aussi de spécification au futur moteur Data Quality."""

import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from src.datagen.generate import CATEGORIES, Config, generate, write

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    out = tmp_path_factory.mktemp("raw")
    datasets, manifest, meta = generate(Config())
    write(out, datasets, manifest, meta)
    read = lambda name: pd.read_csv(out / f"{name}.csv", dtype=str, keep_default_na=False)  # noqa: E731
    frames = {
        "crm_customers": read("crm/customers"),
        "crm_leads": read("crm/leads"),
        "erp_orders": read("erp/orders"),
        "erp_products": read("erp/products"),
    }
    return out, frames, manifest.entries, meta


def keys_for(entries, anomaly, dataset, column):
    matches = [e for e in entries if (e["anomaly"], e["dataset"], e["column"]) == (anomaly, dataset, column)]
    assert len(matches) == 1, f"manifeste : {anomaly}/{dataset}.{column} absent ou en double"
    return set(matches[0]["keys"])


def test_reproducible(tmp_path):
    for run in ("a", "b"):
        write(tmp_path / run, *generate(Config()))
    for f in sorted((tmp_path / "a").rglob("*")):
        if f.is_file():
            assert f.read_bytes() == (tmp_path / "b" / f.relative_to(tmp_path / "a")).read_bytes(), f.name


def test_other_seed_gives_other_data():
    a, _, _ = generate(Config(seed=1))
    b, _, _ = generate(Config(seed=2))
    assert a["erp/orders"] != b["erp/orders"]


def test_missing_values(generated):
    _, f, entries, _ = generated
    c, o, p = f["crm_customers"], f["erp_orders"], f["erp_products"]
    assert set(c.loc[c.email == "", "customer_id"]) == keys_for(entries, "MISSING_VALUE", "crm_customers", "email")
    assert set(o.loc[o.order_date == "", "order_id"]) == keys_for(entries, "MISSING_VALUE", "erp_orders", "order_date")
    assert set(p.loc[p.category == "", "product_id"]) == keys_for(entries, "MISSING_VALUE", "erp_products", "category")


def test_invalid_email_formats(generated):
    _, f, entries, _ = generated
    for ds, key in (("crm_customers", "customer_id"), ("crm_leads", "lead_id")):
        df = f[ds]
        bad = df[(df.email != "") & ~df.email.str.match(EMAIL_RE)]
        assert set(bad[key]) == keys_for(entries, "INVALID_FORMAT", ds, "email")


def test_orphan_references(generated):
    _, f, entries, _ = generated
    o = f["erp_orders"]
    orphans_c = set(o.loc[~o.customer_id.isin(f["crm_customers"].customer_id), "order_id"])
    orphans_p = set(o.loc[~o.product_id.isin(f["erp_products"].product_id), "order_id"])
    assert orphans_c == keys_for(entries, "ORPHAN_REFERENCE", "erp_orders", "customer_id")
    assert orphans_p == keys_for(entries, "ORPHAN_REFERENCE", "erp_orders", "product_id")


def test_invalid_values(generated):
    _, f, entries, _ = generated
    o = f["erp_orders"]
    assert set(o.loc[o.quantity.astype(int) <= 0, "order_id"]) == keys_for(entries, "INVALID_VALUE", "erp_orders", "quantity")
    assert set(o.loc[o.unit_price.astype(float) <= 0, "order_id"]) == keys_for(entries, "INVALID_VALUE", "erp_orders", "unit_price")


def test_price_out_of_range(generated):
    _, f, entries, _ = generated
    p = f["erp_products"]
    known = p[p.category != ""]
    out = known[[float(r.list_price) > CATEGORIES[r.category][1] for r in known.itertuples()]]
    assert set(out.product_id) == keys_for(entries, "OUT_OF_RANGE", "erp_products", "list_price")


def test_temporal_inconsistencies(generated):
    _, f, entries, meta = generated
    ref = meta["reference_datetime"]
    c, o, leads = f["crm_customers"], f["erp_orders"], f["crm_leads"]
    assert set(c.loc[c.updated_at < c.created_at, "customer_id"]) == keys_for(entries, "TEMPORAL_INCONSISTENCY", "crm_customers", "updated_at")
    assert set(o.loc[o.order_date > ref[:10], "order_id"]) == keys_for(entries, "TEMPORAL_INCONSISTENCY", "erp_orders", "order_date")
    assert set(leads.loc[leads.created_at > ref, "lead_id"]) == keys_for(entries, "TEMPORAL_INCONSISTENCY", "crm_leads", "created_at")


def test_duplicates(generated):
    _, f, entries, _ = generated
    c = f["crm_customers"]
    exact = set(c.loc[c.duplicated(keep=False), "customer_id"])
    assert exact == keys_for(entries, "DUPLICATE", "crm_customers", "customer_id")
    # Doublons d'email après dédoublonnage sur l'identifiant (ordre prévu en Silver).
    dedup = c.drop_duplicates()
    with_email = dedup[dedup.email != ""]
    by_email = set(with_email.loc[with_email.email.duplicated(keep=False), "customer_id"])
    assert by_email == keys_for(entries, "DUPLICATE", "crm_customers", "email")


def test_crm_freshness_breaches_sla(generated):
    _, _, _, meta = generated
    ref = datetime.fromisoformat(meta["reference_datetime"])
    crm = meta["sources"]["crm"]
    lag_hours = (ref - datetime.fromisoformat(crm["extracted_at"])).total_seconds() / 3600
    assert lag_hours > crm["freshness_sla_hours"]


def test_no_unexpected_anomalies(generated):
    """Toute ligne hors manifeste est propre : aucune anomalie non déclarée."""
    _, f, entries, _ = generated
    flagged = {}
    for e in entries:
        flagged.setdefault(e["dataset"], set()).update(e["keys"])
    o = f["erp_orders"]
    clean = o[~o.order_id.isin(flagged["erp_orders"])]
    assert (clean.order_date != "").all()
    assert (clean.quantity.astype(int) > 0).all()
    assert (clean.unit_price.astype(float) > 0).all()
    c = f["crm_customers"]
    clean_c = c[~c.customer_id.isin(flagged["crm_customers"])]
    assert clean_c.email.str.match(EMAIL_RE).all()
    assert clean_c.customer_id.is_unique and clean_c.email.is_unique


def test_generated_files_match_generator():
    """Si data/raw/ a été généré, il doit correspondre au générateur actuel."""
    raw = Path(__file__).resolve().parents[1] / "data" / "raw"
    if not (raw / "anomalies_manifest.json").exists():
        pytest.skip("data/raw non généré (make data)")
    datasets, _, _ = generate(Config())
    on_disk = pd.read_csv(raw / "erp" / "orders.csv", dtype=str, keep_default_na=False)
    assert on_disk.to_dict("records") == datasets["erp/orders"]
