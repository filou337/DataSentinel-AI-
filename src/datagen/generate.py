"""Générateur de données ERP/CRM fictives avec anomalies injectées.

Reproductible : même seed + même date de référence => fichiers identiques octet par octet.
Chaque anomalie injectée est consignée dans `data/raw/anomalies_manifest.json`.
Ce manifeste sert de vérité terrain : le moteur Data Quality devra retrouver
exactement ces anomalies, et rien d'autre.

Usage :
    python -m src.datagen.generate [--seed 42] [--reference-date 2026-11-27] [--out data/raw]
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

FIRST_NAMES = [
    "Alice", "Bruno", "Chloé", "David", "Emma", "Fatou", "Gabriel", "Hugo", "Inès", "Jules",
    "Karim", "Léa", "Mathis", "Nina", "Omar", "Paul", "Quentin", "Rose", "Sami", "Théo",
    "Ugo", "Valentine", "Wassim", "Yasmine", "Zoé",
]
LAST_NAMES = [
    "Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit", "Durand", "Leroy",
    "Moreau", "Simon", "Laurent", "Lefebvre", "Michel", "Garcia", "Diallo", "Bonnet", "Mercier",
]
CITIES = ["Paris", "Lyon", "Marseille", "Toulouse", "Nantes", "Lille", "Bordeaux", "Rennes", "Strasbourg"]
CATEGORIES = {
    "Matériaux": (20, 300),
    "Outillage": (15, 800),
    "Équipement": (100, 5000),
    "Consommables": (2, 60),
    "Sécurité": (10, 250),
}
ORDER_STATUSES = ["CREATED", "VALIDATED", "SHIPPED", "DELIVERED", "CANCELLED"]
LEAD_STATUSES = ["NEW", "CONTACTED", "QUALIFIED", "LOST", "CONVERTED"]
LEAD_SOURCES = ["website", "salon", "partner", "phone", "linkedin"]

# Délai attendu de rafraîchissement du CRM (en heures) : au-delà, anomalie de fraîcheur.
CRM_FRESHNESS_SLA_HOURS = 24
# Retard simulé de l'extraction CRM (scénario de désynchronisation ERP/CRM).
CRM_EXTRACT_DELAY_HOURS = 72


@dataclass
class Config:
    seed: int = 42
    reference_date: date = date(2026, 11, 27)
    n_customers: int = 500
    n_late_customers: int = 25  # clients créés côté métier mais absents de l'extraction CRM
    n_products: int = 50
    n_orders: int = 3000
    n_leads: int = 400


@dataclass
class Manifest:
    """Trace de chaque anomalie injectée : type, dataset, colonne, clés concernées."""

    entries: list[dict] = field(default_factory=list)

    def add(self, anomaly: str, dataset: str, column: str, key_column: str, keys: list, note: str = "") -> None:
        self.entries.append(
            {
                "anomaly": anomaly,
                "dataset": dataset,
                "column": column,
                "key_column": key_column,
                "count": len(keys),
                "keys": sorted(keys),
                "note": note,
            }
        )


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def _pick(rng: random.Random, pool: list[int], k: int) -> list[int]:
    """Tire k indices sans remise dans `pool` et les retire du pool (anomalies disjointes)."""
    chosen = rng.sample(pool, k)
    for i in chosen:
        pool.remove(i)
    return chosen


def _random_dt(rng: random.Random, start: datetime, end: datetime) -> datetime:
    span = int((end - start).total_seconds())
    return start + timedelta(seconds=rng.randint(0, span))


def _email(first: str, last: str, n: int) -> str:
    ascii_first = first.lower().translate(str.maketrans("éèëïô", "eeeio"))
    return f"{ascii_first}.{last.lower()}{n}@example.com"


def _phone(rng: random.Random) -> str:
    return "+33 6 " + " ".join(f"{rng.randint(0, 99):02d}" for _ in range(4))


def generate(cfg: Config) -> tuple[dict[str, list[dict]], Manifest, dict]:
    rng = random.Random(cfg.seed)
    manifest = Manifest()
    ref = datetime.combine(cfg.reference_date, datetime.min.time()).replace(hour=6)
    history_start = ref - timedelta(days=365)
    crm_extracted_at = ref - timedelta(hours=CRM_EXTRACT_DELAY_HOURS)

    # ---------------- CRM : customers ----------------
    all_customers = []
    for i in range(1, cfg.n_customers + cfg.n_late_customers + 1):
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        created = _random_dt(rng, history_start, crm_extracted_at - timedelta(days=5))
        updated = _random_dt(rng, created, crm_extracted_at)
        all_customers.append(
            {
                "customer_id": f"C{i:05d}",
                "full_name": f"{first} {last}",
                "email": _email(first, last, i),
                "phone": _phone(rng),
                "city": rng.choice(CITIES),
                "created_at": _iso(created),
                "updated_at": _iso(updated),
            }
        )
    # Les derniers clients ont été créés après l'extraction CRM : ils existent pour l'ERP,
    # pas encore dans le fichier CRM. D'où les références orphelines côté commandes.
    late_customers = all_customers[cfg.n_customers:]
    for c in late_customers:
        created = _random_dt(rng, crm_extracted_at, ref - timedelta(hours=1))
        c["created_at"] = c["updated_at"] = _iso(created)
    customers = all_customers[: cfg.n_customers]

    pool = list(range(len(customers)))
    idx = _pick(rng, pool, 8)
    for i in idx:
        customers[i]["email"] = ""
    manifest.add("MISSING_VALUE", "crm_customers", "email", "customer_id", [customers[i]["customer_id"] for i in idx])

    idx = _pick(rng, pool, 6)
    bad_formats = ["jean.dupont@", "no-at-sign.example.com", "a@b", "x y@example.com", "@example.com", "test@@example.com"]
    for i, bad in zip(idx, bad_formats):
        customers[i]["email"] = bad
    manifest.add("INVALID_FORMAT", "crm_customers", "email", "customer_id", [customers[i]["customer_id"] for i in idx])

    idx = _pick(rng, pool, 5)
    for i in idx:
        created = datetime.fromisoformat(customers[i]["created_at"])
        customers[i]["updated_at"] = _iso(created - timedelta(days=rng.randint(1, 30)))
    manifest.add(
        "TEMPORAL_INCONSISTENCY", "crm_customers", "updated_at", "customer_id",
        [customers[i]["customer_id"] for i in idx], "updated_at < created_at",
    )

    # Doublons d'email : nouvelle fiche (nouvel id) reprenant l'email d'une fiche existante.
    sources = _pick(rng, pool, 5)
    dup_ids = []
    for n, i in enumerate(sources, start=1):
        dup = dict(customers[i])
        dup["customer_id"] = f"C9{n:04d}"
        dup["phone"] = _phone(rng)
        customers.append(dup)
        dup_ids += [customers[i]["customer_id"], dup["customer_id"]]
    manifest.add("DUPLICATE", "crm_customers", "email", "customer_id", dup_ids, "même email, identifiants différents")

    # Doublons exacts sur l'identifiant (ligne extraite deux fois).
    idx = _pick(rng, pool, 3)
    for i in idx:
        customers.append(dict(customers[i]))
    manifest.add("DUPLICATE", "crm_customers", "customer_id", "customer_id", [customers[i]["customer_id"] for i in idx], "ligne dupliquée à l'identique")

    rng.shuffle(customers)

    # ---------------- ERP : products ----------------
    products = []
    for i in range(1, cfg.n_products + 1):
        cat = rng.choice(list(CATEGORIES))
        lo, hi = CATEGORIES[cat]
        products.append(
            {
                "product_id": f"P{i:04d}",
                "product_name": f"{cat} article {i}",
                "category": cat,
                "list_price": f"{rng.uniform(lo, hi):.2f}",
            }
        )
    product_prices = {p["product_id"]: float(p["list_price"]) for p in products}
    pool = list(range(len(products)))
    idx = _pick(rng, pool, 3)
    for i in idx:
        products[i]["category"] = ""
    manifest.add("MISSING_VALUE", "erp_products", "category", "product_id", [products[i]["product_id"] for i in idx])

    idx = _pick(rng, pool, 2)
    for i in idx:
        lo, hi = CATEGORIES[products[i]["category"]]
        products[i]["list_price"] = f"{hi * rng.uniform(20, 50):.2f}"
    manifest.add(
        "OUT_OF_RANGE", "erp_products", "list_price", "product_id",
        [products[i]["product_id"] for i in idx], "prix hors plage de la catégorie (cf. CATEGORIES)",
    )

    # ---------------- ERP : orders ----------------
    known_ids = [c["customer_id"] for c in all_customers[: cfg.n_customers]]
    late_ids = [c["customer_id"] for c in late_customers]
    orders = []
    for i in range(1, cfg.n_orders + 1):
        pid = rng.choice(products)["product_id"]
        orders.append(
            {
                "order_id": f"O{i:06d}",
                "customer_id": rng.choice(known_ids),
                "product_id": pid,
                "order_date": _random_dt(rng, history_start, ref - timedelta(hours=1)).strftime("%Y-%m-%d"),
                "quantity": str(rng.randint(1, 20)),
                "unit_price": f"{product_prices[pid] * rng.uniform(0.9, 1.0):.2f}",
                "order_status": rng.choice(ORDER_STATUSES),
            }
        )
    pool = list(range(len(orders)))

    # Scénario principal : commandes de clients créés après l'extraction CRM.
    idx = _pick(rng, pool, 60)
    for i in idx:
        orders[i]["customer_id"] = rng.choice(late_ids)
        orders[i]["order_date"] = (ref - timedelta(days=rng.randint(0, 2))).strftime("%Y-%m-%d")
    manifest.add(
        "ORPHAN_REFERENCE", "erp_orders", "customer_id", "order_id", [orders[i]["order_id"] for i in idx],
        "client créé après l'extraction CRM (désynchronisation ERP/CRM)",
    )

    idx = _pick(rng, pool, 5)
    for i in idx:
        orders[i]["product_id"] = f"P9{rng.randint(100, 999)}"
    manifest.add("ORPHAN_REFERENCE", "erp_orders", "product_id", "order_id", [orders[i]["order_id"] for i in idx], "produit inconnu")

    idx = _pick(rng, pool, 10)
    for i in idx:
        orders[i]["order_date"] = ""
    manifest.add("MISSING_VALUE", "erp_orders", "order_date", "order_id", [orders[i]["order_id"] for i in idx])

    idx = _pick(rng, pool, 8)
    for i in idx:
        orders[i]["quantity"] = str(-rng.randint(1, 10))
    manifest.add("INVALID_VALUE", "erp_orders", "quantity", "order_id", [orders[i]["order_id"] for i in idx], "quantité négative")

    idx = _pick(rng, pool, 6)
    for i in idx:
        orders[i]["unit_price"] = rng.choice(["0.00", f"{-rng.uniform(1, 100):.2f}"])
    manifest.add("INVALID_VALUE", "erp_orders", "unit_price", "order_id", [orders[i]["order_id"] for i in idx], "prix <= 0")

    idx = _pick(rng, pool, 7)
    for i in idx:
        orders[i]["order_date"] = (ref + timedelta(days=rng.randint(10, 200))).strftime("%Y-%m-%d")
    manifest.add("TEMPORAL_INCONSISTENCY", "erp_orders", "order_date", "order_id", [orders[i]["order_id"] for i in idx], "date dans le futur")

    # ---------------- CRM : leads ----------------
    leads = []
    for i in range(1, cfg.n_leads + 1):
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        leads.append(
            {
                "lead_id": f"L{i:05d}",
                "email": _email(first, last, 10000 + i),
                "lead_status": rng.choice(LEAD_STATUSES),
                "source": rng.choice(LEAD_SOURCES),
                "created_at": _iso(_random_dt(rng, history_start, crm_extracted_at)),
            }
        )
    pool = list(range(len(leads)))
    idx = _pick(rng, pool, 5)
    for i, bad in zip(idx, ["contact@", "lead.example.com", "a@b", "@example.com", "x@@example.com"]):
        leads[i]["email"] = bad
    manifest.add("INVALID_FORMAT", "crm_leads", "email", "lead_id", [leads[i]["lead_id"] for i in idx])

    idx = _pick(rng, pool, 4)
    for i in idx:
        leads[i]["created_at"] = _iso(ref + timedelta(days=rng.randint(5, 90)))
    manifest.add("TEMPORAL_INCONSISTENCY", "crm_leads", "created_at", "lead_id", [leads[i]["lead_id"] for i in idx], "date dans le futur")

    # ---------------- Fraîcheur ----------------
    manifest.add(
        "FRESHNESS", "crm_customers", "updated_at", "customer_id", [],
        f"extraction CRM à {_iso(crm_extracted_at)}, soit {CRM_EXTRACT_DELAY_HOURS} h avant la référence "
        f"(SLA {CRM_FRESHNESS_SLA_HOURS} h)",
    )

    extract_meta = {
        "reference_datetime": _iso(ref),
        "seed": cfg.seed,
        "sources": {
            "erp": {"extracted_at": _iso(ref)},
            "crm": {"extracted_at": _iso(crm_extracted_at), "freshness_sla_hours": CRM_FRESHNESS_SLA_HOURS},
        },
    }
    datasets = {"erp/orders": orders, "erp/products": products, "crm/customers": customers, "crm/leads": leads}
    return datasets, manifest, extract_meta


def write(out_dir: Path, datasets: dict[str, list[dict]], manifest: Manifest, extract_meta: dict) -> list[Path]:
    written = []
    for name, rows in datasets.items():
        path = out_dir / f"{name}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        written.append(path)
    for fname, payload in (
        ("anomalies_manifest.json", {"generated_with": extract_meta, "anomalies": manifest.entries}),
        ("extract_metadata.json", extract_meta),
    ):
        path = out_dir / fname
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        written.append(path)
    return written


def main() -> None:
    parser = argparse.ArgumentParser(description="Génère les CSV ERP/CRM fictifs avec anomalies.")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--reference-date", type=date.fromisoformat, default=date(2026, 11, 27))
    parser.add_argument("--out", type=Path, default=Path("data/raw"))
    args = parser.parse_args()

    cfg = Config(seed=args.seed, reference_date=args.reference_date)
    datasets, manifest, meta = generate(cfg)
    for path in write(args.out, datasets, manifest, meta):
        print(f"écrit : {path}")
    total = sum(e["count"] for e in manifest.entries)
    print(f"{len(manifest.entries)} types d'anomalies injectés, {total} clés concernées.")


if __name__ == "__main__":
    main()
