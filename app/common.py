"""Briques partagées des pages Streamlit : accès aux données, filtres globaux, style.

Les pages lisent les résultats persistés (SQLite en lecture seule, Delta via deltalake),
jamais de chiffres codés en dur, et sans démarrer Spark.
"""

from __future__ import annotations

import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.common.config import Paths, default_paths, load_datasets

# ---------------- données ----------------


def paths() -> Paths:
    return default_paths()


def sql(query: str, params: tuple = ()) -> pd.DataFrame:
    """Requête en lecture seule ; DataFrame vide si la base ou la table n'existe pas encore."""
    return _sql(str(paths().tracking_db), query, params)


@st.cache_data(ttl=20, show_spinner=False)
def _sql(db_path: str, query: str, params: tuple) -> pd.DataFrame:
    db = Path(db_path)
    if not db.exists():
        return pd.DataFrame()
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        return pd.read_sql_query(query, conn, params=params)
    except (pd.errors.DatabaseError, sqlite3.OperationalError):
        return pd.DataFrame()
    finally:
        conn.close()


def delta(layer: str, table: str) -> pd.DataFrame | None:
    """Table Delta lue sans Spark ; None si elle n'existe pas."""
    return _delta(str(getattr(paths(), layer) / table))


@st.cache_data(ttl=20, show_spinner=False)
def _delta(path: str) -> pd.DataFrame | None:
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    try:
        return DeltaTable(path).to_pyarrow_table().to_pandas()
    except (TableNotFoundError, FileNotFoundError, OSError):
        return None


def refresh() -> None:
    st.cache_data.clear()


def has_data() -> bool:
    return not sql("SELECT run_id FROM pipeline_runs LIMIT 1").empty


def no_data_yet() -> None:
    st.info("Aucune exécution enregistrée. Générez les données puis lancez le pipeline : `make data && make run`.")
    st.stop()


def ts(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, format="ISO8601")


def last_update() -> str:
    df = sql("SELECT MAX(end_time) AS t FROM pipeline_runs")
    if df.empty or df["t"].iloc[0] is None:
        return "jamais"
    return ts(df["t"]).iloc[0].tz_convert("Europe/Paris").strftime("%d/%m/%Y à %H:%M")


def caption_update(scope: str) -> None:
    st.caption(f"Dernière exécution le {last_update()}. {scope}")


# ---------------- filtres globaux ----------------

SEVERITIES = ["CRITICAL", "HIGH", "MEDIUM", "LOW"]
PERIODS = {"7 derniers jours": 7, "30 derniers jours": 30, "90 derniers jours": 90, "12 derniers mois": 365, "Tout l'historique": None}


def sidebar_filters() -> None:
    """Filtres communs à toutes les pages, rangés dans st.session_state['filters']."""
    specs = load_datasets()
    envs = sql("SELECT DISTINCT environment FROM pipeline_runs ORDER BY 1")
    with st.sidebar:
        st.markdown("**Filtres**")
        period = st.selectbox("Période", list(PERIODS), index=2)
        sources = st.multiselect("Source", ["ERP", "CRM"], default=["ERP", "CRM"])
        datasets = [s.table for s in specs if s.source_system in sources]
        chosen = st.multiselect("Jeu de données", datasets, default=datasets)
        env_values = envs["environment"].tolist() if not envs.empty else ["DEV"]
        environments = st.multiselect("Environnement", env_values, default=env_values)
        severities = st.multiselect("Sévérité", SEVERITIES, default=SEVERITIES)
        if st.button("Actualiser les données", width="stretch"):
            refresh()
    days = PERIODS[period]
    st.session_state["filters"] = {
        "period_label": period,
        "since": (datetime.now(timezone.utc) - timedelta(days=days)) if days else None,
        "sources": sources,
        "datasets": chosen,
        "environments": environments,
        "severities": severities,
    }


def filters() -> dict:
    return st.session_state.get("filters", {"period_label": "Tout l'historique", "since": None, "sources": ["ERP", "CRM"],
                                            "datasets": [s.table for s in load_datasets()], "environments": ["DEV"],
                                            "severities": SEVERITIES})


def in_period(df: pd.DataFrame, column: str) -> pd.DataFrame:
    since = filters()["since"]
    if df.empty or since is None:
        return df
    return df[ts(df[column]) >= since]


def pipeline_source(name: str) -> str | None:
    for src in ("erp", "crm"):
        if name.endswith(f"_{src}"):
            return src.upper()
    return None


def keep_pipeline(name: str) -> bool:
    """Un pipeline lié à une source n'est gardé que si la source est sélectionnée."""
    src = pipeline_source(name)
    return src is None or src in filters()["sources"]


def since_date() -> date | None:
    since = filters()["since"]
    return since.date() if since else None


# ---------------- statuts : icône + libellé, jamais la couleur seule ----------------

STATUS = {
    "SUCCESS": "🟢 Réussi", "WARNING": "🟠 Avertissement", "FAILED": "🔴 Échec", "RUNNING": "⚪ En cours",
    "PASSED": "🟢 Conforme", "ERROR": "⚪ Non évaluée",
    "OPEN": "🔴 Ouvert", "ACKNOWLEDGED": "🟠 Pris en charge", "RESOLVED": "🟢 Résolu", "CLOSED": "⚫ Clôturé",
    "PENDING": "🟠 En attente", "APPROVED": "🟢 Validé", "REJECTED": "🔴 Rejeté", "NOT_REQUIRED": "⚪ Sans validation",
}
SEVERITY = {"CRITICAL": "🔴 Critique", "HIGH": "🟠 Haute", "MEDIUM": "🟡 Moyenne", "LOW": "⚪ Basse"}


def label_status(series: pd.Series) -> pd.Series:
    return series.map(lambda s: STATUS.get(s, s))


def label_severity(series: pd.Series) -> pd.Series:
    return series.map(lambda s: SEVERITY.get(s, s))


# ---------------- graphiques ----------------

# Palette de référence validée (skill dataviz) : ordre fixe, jamais cyclé.
# Palette « relevé de terrain » : anthracite, sauge, lichen, brume.
INK, SAGE, LICHEN, MIST, PAPER = "#424340", "#606C5A", "#B0B9A8", "#B8CBD0", "#F4F5F1"
# Séries de graphiques : teintes sauge et brume saturées jusqu'à passer le validateur
# (skill dataviz : luminosité, chroma, séparation daltonisme, contraste). Ordre fixe.
SERIES = {"light": ["#4A7629", "#2F95C0"], "dark": ["#4A7629", "#2F95C0"]}
STATUS_COLORS = {"good": "#0aac23", "warning": "#fbb315", "serious": "#f18a59", "critical": "#dc3c3d"}
TEXT = {"light": (INK, "#6B6E66", "#E1E5DD"), "dark": ("#EEF1EB", "#A9AFA3", "#3A3B38")}


def mode() -> str:
    try:
        return "dark" if st.context.theme.type == "dark" else "light"
    except AttributeError:
        return "light"


def series_color(slot: int) -> str:
    return SERIES[mode()][slot]


def style(fig: go.Figure, height: int = 320, y_title: str | None = None, x_title: str | None = None,
          left: int = 72) -> go.Figure:
    """Axes et grille discrets, une seule échelle, survol activé.

    Marges explicites : dans Streamlit, l'élargissement automatique de Plotly ne suffit pas
    et les libellés de l'axe vertical étaient coupés. `left` s'élargit pour les libellés longs.
    """
    primary, secondary, grid = TEXT[mode()]
    fig.update_layout(
        height=height, margin=dict(l=left, r=16, t=8, b=48 if x_title else 32), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=primary, size=13), hoverlabel=dict(font_size=13),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title=None, font=dict(color=secondary)),
        bargap=0.25,
    )
    # automargin : la marge s'élargit pour que les libellés d'axe ne soient jamais coupés.
    fig.update_xaxes(showgrid=False, linecolor=grid, tickfont=dict(color=secondary), automargin=True,
                     title=dict(text=x_title, standoff=8, font=dict(color=secondary, size=12)) if x_title else None)
    fig.update_yaxes(gridcolor=grid, zeroline=False, tickfont=dict(color=secondary), automargin=True,
                     title=dict(text=y_title, standoff=8, font=dict(color=secondary, size=12)) if y_title else None)
    return fig


def local_time(series: pd.Series, fmt: str = "%d/%m %H:%M:%S") -> pd.Series:
    """Horodatages ISO (UTC) affichés à l'heure de Paris, au format français."""
    return ts(series).dt.tz_convert("Europe/Paris").dt.strftime(fmt)


def time_axis(fig: go.Figure) -> go.Figure:
    """Axe temporel au format français (le format par défaut de Plotly est en anglais)."""
    fig.update_xaxes(tickformat="%d/%m\n%H:%M")
    return fig


def chart(fig: go.Figure) -> None:
    st.plotly_chart(fig, width="stretch", theme=None, config={"displayModeBar": False})


# ---------------- habillage global ----------------

# Grain papier (bruit fractal très léger) pour la zone principale.
_GRAIN = (
    "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='180' height='180'>"
    "<filter id='n'><feTurbulence type='fractalNoise' baseFrequency='0.9' numOctaves='2' stitchTiles='stitch'/>"
    "<feColorMatrix values='0 0 0 0 0.26 0 0 0 0 0.26 0 0 0 0 0.25 0 0 0 0.05 0'/></filter>"
    "<rect width='100%25' height='100%25' filter='url(%23n)'/></svg>\")"
)
# Courbes de niveau (relevé topographique) pour la barre latérale.
_CONTOURS = (
    "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='320' height='320' fill='none' "
    "stroke='%23B0B9A8' stroke-opacity='0.16' stroke-width='1'>"
    "<path d='M-20 60 C60 20 120 100 200 60 S330 40 340 90'/><path d='M-20 95 C70 55 125 135 205 95 S330 75 340 125'/>"
    "<path d='M-20 130 C80 90 130 170 210 130 S330 110 340 160'/><path d='M40 230 C90 190 170 200 190 240 S120 300 60 280 S10 260 40 230 Z'/>"
    "<path d='M70 236 C100 212 150 218 162 242 S118 278 82 266 S52 252 70 236 Z'/><path d='M98 242 C112 232 134 235 140 246 S116 262 100 256 Z'/>"
    "<path d='M-20 190 C40 160 30 320 -20 300'/><path d='M240 200 C290 180 340 230 340 280'/></svg>\")"
)


def inject_style() -> None:
    """Textures, chiffres tabulaires et finitions, en complément du thème (.streamlit/config.toml)."""
    st.markdown(f"""
<style>
[data-testid="stApp"] {{ background-image: {_GRAIN}; background-attachment: fixed; }}
[data-testid="stHeader"] {{ background: transparent; }}
[data-testid="stSidebar"] > div:first-child {{ background-image: {_CONTOURS}; background-size: 320px 320px; }}
[data-testid="stMetricValue"], [data-testid="stDataFrame"], .ds-num {{ font-variant-numeric: tabular-nums; }}
[data-testid="stMetric"] {{ border-top: 2px solid {LICHEN}; padding-top: .55rem; }}
h1 {{ letter-spacing: -0.01em; }}
</style>
""", unsafe_allow_html=True)


# ---------------- données personnelles ----------------


def personal_columns(asset_id: str) -> set[str]:
    df = sql("SELECT column_name FROM data_columns WHERE asset_id = ? AND classification = 'personnel'", (asset_id,))
    return set(df["column_name"]) if not df.empty else set()


def mask_personal(df: pd.DataFrame, asset_id: str, key: str) -> pd.DataFrame:
    """Masque les colonnes classées « personnel » dans le catalogue, sauf demande explicite."""
    cols = personal_columns(asset_id) & set(df.columns)
    if not cols:
        return df
    show = st.toggle(f"Afficher les données personnelles ({', '.join(sorted(cols))})", value=False, key=key,
                     help="Colonnes classées « personnel » dans le catalogue. Données fictives dans ce projet.")
    if show:
        return df
    return df.assign(**{c: df[c].map(lambda v: None if pd.isna(v) else "••••••") for c in cols})
