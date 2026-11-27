import streamlit as st

from common import caption_update, has_data, no_data_yet, sql

st.title("Lineage")
if not has_data():
    no_data_yet()
caption_update("Dépendances déclarées dans config/lineage.yaml.")

edges = sql("SELECT * FROM lineage_edges")
assets = sql("SELECT asset_id, layer, critical FROM data_assets")
if edges.empty:
    st.info("Lineage non synchronisé. Lancez `make run` (étape governance).")
    st.stop()

LAYERS = ["raw", "bronze", "silver", "quarantine", "gold", "consumption"]
LAYER_NAMES = {"raw": "Fichiers sources", "bronze": "Bronze", "silver": "Silver", "quarantine": "Quarantaine", "gold": "Gold", "consumption": "Consommation"}

c1, c2 = st.columns([2, 1])
ids = sorted(assets["asset_id"])
asset = c1.selectbox("Asset", ids, index=ids.index("gold.sales_daily") if "gold.sales_daily" in ids else 0)
direction = c2.radio("Sens", ["Amont", "Aval", "Les deux"], horizontal=True)


def walk(start: str, src: str, dst: str) -> tuple[set[str], set[tuple[str, str]]]:
    nodes, links, frontier = {start}, set(), [start]
    while frontier:
        node = frontier.pop()
        for _, e in edges[edges[src] == node].iterrows():
            links.add((e["from_asset"], e["to_asset"]))
            if e[dst] not in nodes:
                nodes.add(e[dst])
                frontier.append(e[dst])
    return nodes, links


nodes, links = {asset}, set()
if direction in ("Amont", "Les deux"):
    n, lk = walk(asset, "to_asset", "from_asset")
    nodes |= n
    links |= lk
if direction in ("Aval", "Les deux"):
    n, lk = walk(asset, "from_asset", "to_asset")
    nodes |= n
    links |= lk

layer_of = dict(zip(assets["asset_id"], assets["layer"]))
critical = set(assets.loc[assets["critical"] == 1, "asset_id"])
dot = ['digraph G { rankdir=LR; bgcolor="transparent"; nodesep=0.25; ranksep=0.6;',
       'node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=11, color="#B0B9A8", fillcolor="#FBFCFA", fontcolor="#424340"];',
       'edge [color="#8E978A", fontname="Helvetica", fontsize=9, fontcolor="#6B6E66", arrowsize=0.7];']
for layer in LAYERS:
    members = sorted(n for n in nodes if layer_of.get(n) == layer)
    if not members:
        continue
    dot.append(f'subgraph cluster_{layer} {{ label="{LAYER_NAMES[layer]}"; fontname="Helvetica"; fontsize=10; fontcolor="#6B6E66"; color="#CDD3C8"; style="rounded";')
    for m in members:
        if m == asset:
            attrs = 'fillcolor="#606C5A", fontcolor="white", color="#606C5A", penwidth=2'
        elif m in critical:
            attrs = 'penwidth=1.5, color="#424340"'
        else:
            attrs = ""
        dot.append(f'"{m}" [{attrs}];')
    dot.append("}")
for frm, to in sorted(links):
    t = edges[(edges["from_asset"] == frm) & (edges["to_asset"] == to)].iloc[0]["transformation_name"]
    dot.append(f'"{frm}" -> "{to}" [tooltip="{t}"];')
dot.append("}")

st.graphviz_chart("\n".join(dot), width="stretch")
st.caption("Asset sélectionné en sauge, assets critiques encadrés en anthracite. Survolez une flèche pour voir la transformation.")

detail = edges[edges.apply(lambda e: (e["from_asset"], e["to_asset"]) in links, axis=1)]
st.markdown(f"**{len(detail)} dépendance(s)**")
st.dataframe(detail.rename(columns={"from_asset": "Depuis", "to_asset": "Vers", "transformation_name": "Transformation", "pipeline_name": "Pipeline"}),
             hide_index=True, width="stretch")
