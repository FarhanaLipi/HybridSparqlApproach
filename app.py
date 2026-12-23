"""Dashboard for the RDF dataset profiler.

Run with:   python -m streamlit run app.py
"""
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

import graph_inspector as gi

HERE = Path(__file__).resolve().parent
RUNS_DIR = HERE / "runs"
ANALYSIS_SCRIPT = HERE / "trialrdfdatacube.py"
DEFAULT_ENDPOINT = ""   

SERIES = "#257de0"      
REFERENCE = "#666666"  
MEMORY_OPTIONS = [500, 800, 1024, 2048]
DOWNLOADS = [("void.ttl", "VoID", "text/turtle"), ("cube.ttl", "Data Cube", "text/turtle"),
             ("batch_report.json", "Batch report", "application/json")]

st.set_page_config(page_title="RDF Dataset Profiler", layout="wide")




def short(iri: str) -> str:
    for sep in ("#", "/"):
        tail = iri.rstrip("/").rsplit(sep, 1)[-1]
        if tail and tail != iri:
            return tail
    return iri


# Usual prefixes, so network labels read "foaf" rather than "0.1".
PREFIXES = {
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#": "rdf",
    "http://www.w3.org/2000/01/rdf-schema#": "rdfs",
    "http://www.w3.org/2002/07/owl#": "owl",
    "http://www.w3.org/2001/XMLSchema#": "xsd",
    "http://www.w3.org/2004/02/skos/core#": "skos",
    "http://xmlns.com/foaf/0.1/": "foaf",
    "http://purl.org/dc/terms/": "dcterms",
    "http://purl.org/dc/elements/1.1/": "dc",
    "http://schema.org/": "schema",
    "https://schema.org/": "schema",
    "http://dbpedia.org/ontology/": "dbo",
    "http://dbpedia.org/property/": "dbp",
    "http://www.w3.org/ns/dcat#": "dcat",
    "http://www.w3.org/ns/adms#": "adms",
    "http://www.w3.org/2006/vcard/ns#": "vcard",
    "http://www.w3.org/ns/prov#": "prov",
    "http://rdfs.org/ns/void#": "void",
    "http://purl.org/linked-data/cube#": "qb",
    "http://www.w3.org/2003/01/geo/wgs84_pos#": "geo",
    "http://www.w3.org/ns/org#": "org",
}


def vocab_label(ns: str) -> str:
    if ns in PREFIXES:
        return PREFIXES[ns]
    parts = [p for p in ns.replace("#", "/").split("/")
             if p and not p.replace(".", "").isdigit() and p not in ("http:", "https:")]
    if len(parts) >= 2 and parts[-1] in ("ns", "ontology", "terms", "vocab", "schema", "core"):
        host = parts[0].split(".")
        site = host[-2] if len(host) >= 2 else host[0]       # data.nobelprize.org -> nobelprize
        return f"{site}:{parts[-1]}"
    return parts[-1] if parts else ns


def vocabulary_network_chart(network: dict):
    """Draw the co-usage network: node size = subjects, colour = betweenness."""
    import networkx as nx
    edges = network.get("edges") or []
    sizes = network.get("subjects_per_vocabulary") or {}
    if not edges:
        return None
    keep = set(sorted(sizes, key=lambda v: -sizes[v])[:40])   # stay readable on big datasets
    G = nx.Graph()
    G.add_nodes_from(keep)
    G.add_edges_from((e["source"], e["target"], {"subjects": e["subjects"]}) for e in edges
                     if e["source"] in keep and e["target"] in keep)
    pos = nx.spring_layout(G, seed=7)
    cent = network.get("centralities") or {}
    nodes = pd.DataFrame([{"vocabulary": v, "label": vocab_label(v), "x": x, "y": y,
                           "subjects": sizes.get(v, 0),
                           "closeness": round(cent.get("closeness", {}).get(v, 0.0), 3),
                           "betweenness": round(cent.get("betweenness", {}).get(v, 0.0), 3)}
                          for v, (x, y) in pos.items()])
    links = pd.DataFrame([{"x": pos[a][0], "y": pos[a][1], "x2": pos[b][0], "y2": pos[b][1],
                           "pair": f"{vocab_label(a)} – {vocab_label(b)}", "subjects": d["subjects"]}
                          for a, b, d in G.edges(data=True)])
    axis = alt.Axis(title=None, labels=False, ticks=False, domain=False, grid=False)
    x = alt.X("x:Q", axis=axis)
    y = alt.Y("y:Q", axis=axis)
    edge_layer = alt.Chart(links).mark_rule(color=REFERENCE, opacity=0.35).encode(
        x=x, y=y, x2="x2:Q", y2="y2:Q",
        strokeWidth=alt.StrokeWidth("subjects:Q", scale=alt.Scale(type="log", range=[0.5, 4]),
                                    legend=None),
        tooltip=[alt.Tooltip("pair:N", title="link"),
                 alt.Tooltip("subjects:Q", title="shared subjects", format=",")])
    node_layer = alt.Chart(nodes).mark_circle(stroke="white", strokeWidth=1, opacity=1).encode(
        x=x, y=y,
        size=alt.Size("subjects:Q", scale=alt.Scale(type="sqrt", range=[60, 1200]), legend=None),
        color=alt.Color("betweenness:Q", scale=alt.Scale(scheme="blues", domainMin=0),
                        legend=alt.Legend(title="betweenness")),
        tooltip=["vocabulary:N", alt.Tooltip("subjects:Q", format=","), "closeness:Q",
                 "betweenness:Q"])
    text_layer = alt.Chart(nodes).mark_text(dy=-24, fontSize=12).encode(x=x, y=y, text="label:N")
    return (edge_layer + node_layer + text_layer).properties(height=460).configure_view(strokeWidth=0)


def fmt(value) -> str:
    if value is None:
        return "–"
    return f"{value:,}" if isinstance(value, (int, float)) else str(value)


def read_events(run_dir: Path):
    path = run_dir / "progress.jsonl"
    events = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                events.append(json.loads(line))
            except ValueError:
                pass
    return events


def tail_log(run_dir: Path, n: int = 20) -> str:
    path = run_dir / "run.log"
    if not path.exists():
        return ""
    lines = [l for l in path.read_text(encoding="utf-8", errors="replace").splitlines()
             if l.strip() and "warn" not in l.lower()]
    return "\n".join(lines[-n:])


def explain_error(message: str) -> str:
    m = message.lower()
    if "connection" in m or "max retries" in m or "refused" in m:
        return "Connection to the endpoint was lost."
    if "redirect" in m:
        return "The endpoint redirected a query instead of answering it."
    if "http 503" in m:
        return "The endpoint became unavailable (HTTP 503)."
    if "http 206" in m:
        return "The endpoint returned a partial result (time limit)."
    if "batch query failed at offset" in m:
        return "A batch query failed; the run was stopped to avoid incomplete results."
    return message


def memory_chart(df: pd.DataFrame, limit_mb: int):
    top = max(limit_mb * 1.15, df["memory_mb"].max() * 1.05)
    line = alt.Chart(df).mark_line(color=SERIES, strokeWidth=2).encode(
        x=alt.X("batch:Q", title="Batch"),
        y=alt.Y("memory_mb:Q", title="Client memory (MB)", scale=alt.Scale(domain=[0, top])),
        tooltip=[alt.Tooltip("batch:Q", title="Batch"),
                 alt.Tooltip("memory_mb:Q", title="Memory (MB)", format=",.0f")])
    rule = alt.Chart(pd.DataFrame({"y": [limit_mb]})).mark_rule(
        color=REFERENCE, strokeDash=[6, 4]).encode(y="y:Q")
    label = alt.Chart(pd.DataFrame({"y": [limit_mb], "t": [f"limit {limit_mb} MB"]})).mark_text(
        align="left", dx=4, dy=-6, color=REFERENCE).encode(y="y:Q", text="t:N", x=alt.value(0))
    return (line + rule + label).properties(height=220, title="Client memory")


def batch_size_chart(df: pd.DataFrame):
    return alt.Chart(df).mark_line(color=SERIES, strokeWidth=2, interpolate="step-after").encode(
        x=alt.X("batch:Q", title="Batch"),
        y=alt.Y("next_batch_size:Q", title="Triples per batch"),
        tooltip=[alt.Tooltip("batch:Q", title="Batch"),
                 alt.Tooltip("next_batch_size:Q", title="Batch size", format=",")]
    ).properties(height=220, title="Batch size")


def usage_bar_chart(rows, key: str, title: str, top: int = 15):
    if not rows:
        return None
    df = pd.DataFrame(rows[:top])
    df["name"] = df[key].map(short)
    return alt.Chart(df).mark_bar(color=SERIES, cornerRadiusEnd=4, size=14).encode(
        x=alt.X("usageCount:Q", title="Usage"),
        y=alt.Y("name:N", sort="-x", title=None),
        tooltip=[alt.Tooltip(f"{key}:N", title="IRI"),
                 alt.Tooltip("usageCount:Q", title="Usage", format=",")]
    ).properties(height=max(160, 22 * len(df)), title=title)




def show_live(run_dir: Path, limit_mb: int):
    events = read_events(run_dir)
    batches = [e for e in events if e.get("type") == "batch"]
    stage = next((e for e in reversed(events) if e.get("type") == "stage"), None)
    total = next((e.get("total_triples") for e in events
                  if e.get("type") == "stage" and e.get("total_triples")), None)

    steps = {"counts": "Counting", "hierarchy": "Analysing hierarchies", "batches": "Processing triples"}
    st.caption(steps.get(stage["stage"], stage["message"]) if stage else "Starting")
    done = batches[-1]["processed_total"] if batches else 0
    if total:
        st.progress(min(done / total, 1.0), text=f"{done:,} / {total:,} triples")
    else:
        st.progress(0.0)

    row_limit = next((e["server_row_limit"] for e in reversed(events)
                      if e.get("server_row_limit")), None)
    if row_limit:
        st.caption(f"The endpoint returns at most {row_limit:,} rows per request, "
                   "so batches are no larger than that.")

    if batches:
        with st.expander("Memory"):
            df = pd.DataFrame(batches)
            c1, c2 = st.columns(2)
            c1.altair_chart(memory_chart(df, limit_mb), use_container_width=True)
            c2.altair_chart(batch_size_chart(df), use_container_width=True)


def show_results(run_dir: Path):
    events = read_events(run_dir)
    error = next((e for e in events if e.get("type") == "error"), None)
    if error:
        st.error(explain_error(error["message"]))
        with st.expander("Details"):
            st.code(error["message"] + "\n\n" + tail_log(run_dir))

    metrics_path = run_dir / "metrics.json"
    if not metrics_path.exists():
        if not error:
            st.warning("No results for this run.")
        return
    data = json.loads(metrics_path.read_text(encoding="utf-8"))
    m = data["metrics"]

    cols = st.columns(len(DOWNLOADS))
    for col, (name, label, mime) in zip(cols, DOWNLOADS):
        path = run_dir / name
        if path.exists():
            col.download_button(label, path.read_bytes(), file_name=name, mime=mime,
                                use_container_width=True)

    if m.get("complete") is False:
        st.warning(f"Incomplete run: {m.get('processed_triples', 0):,} of "
                   f"{m.get('total_triples', 0):,} triples were processed in batches. "
                   "Class, property, link and vocabulary results may be too low.")

    tiles = [("Triples", m.get("total_triples")), ("Subjects", m.get("unique_subjects")),
             ("Objects", m.get("unique_objects")), ("Properties", m.get("unique_predicates")),
             ("Classes", m.get("distinct_classes")), ("Literals", m.get("total_literals")),
             ("Blank nodes", (m.get("blank_nodes") or {}).get("blankNodeCount")),
             ("Vocabularies", m.get("distinct_vocabularies")),
             ("Class depth", m.get("class_hierarchy_depth")),
             ("Property depth", m.get("property_hierarchy_depth")),
             ("Concept depth", m.get("concept_hierarchy_depth")),
             ("Internal links", m.get("internal_links")),
             ("External links", m.get("external_links"))]
    st.dataframe(pd.DataFrame([{"Metric": label, "Value": fmt(value)} for label, value in tiles]),
                 hide_index=True, use_container_width=False, width=360, height=36 * len(tiles) + 40,
                 column_config={"Value": st.column_config.TextColumn(width="small")})
    if m.get("server_row_limit"):
        st.caption(f"The endpoint returned at most {m['server_row_limit']:,} rows per request; "
                   "batch sizes were limited to that.")
    missing = [label for label, value in tiles if value is None]
    if missing:
        st.caption("– not available: the endpoint did not return a complete answer for "
                   + ", ".join(missing))

    tabs = st.tabs(["Classes & properties", "Graphs", "Vocabularies"])

    with tabs[0]:
        c1, c2 = st.columns(2)
        chart = usage_bar_chart(m.get("vcs", []), "class", "Classes")
        if chart:
            c1.altair_chart(chart, use_container_width=True)
        chart = usage_bar_chart(m.get("vps", []), "property", "Properties")
        if chart:
            c2.altair_chart(chart, use_container_width=True)

    with tabs[1]:
        per_graph = m.get("per_graph_metrics", {})
        if per_graph.get("triples"):
            table = pd.DataFrame(per_graph).fillna(0).astype(int)
            table.index.name = "graph"
            st.dataframe(table.sort_values("triples", ascending=False), use_container_width=True)

    with tabs[2]:
        network = m.get("vocabulary_network") or {}
        cent = network.get("centralities") or {}
        table = pd.DataFrame({"closeness": pd.Series(cent.get("closeness", {})),
                              "betweenness": pd.Series(cent.get("betweenness", {}))}).fillna(0)
        if not table.empty:
            if network.get("edges"):
                st.caption("Two vocabularies are linked when they describe the same subject. "
                           "Circle size: subjects described with the vocabulary; "
                           "darker: higher betweenness; thicker line: more shared subjects.")
                chart = vocabulary_network_chart(network)
                if chart is not None:
                    st.altair_chart(chart, use_container_width=True)
            st.dataframe(table.sort_values("betweenness", ascending=False).round(4),
                         use_container_width=True)
        if m.get("vocabularies"):
            st.dataframe(pd.DataFrame({"vocabulary": m["vocabularies"]}), hide_index=True,
                         use_container_width=True)





state = st.session_state
state.setdefault("inspection", None)
state.setdefault("proc", None)
state.setdefault("run_dir", None)
state.setdefault("memory", 1024)

st.title("RDF Dataset Analyzer")

with st.sidebar:
    st.subheader("Previous runs")
    previous = sorted((p for p in RUNS_DIR.glob("*") if (p / "progress.jsonl").exists()),
                      reverse=True) if RUNS_DIR.exists() else []
    choice = st.selectbox("Run", ["—"] + [p.name for p in previous], label_visibility="collapsed")
    if choice != "—" and st.button("Open", use_container_width=True):
        state.proc = None
        state.run_dir = str(RUNS_DIR / choice)

with st.form("endpoint_form", border=False):
    c1, c2, c3 = st.columns([6, 1.5, 1.2], vertical_alignment="bottom")
    endpoint = c1.text_input("SPARQL endpoint", value=state.get("endpoint_url", DEFAULT_ENDPOINT),
                             placeholder="http://localhost:3030/<dataset>/query")
    memory = c2.selectbox("Memory limit (MB)", MEMORY_OPTIONS, index=MEMORY_OPTIONS.index(state.memory))
    inspect = c3.form_submit_button("Connect", use_container_width=True)

if inspect and not endpoint.strip():
    state.inspection, state.inspection_error = None, "Please enter a SPARQL endpoint."
elif inspect:
    state.endpoint_url, state.memory = endpoint.strip(), memory
    with st.spinner("Connecting…"):
        try:
            state.inspection = gi.inspect_endpoint(state.endpoint_url)
            state.inspection_error = None
        except gi.EndpointError as e:
            state.inspection, state.inspection_error = None, str(e)

if state.get("inspection_error"):
    st.error(state.inspection_error)

running = state.proc is not None and state.proc.poll() is None
if state.inspection:
    st.subheader("Named graphs")
    # Schema graphs are ticked too: they hold rdfs:subClassOf / subPropertyOf, so
    # leaving them out would make the hierarchy depths 0.
    table = pd.DataFrame([{"analyse": r["suggestion"] in ("data", "schema"), "graph": r["graph"],
                           "type": r["suggestion"]} for r in state.inspection["graphs"]])
    edited = st.data_editor(
        table, hide_index=True, use_container_width=True, disabled=["graph", "type"],
        column_config={"analyse": st.column_config.CheckboxColumn("", width="small"),
                       "graph": st.column_config.TextColumn("Graph", width="large"),
                       "type": st.column_config.TextColumn("Type", width="small")})
    selected = edited.loc[edited["analyse"], "graph"].tolist()

    c1, c2 = st.columns([1.2, 6], vertical_alignment="center")
    start = c1.button("Run analysis", type="primary", disabled=running or not selected,
                      use_container_width=True)
    c2.caption(f"{len(selected)} of {len(table)} graphs selected")

    if start:
        run_dir = RUNS_DIR / datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        run_dir.mkdir(parents=True)
        cmd = [sys.executable, "-u", str(ANALYSIS_SCRIPT), "--endpoint", state.endpoint_url,
               "--memory", str(state.memory), "--progress-file", str(run_dir / "progress.jsonl")]
        for g in selected:
            cmd += ["--graph", g]
        (run_dir / "settings.json").write_text(json.dumps(
            {"endpoint": state.endpoint_url, "memory_mb": state.memory, "graphs": selected}, indent=2))
        log = open(run_dir / "run.log", "w", encoding="utf-8")
        state.proc = subprocess.Popen(cmd, cwd=run_dir, stdout=log, stderr=subprocess.STDOUT,
                                      env={**os.environ, "PYTHONIOENCODING": "utf-8"})
        state.run_dir = str(run_dir)
        st.rerun()

if state.run_dir:
    run_dir = Path(state.run_dir)
    settings_path = run_dir / "settings.json"
    limit = json.loads(settings_path.read_text())["memory_mb"] if settings_path.exists() else state.memory
    running = state.proc is not None and state.proc.poll() is None

    st.divider()
    if running:
        c1, c2 = st.columns([6, 1], vertical_alignment="center")
        c1.subheader("Analysis running")
        if c2.button("Stop", use_container_width=True):
            state.proc.terminate()
            st.rerun()

        @st.fragment(run_every=2)
        def live():
            if state.proc is not None and state.proc.poll() is not None:
                st.rerun()
            show_live(run_dir, limit)

        live()
    else:
        st.subheader("Results")
        show_results(run_dir)
