from __future__ import annotations

import json
import os
import sqlite3
import threading
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.express as px
import streamlit as st

from collector import CONFIG_PATH, DB_PATH, collect, get_db, load_config

st.set_page_config(page_title="Codex Token Usage", page_icon="📊", layout="wide")


def fmt_tokens(n: float | int) -> str:
    n = float(n or 0)
    for unit, div in [("B", 1e9), ("M", 1e6), ("K", 1e3)]:
        if abs(n) >= div:
            return f"{n/div:.2f}{unit}"
    return f"{int(n):,}"


def db_exists_with_data() -> bool:
    if not DB_PATH.exists():
        return False
    try:
        con = sqlite3.connect(DB_PATH)
        n = con.execute("SELECT COUNT(*) FROM usage_events").fetchone()[0]
        con.close()
        return n > 0
    except sqlite3.Error:
        return False


def load_frames() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    con = get_db()
    usage = pd.read_sql_query(
        """
        SELECT u.*, s.title, s.started_at, s.ended_at, s.originator
        FROM accounted_usage u
        LEFT JOIN sessions s
          ON s.source_name=u.source_name AND s.session_id=u.session_id
        """,
        con,
    )
    sessions = pd.read_sql_query("SELECT * FROM sessions", con)
    flags = pd.read_sql_query("SELECT * FROM project_flags", con)
    con.close()
    if not usage.empty:
        local_tz = ZoneInfo(load_config().get("timezone", "America/New_York"))
        usage["ts"] = pd.to_datetime(usage["ts"], format="mixed", errors="coerce", utc=True).dt.tz_convert(local_tz).dt.tz_localize(None)
        usage["date"] = usage["ts"].dt.date
    return usage, sessions, flags


def set_watchlist(projects: list[str], selected: list[str]) -> None:
    con = get_db()
    for project in projects:
        con.execute(
            "INSERT OR REPLACE INTO project_flags(project_key,watchlist) VALUES (?,?)",
            (project, 1 if project in selected else 0),
        )
    con.commit()
    con.close()


def shutdown_server() -> None:
    # Give Streamlit a moment to render the confirmation before terminating.
    threading.Timer(0.8, lambda: os._exit(0)).start()


st.title("Codex Token Usage")
demo_mode = not CONFIG_PATH.is_file()
if demo_mode:
    st.caption("Demo mode · fabricated session records")
    if not db_exists_with_data():
        st.session_state["last_collector_result"] = collect()

with st.sidebar:
    st.subheader("Data")
    if st.button("Get latest token data", type="primary", width="stretch"):
        try:
            with st.spinner("Scanning changed Codex session files..."):
                st.session_state["last_collector_result"] = collect()
        except RuntimeError as exc:
            st.error(str(exc))
            st.stop()
        st.rerun()
    result = st.session_state.pop("last_collector_result", None)
    if result:
        if result["errors"]:
            st.warning(
                f"Imported {result['events_imported']:,} events from {result['files_changed']:,} changed files; "
                f"{result['errors']} errors."
            )
            with st.expander("Collector errors"):
                st.code("\n".join(result["error_messages"][:30]) or "No details")
        else:
            st.success(
                f"Updated: {result['files_changed']:,} changed files, {result['events_imported']:,} usage events."
            )
        for warning in result.get("warnings", []):
            st.warning(warning)

    if st.button("Stop dashboard", width="stretch"):
        st.success("Dashboard is stopping. You can close this browser tab.")
        shutdown_server()
        st.stop()

    st.caption("Use the local launch command in the README to keep this dashboard on your computer.")

if not db_exists_with_data():
    st.info("No token data has been imported yet. Click **Get latest token data** in the sidebar.")
    st.stop()

usage, sessions, flags = load_frames()
usage = usage.dropna(subset=["ts"]).copy()

legacy_count = int((usage["accounting_status"] == "legacy_unverified").sum())
if legacy_count:
    st.warning(
        f"{legacy_count:,} historical usage events have not been reconciled with their source files. "
        "They remain included to preserve history. Totals use input + output; original reported values "
        "and the complete pre-upgrade records are retained in the database."
    )
    identities_verified = int(((usage["accounting_status"] == "legacy_unverified") &
                               (usage["identity_status"] == "state_path_verified")).sum())
    if identities_verified:
        st.caption(f"Thread identities were recovered for {identities_verified:,} legacy events. Their token counts remain unverified.")
    with st.sidebar:
        include_legacy = st.checkbox("Include unreconciled history", value=True)
    if not include_legacy:
        usage = usage[usage["accounting_status"] == "active"].copy()

if usage.empty:
    st.warning("The collector found sessions but no token_count events. Check Collector diagnostics below.")
    st.stop()

# Project watchlist management.
projects = sorted(p for p in usage["project_label"].dropna().unique().tolist() if p)
watchlist_set = set(flags.loc[flags["watchlist"] == 1, "project_key"].tolist()) if not flags.empty else set()

with st.sidebar:
    st.subheader("Scope")
    today = date.today()
    preset = st.selectbox("Time range", ["Last 7 days", "Last 30 days", "Last 90 days", "All time", "Custom"], index=3 if demo_mode else 1)
    if preset == "Last 7 days":
        start_date, end_date = today - timedelta(days=6), today
    elif preset == "Last 30 days":
        start_date, end_date = today - timedelta(days=29), today
    elif preset == "Last 90 days":
        start_date, end_date = today - timedelta(days=89), today
    elif preset == "All time":
        start_date, end_date = usage["date"].min(), usage["date"].max()
    else:
        picked = st.date_input("Dates", value=(today - timedelta(days=29), today))
        if isinstance(picked, tuple) and len(picked) == 2:
            start_date, end_date = picked
        else:
            start_date, end_date = today - timedelta(days=29), today

    watchlist_only = st.checkbox("Watchlist projects only", value=False, disabled=not bool(watchlist_set))
    selected_projects = st.multiselect("Projects", projects, default=[])
    models = sorted(m for m in usage["model"].dropna().unique().tolist() if m)
    selected_models = st.multiselect("Models", models, default=[])
    efforts = sorted(e for e in usage["reasoning_effort"].dropna().unique().tolist() if e)
    selected_efforts = st.multiselect("Reasoning effort", efforts, default=[])

filtered = usage[(usage["date"] >= start_date) & (usage["date"] <= end_date)].copy()
if watchlist_only:
    filtered = filtered[filtered["project_label"].isin(watchlist_set)]
if selected_projects:
    filtered = filtered[filtered["project_label"].isin(selected_projects)]
if selected_models:
    filtered = filtered[filtered["model"].isin(selected_models)]
if selected_efforts:
    filtered = filtered[filtered["reasoning_effort"].isin(selected_efforts)]

with st.expander("Manage Watchlist projects", expanded=False):
    chosen = st.multiselect(
        "Projects to include in Watchlist",
        projects,
        default=[p for p in projects if p in watchlist_set],
        key="watchlist_editor",
    )
    if st.button("Save Watchlist"):
        set_watchlist(projects, chosen)
        st.success("Watchlist saved.")
        st.rerun()

if filtered.empty:
    st.warning("No usage matches the current filters.")
    st.stop()

# Metrics.
total = int(filtered["total_tokens"].sum())
cache = int(filtered["cache_read_tokens"].sum())
fresh = int(filtered["fresh_input_tokens"].sum())
out = int(filtered["output_tokens"].sum())
reasoning = int(filtered["reasoning_tokens"].sum())
cache_share = (cache / total * 100) if total else 0
session_count = int(filtered["session_id"].nunique())

m1, m2, m3, m4, m5, m6 = st.columns(6)
m1.metric("Total tokens", fmt_tokens(total))
m2.metric("Cache read", fmt_tokens(cache), f"{cache_share:.1f}% of total")
m3.metric("Fresh input", fmt_tokens(fresh))
m4.metric("Output", fmt_tokens(out))
m5.metric("Reasoning*", fmt_tokens(reasoning))
m6.metric("Sessions", f"{session_count:,}")
st.caption("* Codex reasoning tokens are a subset of output tokens; they are shown separately but are not added again to Total tokens.")

# Usage over time.
daily = (
    filtered.groupby("date", as_index=False)[["cache_read_tokens", "fresh_input_tokens", "output_tokens"]]
    .sum()
    .sort_values("date")
)
daily_long = daily.melt("date", var_name="type", value_name="tokens")
label_map = {
    "cache_read_tokens": "Cache read",
    "fresh_input_tokens": "Fresh input",
    "output_tokens": "Output",
}
daily_long["type"] = daily_long["type"].map(label_map)
fig = px.bar(daily_long, x="date", y="tokens", color="type", title="Token usage over time", barmode="stack")
fig.update_layout(legend_title_text="", yaxis_title="Tokens", xaxis_title="")
st.plotly_chart(fig, width="stretch")

left, right = st.columns(2)

with left:
    by_project = (
        filtered.groupby("project_label", as_index=False)
        .agg(
            total_tokens=("total_tokens", "sum"),
            cache_read=("cache_read_tokens", "sum"),
            sessions=("session_id", "nunique"),
        )
        .sort_values("total_tokens", ascending=False)
        .head(20)
    )
    fig2 = px.bar(by_project.sort_values("total_tokens"), x="total_tokens", y="project_label", orientation="h", title="Usage by project")
    fig2.update_layout(xaxis_title="Tokens", yaxis_title="")
    st.plotly_chart(fig2, width="stretch")

with right:
    by_model = (
        filtered.groupby(["model", "reasoning_effort"], as_index=False)
        .agg(total_tokens=("total_tokens", "sum"), sessions=("session_id", "nunique"))
        .sort_values("total_tokens", ascending=False)
    )
    fig3 = px.bar(by_model, x="model", y="total_tokens", color="reasoning_effort", title="Usage by model and reasoning effort")
    fig3.update_layout(xaxis_title="", yaxis_title="Tokens", legend_title_text="Effort")
    st.plotly_chart(fig3, width="stretch")

st.subheader("Sessions / chat threads")
session_summary = (
    filtered.groupby(["session_id", "project_label"], as_index=False)
    .agg(
        first_seen=("ts", "min"),
        last_seen=("ts", "max"),
        total_tokens=("total_tokens", "sum"),
        cache_read=("cache_read_tokens", "sum"),
        fresh_input=("fresh_input_tokens", "sum"),
        output=("output_tokens", "sum"),
        usage_events=("id", "count"),
    )
)
# Attach title/model/effort summaries.
titles = (
    filtered[["session_id", "title"]].dropna().drop_duplicates("session_id").set_index("session_id")["title"].to_dict()
)
model_mix = filtered.groupby("session_id")["model"].agg(lambda s: ", ".join(sorted(set(map(str, s))))).to_dict()
effort_mix = filtered.groupby("session_id")["reasoning_effort"].agg(lambda s: ", ".join(sorted(set(map(str, s))))).to_dict()
session_summary["title"] = session_summary["session_id"].map(titles).fillna("")
session_summary["models"] = session_summary["session_id"].map(model_mix)
session_summary["effort"] = session_summary["session_id"].map(effort_mix)
session_summary["cache_%"] = (session_summary["cache_read"] / session_summary["total_tokens"] * 100).round(1)
lifetime = sessions.drop_duplicates("session_id").set_index("session_id")
lifetime_hours = (pd.to_datetime(lifetime["ended_at"], format="mixed", utc=True, errors="coerce") - pd.to_datetime(lifetime["started_at"], format="mixed", utc=True, errors="coerce")).dt.total_seconds() / 3600
session_summary["age_hours"] = session_summary["session_id"].map(lifetime_hours).round(1)
session_summary = session_summary.sort_values("total_tokens", ascending=False)

show_cols = [
    "title", "project_label", "models", "effort", "first_seen", "last_seen", "age_hours",
    "usage_events", "total_tokens", "cache_read", "cache_%", "fresh_input", "output", "session_id"
]
st.dataframe(session_summary[show_cols], width="stretch", hide_index=True, height=500)

st.subheader("Project details")
project_table = (
    filtered.groupby("project_label", as_index=False)
    .agg(
        total_tokens=("total_tokens", "sum"),
        cache_read=("cache_read_tokens", "sum"),
        fresh_input=("fresh_input_tokens", "sum"),
        output=("output_tokens", "sum"),
        sessions=("session_id", "nunique"),
        usage_events=("id", "count"),
    )
)
project_table["cache_%"] = (project_table["cache_read"] / project_table["total_tokens"] * 100).round(1)
project_table["tokens/session"] = (project_table["total_tokens"] / project_table["sessions"]).round(0).astype("int64")
project_table = project_table.sort_values("total_tokens", ascending=False)
st.dataframe(project_table, width="stretch", hide_index=True)

with st.expander("Collector diagnostics"):
    con = get_db()
    runs = pd.read_sql_query("SELECT * FROM collector_runs ORDER BY id DESC LIMIT 10", con)
    file_count = con.execute("SELECT COUNT(*) FROM file_state").fetchone()[0]
    event_count = con.execute("SELECT COUNT(*) FROM usage_events").fetchone()[0]
    con.close()
    st.write(f"Database: `{DB_PATH}`")
    st.write(f"Tracked files: {file_count:,} · Usage events: {event_count:,}")
    st.dataframe(runs, width="stretch", hide_index=True)
