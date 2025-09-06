# streamlit_app.py
# -------------------------------------------------------------
# Bitcointalk MeritRadar — Streamlit edition (free + simple)
# Uses 4 sources:
#  1) LoyceV merit.all.txt (tab-separated, giant file) — streaming & windowed
#  2) Ninjastic (links out to topic/user/search pages)
#  3) SuperNotifier (optional Telegram alerts via Bot API)
#  4) Google Sheet (CSV export) for curated merited profiles
#
# Deploy: `pip install -r requirements.txt` then `streamlit run streamlit_app.py`
# Or on Streamlit Community Cloud: just upload these two files.
# -------------------------------------------------------------

import io
import os
import re
import sys
import time
import math
import json
import gzip
import html
import glob
import queue
import typing as t
from datetime import datetime, timedelta, timezone

import pandas as pd
import numpy as np
import requests
import streamlit as st

# -------------------------
# Config
# -------------------------
st.set_page_config(page_title="MeritRadar — Bitcointalk", layout="wide")
TZ = timezone.utc

DEFAULT_MERIT_URL = "https://loyce.club/Merit/merit.all.txt"  # very large
# Provided sheet (specific gid for the relevant tab)
GOOGLE_SHEET_ID = "1mD6cdsQNJ8dauTL-XLi8I0oDG5WBl0z0NeKzXTByNyw"
GOOGLE_SHEET_GID = "1547785466"
SHEET_CSV_URL = f"https://docs.google.com/spreadsheets/d/{GOOGLE_SHEET_ID}/export?format=csv&gid={GOOGLE_SHEET_GID}"

NINJASTIC_USER_URL = "https://beta.ninjastic.space/user/id/{user_id}"
NINJASTIC_TOPIC_URL = "https://beta.ninjastic.space/topic/{topic_id}"
NINJASTIC_SEARCH_URL = "https://ninjastic.space/search"
BITCOINTALK_TOPIC_URL = "https://bitcointalk.org/index.php?topic={topic_id}.0"

# -------------------------
# Helpers
# -------------------------

def _parse_iso_guess(s: str) -> datetime:
    """Try a few timestamp formats, return UTC-aware dt or raise."""
    s = s.strip()
    # Common formats seen in community dumps
    fmts = [
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%d %H:%M:%S%z",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%z",
    ]
    for f in fmts:
        try:
            dt = datetime.strptime(s, f)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(TZ)
        except Exception:
            pass
    # Fallback: try pandas
    try:
        dt = pd.to_datetime(s, utc=True).to_pydatetime()
        return dt
    except Exception as e:
        raise ValueError(f"Cannot parse datetime: {s}") from e


def _safe_int(x) -> t.Optional[int]:
    try:
        return int(x)
    except Exception:
        return None


@st.cache_data(show_spinner=False)
def load_sheet(csv_url: str = SHEET_CSV_URL) -> pd.DataFrame:
    r = requests.get(csv_url, timeout=30)
    r.raise_for_status()
    df = pd.read_csv(io.BytesIO(r.content))
    # Try to normalize some likely columns
    cols = {c.lower(): c for c in df.columns}
    # Try to keep user_id if present
    if "user_id" not in df.columns and "userid" in cols:
        df.rename(columns={cols["userid"]: "user_id"}, inplace=True)
    return df


def stream_loyce_merit(source: str, days: int = 14, max_rows: int = 1_000_000) -> pd.DataFrame:
    """
    Stream and keep only the last N days of data to reduce memory.
    Accepts: local path or http(s) URL. Assumes tab-separated columns.
    Tries to parse flexible column sets: at least ts, from, to, amount; optional post_id, topic_id, board.
    """
    cutoff = datetime.now(tz=TZ) - timedelta(days=days)

    def iter_lines() -> t.Iterable[str]:
        if source.startswith("http"):
            with requests.get(source, stream=True, timeout=60) as r:
                r.raise_for_status()
                for chunk in r.iter_lines(decode_unicode=True):
                    if chunk is not None:
                        yield chunk
        else:
            with open(source, "rt", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    yield line

    rows = []
    for i, line in enumerate(iter_lines()):
        if not line or line.startswith("#"):
            continue
        parts = line.rstrip("\n").split("\t")
        if len(parts) < 4:
            continue
        ts = _parse_iso_guess(parts[0])
        if ts < cutoff:
            continue
        from_id = _safe_int(parts[1])
        to_id = _safe_int(parts[2])
        amount = _safe_int(parts[3]) or 0
        post_id = _safe_int(parts[4]) if len(parts) > 4 else None
        topic_id = _safe_int(parts[5]) if len(parts) > 5 else None
        board = parts[6] if len(parts) > 6 else None
        rows.append((ts, from_id, to_id, amount, post_id, topic_id, board))
        if len(rows) >= max_rows:
            break
    df = pd.DataFrame(rows, columns=["ts","from_user","to_user","amount","post_id","topic_id","board"])
    if not df.empty:
        df.sort_values("ts", inplace=True)
    return df


@st.cache_data(show_spinner=False)
def load_merit(source: str, days: int) -> pd.DataFrame:
    return stream_loyce_merit(source, days=days)


def merit_discover(df: pd.DataFrame, window_days: int = 7) -> t.Tuple[pd.DataFrame, pd.DataFrame]:
    if df.empty:
        return pd.DataFrame(), pd.DataFrame()
    cutoff = datetime.now(tz=TZ) - timedelta(days=window_days)
    d = df[df["ts"] >= cutoff].copy()

    # Rising users by earned merit
    top_users = (d.groupby("to_user")["amount"].sum()
                   .reset_index(name="earned")
                   .sort_values("earned", ascending=False)
                   .head(50))

    # Hot topics by merit (if topic_id available)
    if d["topic_id"].notna().any():
        hot_topics = (d.dropna(subset=["topic_id"]) \
                        .groupby("topic_id")["amount"].sum() \
                        .reset_index(name="merit_in_window") \
                        .sort_values("merit_in_window", ascending=False) \
                        .head(50))
    else:
        hot_topics = pd.DataFrame(columns=["topic_id","merit_in_window"])  # empty

    return top_users, hot_topics


def reciprocity_signals(df: pd.DataFrame, days: int = 30, min_pair_total: int = 4) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    cutoff = datetime.now(tz=TZ) - timedelta(days=days)
    d = df[df["ts"] >= cutoff]
    if d.empty:
        return pd.DataFrame()
    # Pair both directions
    pair = d.groupby(["from_user","to_user"])['amount'].sum().reset_index()
    merged = pair.merge(pair, left_on=["from_user","to_user"], right_on=["to_user","from_user"], how="inner", suffixes=("_ab","_ba"))
    merged = merged[merged["from_user_x"] != merged["to_user_x"]]
    merged["pair_total"] = merged["amount_ab"] + merged["amount_ba"]
    out = merged[(merged["pair_total"] >= min_pair_total)].copy()
    out.rename(columns={"from_user_x":"user_a","to_user_x":"user_b"}, inplace=True)
    out = out[["user_a","user_b","amount_ab","amount_ba","pair_total"]]
    out.sort_values("pair_total", ascending=False, inplace=True)
    return out.head(50)


def tg_send(bot_token: str, chat_id: str, text: str) -> bool:
    try:
        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        r = requests.post(url, json={"chat_id": chat_id, "text": text, "disable_web_page_preview": True}, timeout=15)
        return r.ok
    except Exception:
        return False


# -------------------------
# UI
# -------------------------
st.title("MeritRadar — Bitcointalk (Streamlit)")
st.caption("Free, local tool. Data courtesy of LoyceV, Ninjastic, SuperNotifier community, and the public Google Sheet.")

with st.sidebar:
    st.header("Data Sources")

    src_mode = st.radio("Merit source", ["Remote URL", "Upload file"], horizontal=True)
    if src_mode == "Remote URL":
        merit_url = st.text_input("LoyceV merit file URL", value=DEFAULT_MERIT_URL)
        merit_path = merit_url
    else:
        up = st.file_uploader("Upload merit.all.txt", type=["txt","tsv","csv"]) 
        merit_path = None
        if up is not None:
            # Save to a temp buffer for streaming-like read
            merit_path = f"/tmp/_merit_{int(time.time())}.txt"
            with open(merit_path, "wb") as f:
                f.write(up.read())
    days_back = st.slider("Keep only last N days (memory saver)", 1, 120, 30)
    st.markdown("Small RAM? Use 7–30 days. The full file is huge.")

    st.divider()
    st.subheader("Optional: Telegram alert")
    st.text("Send yourself a one-click check (no background jobs).")
    tg_token = st.text_input("Bot token (from @BotFather)", type="password")
    tg_chat = st.text_input("Your chat id or @username")

# Load data lazily
merit_df: pd.DataFrame = pd.DataFrame()
if merit_path:
    with st.spinner("Loading merit data (windowed)…"):
        merit_df = load_merit(merit_path, days_back)

sheet_df = pd.DataFrame()
try:
    sheet_df = load_sheet(SHEET_CSV_URL)
except Exception as e:
    st.toast("Could not load Google Sheet (CSV). Proceeding without it.")


# Tabs
TAB1, TAB2, TAB3, TAB4 = st.tabs(["Discover", "Profile", "Signals", "Sheet"])

with TAB1:
    st.subheader("Discover — Who earned merit recently?")
    if merit_df.empty:
        st.info("Load merit data from the sidebar to enable discovery.")
    else:
        win = st.select_slider("Window", options=[7,14,30,60,90], value=14, format_func=lambda x: f"{x} days")
        users, topics = merit_discover(merit_df, window_days=win)
        col1, col2 = st.columns(2)
        with col1:
            st.markdown("**Top receivers (window)**")
            st.dataframe(users.rename(columns={"to_user":"user_id"}), use_container_width=True, height=420)
        with col2:
            st.markdown("**Hot topics by merit (window)**")
            if topics.empty:
                st.write("No topic_id present in the merit file lines loaded. Try increasing days or different source.")
            else:
                # Add links to Ninjastic and Bitcointalk
                topics["ninjastic"] = topics["topic_id"].apply(lambda x: NINJASTIC_TOPIC_URL.format(topic_id=int(x)))
                topics["bitcointalk"] = topics["topic_id"].apply(lambda x: BITCOINTALK_TOPIC_URL.format(topic_id=int(x)))
                st.dataframe(topics, use_container_width=True, height=420)
        st.caption("Tip: Click a topic_id → open in Ninjastic/Bitcointalk to read before replying.")

with TAB2:
    st.subheader("Profile Lens — Merit timeline")
    uid = st.text_input("Enter a Bitcointalk user_id (numeric)")
    if uid and not merit_df.empty:
        try:
            uid_int = int(uid)
            d = merit_df[(merit_df["to_user"] == uid_int) | (merit_df["from_user"] == uid_int)].copy()
            if d.empty:
                st.warning("No merit activity for this user in the loaded window.")
            else:
                d['day'] = d['ts'].dt.floor('D')
                daily = (d.groupby('day')
                           .agg(earned=('amount', lambda s: s[d.loc[s.index, 'to_user'] == uid_int].sum()),
                                sent=('amount', lambda s: s[d.loc[s.index, 'from_user'] == uid_int].sum()))
                           .reset_index())
                st.line_chart(daily.set_index('day')[['earned','sent']])
                colA, colB, colC = st.columns(3)
                with colA:
                    st.metric("Earned in window", int(d[d['to_user']==uid_int]['amount'].sum()))
                with colB:
                    st.metric("Sent in window", int(d[d['from_user']==uid_int]['amount'].sum()))
                with colC:
                    uniq = d[d['to_user']==uid_int]['from_user'].nunique()
                    st.metric("Unique senders", int(uniq))
                st.markdown(
                    f"Open in Ninjastic: [User {uid_int}]({NINJASTIC_USER_URL.format(user_id=uid_int)})  •  "
                    f"Search posts: [{NINJASTIC_SEARCH_URL}]({NINJASTIC_SEARCH_URL})"
                )
        except Exception:
            st.error("User id must be a number.")
    elif uid:
        st.info("Load merit data from the sidebar first.")

with TAB3:
    st.subheader("Signals — Reciprocity (last 30 days)")
    if merit_df.empty:
        st.info("Load merit data from the sidebar to compute signals.")
    else:
        days_sig = st.slider("Days", 7, 90, 30)
        min_pair = st.slider("Min pair total merit", 2, 20, 4)
        sig = reciprocity_signals(merit_df, days=days_sig, min_pair_total=min_pair)
        if sig.empty:
            st.write("No strong reciprocity detected in the loaded window.")
        else:
            st.dataframe(sig, use_container_width=True)
        st.caption("Note: These are neutral signals for human review — not accusations.")

        st.divider()
        st.subheader("One-click Telegram check (manual)")
        st.text("Send yourself a quick update of top earners in the selected window.")
        if st.button("Send Telegram message"):
            if not tg_token or not tg_chat:
                st.error("Provide bot token and chat id in the sidebar.")
            else:
                users, topics = merit_discover(merit_df, window_days=days_sig)
                top_lines = "\n".join([f"{int(r.to_user)}: +{int(r.earned)}" for r in users.head(10).itertuples()])
                msg = f"MeritRadar — top earners (last {days_sig}d):\n" + top_lines
                ok = tg_send(tg_token, tg_chat, msg)
                if ok:
                    st.success("Sent! Check your Telegram.")
                else:
                    st.error("Failed to send. Check token/chat id.")

with TAB4:
    st.subheader("Curated Merited Profiles (Google Sheet)")
    if sheet_df.empty:
        st.info("Could not load the Google Sheet. If it's private in your region, open it in a browser and export CSV.")
    else:
        st.dataframe(sheet_df, use_container_width=True, height=500)
        # Quick helper: if a column that looks like user_id exists, enable links
        candidates = [c for c in sheet_df.columns if c.lower() in ("user_id","userid","id")]
        if candidates:
            col = candidates[0]
            st.markdown("**Open in Ninjastic** (first 20 rows):")
            links = []
            for v in sheet_df[col].head(20):
                try:
                    v_int = int(v)
                    links.append(f"[{v_int}]({NINJASTIC_USER_URL.format(user_id=v_int)})")
                except Exception:
                    continue
            st.markdown(" • ".join(links))

st.divider()
st.markdown(
    "Made with ❤️ for Bitcointalk users. Data sources: "
    f"[LoyceV merit dump]({DEFAULT_MERIT_URL}), "
    f"[Ninjastic]({NINJASTIC_SEARCH_URL}), "
    "SuperNotifier community, "
    f"[Google Sheet CSV]({SHEET_CSV_URL})."
)

# -------------------------------------------------------------
# END OF FILE
# -------------------------------------------------------------

# -------------------------
# requirements.txt (create this separate file)
# -------------------------
# streamlit==1.38.0
# pandas==2.2.2
# numpy==1.26.4
# requests==2.32.3
