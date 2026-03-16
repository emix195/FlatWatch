# Streamlit dashboard do podglądu mieszkań i zmian (SQLite: flats.db)

import os
import re
import sqlite3
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import streamlit as st

# ---------------- USTAWIENIA ----------------
DB_PATH = "flats.db"
FIELDS_TO_COMPARE = ["status", "m2", "floor", "price", "price_per_m2", "completion"]

st.set_page_config(page_title="Real Estate Monitor", layout="wide")
st.title("Real Estate Monitor")
st.caption("Dashboard for tracking apartment listings, availability, and price changes.")

# (opcjonalny przycisk do czyszczenia cache)
st.sidebar.button("🔄 Wyczyść cache", on_click=lambda: st.cache_data.clear())

# --------------- KONWERSJE LICZB ---------------
def parse_number_pl_scalar(x: str) -> float:
    if x is None:
        return np.nan
    s = str(x).replace("\xa0", " ").strip().lower()
    s = (s.replace("zł/m²", "").replace("zł/m2", "").replace("zł", "")
           .replace("pln", "").replace("m²", "").replace("m2", "").strip())
    s = re.sub(r"[^0-9,\.\-\s]", "", s)
    if "," in s and "." in s:
        s = s.replace(".", "")
    s = s.replace(" ", "")
    if s.count(",") > 1:
        parts = s.split(","); s = "".join(parts[:-1]) + "," + parts[-1]
    s = s.replace(",", ".")
    if s in {"", "-", "."}:
        return np.nan
    try:
        return float(s)
    except Exception:
        return np.nan

def ensure_numeric_cols(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["price_num"] = pd.to_numeric(out.get("price_num", out.get("price")).apply(parse_number_pl_scalar), errors="coerce")
    out["m2_num"]    = pd.to_numeric(out.get("m2_num", out.get("m2")).apply(parse_number_pl_scalar), errors="coerce")
    out["ppm2_num"]  = pd.to_numeric(out.get("ppm2_num", out.get("price_per_m2")).apply(parse_number_pl_scalar), errors="coerce")
    need = out["ppm2_num"].isna() & out["price_num"].notna() & out["m2_num"].gt(0)
    out.loc[need, "ppm2_num"] = out.loc[need, "price_num"] / out.loc[need, "m2_num"]
    return out

def format_pl(n, decimals=0):
    try:
        if n is None or (isinstance(n, float) and np.isnan(n)):
            return "—"
        s = f"{float(n):,.{decimals}f}".replace(",", " ").replace(".", ",")
        return s
    except Exception:
        return "—"

# ---- Heurystyka: cena całkowita omyłkowo równa cenie za m² (częste na DOMD)
def fix_misparsed_totals(df: pd.DataFrame) -> pd.DataFrame:
    """
    Jeżeli price_num ≈ ppm2_num (współczynnik 0.5–1.5) i m2_num > 10,
    oraz developer to domd.pl (lub url na domd.pl), uznaj że to NIE jest cena całkowita.
    Wtedy czyścimy price/price_num → NaN/"" (tak, by trafiło do 'Inne' lub 'Sprzedane').
    """
    out = df.copy()
    dev = out.get("developer", pd.Series("", index=out.index)).astype(str).str.lower()
    url = out.get("url", pd.Series("", index=out.index)).astype(str).str.lower()

    # flaga domeny DOMD
    is_domd = dev.str.contains("domd", na=False) | url.str.contains("://(?:www\.)?domd\.pl", na=False)

    out = ensure_numeric_cols(out)
    ratio = out["price_num"] / out["ppm2_num"]
    cond_like_unit_price = (
        is_domd &
        out["price_num"].notna() & out["ppm2_num"].notna() &
        out["m2_num"].gt(10) &
        ratio.between(0.5, 1.5, inclusive="both")
    )
    # wyczyść błędną "cenę całkowitą"
    out.loc[cond_like_unit_price, "price_num"] = np.nan
    out.loc[cond_like_unit_price, "price"] = ""

    return out

# --------------- INWESTYCJA Z URL ---------------
def extract_investment_from_url(url: str) -> tuple[str, str]:
    try:
        u = str(url or "")
        path = re.sub(r"#.*$", "", u)
        m_domd = re.search(r"https?://(?:www\.)?domd\.pl/pl-[a-z]{2}/([^/]+)/mieszkanie", u, flags=re.I)
        if m_domd:
            raw = m_domd.group(1); norm = raw.lower(); return raw, norm
        parts = [p for p in path.split("/") if p]
        if "mieszkanie" not in parts:
            return "pozostałe", "pozostałe"
        i = parts.index("mieszkanie")
        if i + 2 < len(parts):
            raw = parts[i + 1]
        else:
            return "pozostałe", "pozostałe"
        norm = raw.lower()
        norm = re.sub(r"-(etap|stage|phase)-?\d+[a-z]?$", "", norm)
        norm = re.sub(r"-{2,}", "-", norm).strip("-")
        if not norm:
            norm = "pozostałe"
        return raw, norm
    except Exception:
        return "pozostałe", "pozostałe"

# --------------- Wczytanie bazy ---------------
@st.cache_data(show_spinner=False)
def load_all_readings(db_path: str) -> pd.DataFrame:
    base_cols = [
        "id","status","m2","floor","price","price_per_m2","completion",
        "url","project_url","project_name","developer","timestamp"
    ]
    if not os.path.exists(db_path):
        return pd.DataFrame(columns=base_cols + ["uid","ts","price_num","ppm2_num","m2_num","project_raw","project_norm","archived"])

    conn = sqlite3.connect(db_path)
    df = pd.read_sql_query(f"""
        SELECT {", ".join(base_cols)}
        FROM flats
        ORDER BY datetime(timestamp)
    """, conn)
    conn.close()

    df["url"] = df["url"].fillna("").astype(str)
    df["id"]  = df["id"].fillna("").astype(str)

    df["uid"] = df["url"].where(df["url"].str.len() > 0, df["id"])
    mask_empty = df["uid"].eq("")
    if mask_empty.any():
        df.loc[mask_empty, "uid"] = "row-" + df.index[mask_empty].astype(str)

    df["ts"] = pd.to_datetime(df["timestamp"], errors="coerce")

    df["price_num"] = df["price"].apply(parse_number_pl_scalar)
    df["ppm2_num"]  = df["price_per_m2"].apply(parse_number_pl_scalar)
    df["m2_num"]    = df["m2"].apply(parse_number_pl_scalar)
    need_ppm2 = df["ppm2_num"].isna() & df["price_num"].notna() & df["m2_num"].gt(0)
    df.loc[need_ppm2, "ppm2_num"] = df.loc[need_ppm2, "price_num"] / df.loc[need_ppm2, "m2_num"]

    proj_raw_norm = df["url"].astype(str).apply(extract_investment_from_url)
    df["project_raw"]  = proj_raw_norm.apply(lambda x: x[0])
    df["project_norm"] = proj_raw_norm.apply(lambda x: x[1])

    df["developer"] = df["developer"].fillna("")
    need_fill = df["developer"].eq("")
    dom = df["url"].str.extract(r"https?://([^/]+)/", expand=False).fillna("unknown")
    dom = dom.str.lower().str.replace(r"^www\.", "", regex=True)
    df.loc[need_fill, "developer"] = dom
    df["developer"] = df["developer"].str.lower().str.replace(r"^www\.", "", regex=True)

    st_words = df["status"].fillna("").str.lower()
    df["archived"] = (
        st_words.str.contains("sprzed", na=False) |
        st_words.str.contains("niedostęp", na=False) |
        st_words.str.contains("niedostep", na=False)
    )

    # >>> NOWE: od razu wyczyść fałszywe ceny całkowite (np. DOMD)
    df = fix_misparsed_totals(df)

    return df

def build_latest_with_prev(df_all: pd.DataFrame) -> pd.DataFrame:
    if df_all.empty:
        return df_all.copy()
    df_sorted = df_all.sort_values(["uid", "ts"]).copy()
    latest = df_sorted.groupby("uid").tail(1).copy()
    sizes = df_sorted.groupby("uid").size()
    uids_2plus = sizes[sizes >= 2].index
    if len(uids_2plus) > 0:
        prev = (
            df_sorted[df_sorted["uid"].isin(uids_2plus)]
            .groupby("uid").nth(-2).reset_index()
        )
    else:
        prev = pd.DataFrame(columns=df_sorted.columns)

    prev_cols_full = ["uid", "status", "m2", "floor", "price", "price_per_m2", "completion",
                      "price_num", "m2_num", "ppm2_num"]
    for col in prev_cols_full:
        if col not in prev.columns:
            prev[col] = np.nan if col.endswith("_num") else ""

    prev_small = prev[prev_cols_full].rename(columns={
        "status": "status_prev",
        "m2": "m2_prev",
        "floor": "floor_prev",
        "price": "price_prev",
        "price_per_m2": "price_per_m2_prev",
        "completion": "completion_prev",
        "price_num": "price_num_prev",
        "m2_num": "m2_num_prev",
        "ppm2_num": "ppm2_num_prev",
    })

    out = latest.merge(prev_small, on="uid", how="left")

    for c in ["status_prev", "m2_prev", "floor_prev", "price_prev", "price_per_m2_prev", "completion_prev"]:
        if c not in out.columns: out[c] = ""
    for c in ["price_num_prev", "m2_num_prev", "ppm2_num_prev"]:
        if c not in out.columns: out[c] = np.nan

    return out

def add_sold_and_category(latest_with_prev: pd.DataFrame, history_df: pd.DataFrame) -> pd.DataFrame:
    out = latest_with_prev.copy()

    # had_price_ever po UID (po odszumieniu!)
    hist_clean = fix_misparsed_totals(ensure_numeric_cols(history_df))
    if hist_clean.empty:
        out["had_price_ever"] = False
    else:
        had_price = hist_clean.groupby("uid")["price_num"].apply(lambda s: s.notna().any()).rename("had_price_ever")
        out = out.merge(had_price, on="uid", how="left")
        out["had_price_ever"] = out["had_price_ever"].fillna(False)

    out = ensure_numeric_cols(fix_misparsed_totals(out))
    status_now = out["status"].fillna("").str.lower()
    has_price_now = out["price_num"].notna()

    status_prev = out.get("status_prev", pd.Series("", index=out.index)).fillna("").str.lower()

    looks_available_now = status_now.str.contains("dostęp", na=False)
    looks_not_available_now = (
        status_now.str.contains("sprzed", na=False) |
        status_now.str.contains("niedostęp", na=False) |
        status_now.str.contains("niedostep", na=False)
    )
    was_available = status_prev.str.contains("dostęp", na=False)

    sold = (was_available & looks_not_available_now) | ((~has_price_now) & (out["had_price_ever"]))
    out["sold"] = sold.fillna(False)
    out["archived"] = looks_not_available_now

    out["category"] = "Aktywne"
    out.loc[out["sold"], "category"] = "Sprzedane"
    out.loc[~out["sold"] & out["archived"], "category"] = "Archiwum"
    out.loc[(~out["sold"]) & (~out["archived"]) & (~has_price_now) & (~out["had_price_ever"]), "category"] = "Inne"

    return out

# --------------- WIDOK / LOGIKA ---------------
df_all = load_all_readings(DB_PATH)
if df_all.empty:
    st.warning("No data found in the database. Run dev_monitor.py first to collect listings.")
    st.stop()

with st.expander("📦 Liczba rekordów per developer (z całej bazy)"):
    dev_counts = (df_all["developer"].str.lower().str.replace(r"^www\.", "", regex=True)
                  .value_counts().rename_axis("developer").to_frame("rekordy"))
    st.dataframe(dev_counts, width='content')

latest_prev = build_latest_with_prev(df_all)
result_df = add_sold_and_category(latest_prev, df_all)

# ----------- Widok ----------- 
view_mode = st.radio("Widok", ["Aktywne", "Archiwum", "Sprzedane", "Inne"], horizontal=True)
result_df = result_df[result_df["category"] == view_mode].copy()

# ----------- SIDEBAR: Zakres dat itp. ----------- 
st.sidebar.header("Filtry")
preset = st.sidebar.selectbox("Zakres czasu", ["Wszystko", "7 dni", "14 dni", "30 dni", "60 dni", "6 miesięcy", "1 rok"], index=0)
date_from = None
now = datetime.now()
if preset != "Wszystko":
    delta = {"7 dni":7, "14 dni":14, "30 dni":30, "60 dni":60, "6 miesięcy":182, "1 rok":365}[preset]
    date_from = now - timedelta(days=delta)
custom_range = st.sidebar.checkbox("Użyj własnego zakresu dat")
if custom_range:
    col_d1, col_d2 = st.sidebar.columns(2)
    d1 = col_d1.date_input("Od", value=(now - timedelta(days=30)).date())
    d2 = col_d2.date_input("Do", value=now.date())
    try:
        date_from = datetime.combine(d1, datetime.min.time())
        date_to   = datetime.combine(d2, datetime.max.time())
    except Exception:
        date_from = None; date_to = None
else:
    date_to = None

devs = sorted(result_df["developer"].dropna().unique().tolist())
dev_sel = st.sidebar.multiselect("Deweloper", devs, default=devs)

projs = sorted([p for p in result_df["project_norm"].dropna().unique().tolist() if p and p.lower() != "none"])
proj_sel = st.sidebar.multiselect("Inwestycja (po adresie URL, etapy scalone)", projs, default=projs)

only_available = False
if view_mode == "Aktywne":
    only_available = st.sidebar.checkbox("Tylko dostępne (status zawiera 'Dostęp')", value=False)

tmp_num = ensure_numeric_cols(result_df)
min_ppm2 = float(np.nanmin(tmp_num["ppm2_num"].values)) if tmp_num["ppm2_num"].notna().any() else 0.0
max_ppm2 = float(np.nanmax(tmp_num["ppm2_num"].values)) if tmp_num["ppm2_num"].notna().any() else 0.0
ppm2_range = st.sidebar.slider("Cena za m² (zł)", 0.0, max(1.0, round(max_ppm2, 0)), (0.0, max(1.0, round(max_ppm2, 0))), 1.0)

min_m2 = float(np.nanmin(tmp_num["m2_num"].values)) if tmp_num["m2_num"].notna().any() else 0.0
max_m2 = float(np.nanmax(tmp_num["m2_num"].values)) if tmp_num["m2_num"].notna().any() else 0.0
m2_range = st.sidebar.slider("Metraż (m²)", 0.0, max(1.0, round(max_m2, 1)), (0.0, max(1.0, round(max_m2, 1))), 0.5)

search_text = st.sidebar.text_input("Szukaj w ID/URL", "")
sort_by = st.sidebar.selectbox("Sortuj wg", ["ppm2_num", "price_num", "m2_num", "id", "timestamp"], index=0)
sort_dir = st.sidebar.radio("Kierunek", ["rosnąco", "malejąco"], index=1)

# ----------- Zastosuj filtry ----------- 
base_df = result_df.copy()
if date_from is not None:
    base_df = base_df[pd.to_datetime(base_df["timestamp"], errors="coerce") >= date_from]
if date_to is not None:
    base_df = base_df[pd.to_datetime(base_df["timestamp"], errors="coerce") <= date_to]
if dev_sel:
    base_df = base_df[base_df["developer"].isin(dev_sel)]
if proj_sel:
    base_df = base_df[base_df["project_norm"].isin(proj_sel)]
if only_available and "status" in base_df:
    base_df = base_df[base_df["status"].str.contains("Dostęp", case=False, na=False)]

base_df = ensure_numeric_cols(base_df)
base_df = fix_misparsed_totals(base_df)

ppm2_ok = base_df["ppm2_num"].between(ppm2_range[0], ppm2_range[1], inclusive="both") | base_df["ppm2_num"].isna()
m2_ok   = base_df["m2_num"].between(m2_range[0], m2_range[1], inclusive="both") | base_df["m2_num"].isna()
base_df = base_df[ppm2_ok & m2_ok]

if search_text.strip():
    q = search_text.strip().lower()
    base_df = base_df[ base_df["id"].str.lower().str.contains(q, na=False) | base_df["url"].str.lower().str.contains(q, na=False) ]

ascending = (sort_dir == "rosnąco")
base_df = base_df.sort_values(by=[sort_by, "id"], ascending=[ascending, True])

# ----------- Tabela główna -----------
st.subheader(f"Aktualny stan — **{view_mode}**")
st.caption("Kategorie: **Sprzedane** (kiedyś miało cenę i teraz brak, lub było 'Dostępne' a teraz niedostępne), **Inne** (nigdy nie miało ceny), **Archiwum** (status niedostępny), **Aktywne** (reszta).")

def styler_with_changed(df: pd.DataFrame):
    def row_style(r):
        return ["background-color: #ffdddd" if r.get("changed", False) else "" for _ in r]
    return df.style.apply(row_style, axis=1)

def mark_changes(latest_df: pd.DataFrame, prev_cols=None) -> pd.DataFrame:
    if prev_cols is None:
        prev_cols = ["status_prev", "price_num_prev", "m2_num_prev", "ppm2_num_prev"]
    out = latest_df.copy()
    flags, diffs_all = [], []
    for _, row in out.iterrows():
        diffs = []
        for f in FIELDS_TO_COMPARE:
            old = row.get(f + "_prev", np.nan)
            new = row.get(f, np.nan)
            if f in ("price", "price_per_m2", "m2"):
                oldn = parse_number_pl_scalar(old); newn = parse_number_pl_scalar(new)
                if (pd.isna(oldn) and pd.isna(newn)) or (not pd.isna(oldn) and not pd.isna(newn) and abs(oldn - newn) < 1e-6):
                    continue
                diffs.append(f"{f}: {old} → {new}")
            else:
                if str(old) != str(new):
                    diffs.append(f"{f}: {old} → {new}")
        flags.append(len(diffs) > 0); diffs_all.append(" | ".join(diffs))
    out["changed"] = flags; out["diffs"] = diffs_all
    return out

# zapewnij *_prev kolumny
for f in ["status","m2","price","price_per_m2","completion"]:
    c = f + "_prev"
    if c not in base_df.columns:
        base_df[c] = ""

show_cols = [
    "id", "category", "status", "m2", "floor",
    "price", "price_per_m2",
    "url",
    "project_norm", "developer",
    "timestamp", "changed", "diffs"
]

col_cfg = {
    "id": "ID",
    "category": "Kategoria",
    "status": "Status",
    "m2": "Metraż",
    "floor": "Piętro",
    "price": "Cena",
    "price_per_m2": "Cena/m²",
    "url": st.column_config.LinkColumn("Link (pełny)", display_text="otwórz"),
    "project_norm": "Inwestycja (scalona)",
    "developer": "Deweloper",
    "timestamp": "Zapis",
    "changed": "Zmiana?",
    "diffs": "Różnice"
}

base_df = mark_changes(base_df)
try:
    st.dataframe(styler_with_changed(base_df[show_cols]), width='stretch', column_config=col_cfg)
except Exception:
    st.dataframe(base_df[show_cols], width='stretch', column_config=col_cfg)

# ----------- Podsumowanie ----------- 
st.markdown("---")
st.subheader("📌 Podsumowanie (po zastosowanych filtrach)")

total = base_df["uid"].nunique() if "uid" in base_df.columns else base_df["id"].nunique()
available = int(base_df["status"].str.contains("Dostęp", case=False, na=False).sum())
changed_cnt = int(base_df.get("changed", pd.Series(False, index=base_df.index)).sum())

base_df = ensure_numeric_cols(base_df)
avg_price = float(base_df["price_num"].mean(skipna=True)) if not base_df.empty else float("nan")
avg_ppm2  = float(base_df["ppm2_num"].mean(skipna=True))  if not base_df.empty else float("nan")
avg_m2    = float(base_df["m2_num"].mean(skipna=True))    if not base_df.empty else float("nan")

c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Liczba mieszkań (unikalne)", int(total))
c2.metric("Dostępne (status = Dostępne)", int(available))
c3.metric("Śr. metraż (m²)", format_pl(avg_m2, 2))
c4.metric("Śr. cena (zł)", format_pl(avg_price, 0))
c5.metric("Śr. cena za m² (zł/m²)", format_pl(avg_ppm2, 0))
c6.metric("Wiersze ze zmianą", changed_cnt)

st.caption(f"Ostatnia aktualizacja: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
