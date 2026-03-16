# Real Estate Monitor
# Crawler/monitor mieszkań dla wielu deweloperów
# - Sitemap (+ .gz) + BFS (allow/deny, max depth/pages)
# - Tylko polskie wersje (odrzuca /en/ i "bez-lokalizacji")
# - Kanonikalizacja URL (canonical absolutny lub final po redirectach)
# - Normalizacja slugów projektu (usuwa -etap-<nr>, -stage-<nr>, -phase-<nr>, trailing -<nr>)
# - Dedykowane parsery (DOM Development, ATAL)
# - Opcja --require-id (wymaga ID w ścieżce lub query ?id=)
# - SQLite: WAL + timeout + retry gdy "database is locked"
# - Statystyki + whitelist zewnętrznych hostów per developer + AUTO-WHITELIST (samodopisuje hosty)

import argparse
import os
import re
import time
import sqlite3
from urllib.parse import (
    urljoin, urlparse, urlunparse, parse_qsl, urlencode, parse_qs
)
from datetime import datetime
import json
import gzip

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from bs4 import BeautifulSoup

# --- natychmiastowe logi + UTF-8 ---
import sys
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
from functools import partial as _partial
_print = print
print = _partial(_print, flush=True)
# -----------------------------------

DEFAULT_DB = "flats.db"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) FlatsMonitor/2.3 (+local)"

# --- Dopuszczone zewnętrzne hosty per domena startowa (developer-root) ---
FOLLOW_WHITELIST = {
    # ATAL: niektóre inwestycje mają osobne domeny
    "atal.pl": {
        "zakatekharmonia.pl",
        # dopisuj ręcznie, jeśli chcesz wymusić —
        # ale z AUTO_WHITELIST nie jest to konieczne
    },
    # przykłady dla innych (na przyszłość):
    # "ronson.pl": {"subdomena-ronson.pl"},
    # "domd.pl": {"nowyserwis-domd.pl"},
}

# --- AUTO WHITELIST ustawienia ---
AUTO_WHITELIST = True
AUTO_WHITELIST_MAX_HOSTS = 10     # maks. ile nowych hostów można dodać dynamicznie
AUTO_TEST_TIMEOUT = (4, 12)       # (connect, read) sekundy do weryfikacji kandydata hosta
AUTO_BRAND_HINTS = [
    # klasy/teksty typowe dla stron ofertowych
    "apartment__price__item", "apartmentTile", "flat-detail-value",
    "Cena brutto za m", "Cena mieszkania brutto", "Cena całkowita brutto",
    "Cena za m", "Cena/m", "Powierzchnia", "Status", "m²", "m2",
]
AUTO_URL_HINTS = ["apartamenty-i-lokale", "mieszkan", "mieszkanie", "inwest", "oferta", "osiedl"]

# cache dynamicznych hostów w trakcie przebiegu
_dynamic_allowed_hosts = set()

def _host_matches(host: str, root: str) -> bool:
    host = (host or "").lower()
    root = (root or "").lower()
    return host == root or host == f"www.{root}" or host.endswith(f".{root}")

# URL-e mieszkań:
#   /mieszkanie/<...>/<id>  lub  /mieszkanie/<id>
#   /mieszkania/<...>...
#   ATAL: /apartamenty-i-lokale/<slug>/
APT_REGEX = re.compile(
    r"/(?:(?:oferta/)?mieszkan(?:ie|ia)|apartamenty-i-lokale)"
    r"/[a-z0-9-]+(?:/[a-z0-9-]+)?/?(?:\?.*)?$",
    re.I,
)
#   domd.pl: /pl-pl/<miasto>/mieszkanie?id=...
APT_PATH_MIESZKANIE = re.compile(r"/pl-[a-z]{2}/[a-z0-9-]+/mieszkanie/?$", re.I)

# SZERSZY wzorzec ID w segmencie: start literą/cyfrą + [a-z0-9_-]
ID_SEGMENT = re.compile(r"^[a-z0-9][\w-]*$", re.I)
# ZAOSTRZONE: ID w query ?id= — tylko znaki „zbite”, bez spacji/plusów/kropek
ID_QUERY_VAL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")

PROJECT_HINTS = ["inwestyc", "osiedl", "projekt", "oferta", "lokalizac", "etap", "apartament"]
FIELDS = ["status", "m2", "floor", "price", "price_per_m2", "completion"]

# ------------------- DB -------------------
def connect_db(db_path: str):
    db_dir = os.path.dirname(db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn

def ensure_schema(db_path: str):
    conn = connect_db(db_path)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS flats (
            id TEXT,
            status TEXT,
            m2 TEXT,
            floor TEXT,
            price TEXT,
            price_per_m2 TEXT,
            completion TEXT,
            url TEXT,
            project_url TEXT,
            project_name TEXT,
            developer TEXT,
            timestamp TEXT
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS changes (
            id TEXT,
            url TEXT,
            field TEXT,
            old_value TEXT,
            new_value TEXT,
            changed_at TEXT
        )
    """)
    # migracja defensywna
    c.execute("PRAGMA table_info(flats)")
    have = {row[1] for row in c.fetchall() }
    need = ["id","status","m2","floor","price","price_per_m2","completion",
            "url","project_url","project_name","developer","timestamp"]
    for col in need:
        if col not in have:
            c.execute(f"ALTER TABLE flats ADD COLUMN {col} TEXT")
    # indeksy
    c.execute("CREATE INDEX IF NOT EXISTS idx_flats_id_time ON flats(id, timestamp)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_flats_url ON flats(url)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_changes_id_time ON changes(id, changed_at)")
    conn.commit()
    conn.close()

def _execute_with_retry(conn: sqlite3.Connection, sql: str, params=(), retries=6, delay=0.15):
    for i in range(retries):
        try:
            conn.execute(sql, params)
            return
        except sqlite3.OperationalError as e:
            if "locked" in str(e).lower() and i < retries - 1:
                time.sleep(delay)
                continue
            raise

def save_reading(db_path: str, data: dict):
    conn = connect_db(db_path)
    try:
        _execute_with_retry(conn, """
            INSERT INTO flats (id, status, m2, floor, price, price_per_m2, completion,
                               url, project_url, project_name, developer, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            data.get("id",""),
            data.get("status",""),
            data.get("m2",""),
            data.get("floor",""),
            data.get("price",""),
            data.get("price_per_m2",""),
            data.get("completion",""),
            data.get("url",""),
            data.get("project_url",""),
            data.get("project_name",""),
            data.get("developer",""),
            data.get("timestamp",""),
        ))
        conn.commit()
    finally:
        conn.close()

def get_last_reading(db_path: str, flat_id: str):
    conn = connect_db(db_path)
    try:
        c = conn.cursor()
        c.execute("""
            SELECT id, status, m2, floor, price, price_per_m2, completion, url,
                   project_url, project_name, developer, timestamp
            FROM flats
            WHERE id = ?
            ORDER BY datetime(timestamp) DESC
            LIMIT 1
        """, (flat_id,))
        row = c.fetchone()
        return row
    finally:
        conn.close()

def save_change(db_path: str, flat_id: str, url: str, field: str, old: str, new: str):
    conn = connect_db(db_path)
    try:
        _execute_with_retry(conn, """
            INSERT INTO changes (id, url, field, old_value, new_value, changed_at)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (flat_id, url, field, old, new, datetime.now().isoformat()))
        conn.commit()
    finally:
        conn.close()

# ------------------- HTTP -------------------
def make_session():
    s = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET", "HEAD"])
    )
    adapter = HTTPAdapter(max_retries=retries, pool_connections=16, pool_maxsize=16)
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    s.headers.update({"User-Agent": UA})
    return s

SESSION = make_session()

# ------------------- UTIL -------------------
def normalize_url(u: str) -> str:
    pu = urlparse(u)
    q = urlencode(sorted(parse_qsl(pu.query, keep_blank_values=True)), doseq=True)
    return urlunparse((pu.scheme, pu.netloc, pu.path, pu.params, q, ""))

def is_polish_url(url: str, domain: str) -> bool:
    u = urlparse(url)
    host = (u.netloc or "").lower()
    main = (domain or "").lower()

    # root + subdomeny + whitelista + dynamiczne
    if _host_matches(host, main):
        pass
    else:
        allowed_ext = set(FOLLOW_WHITELIST.get(main, set()))
        # dopuszczamy subdomeny hostów z whitelisty i dynamicznych
        if not any(_host_matches(host, w) for w in allowed_ext | _dynamic_allowed_hosts):
            return False

    path = (u.path or "").lower()
    if "/en/" in path or "bez-lokalizacji" in path:
        return False
    return True

def is_polish_page(soup: BeautifulSoup) -> bool:
    html_tag = soup.find("html")
    lang = (html_tag.get("lang") or "").lower() if html_tag else ""
    og_locale_el = soup.select_one('meta[property="og:locale"]')
    og_locale = (og_locale_el.get("content") or "").lower() if og_locale_el else ""
    return ("pl" == lang) or lang.startswith("pl-") or "pl_pl" in og_locale or og_locale.startswith("pl")

def norm_text(soup: BeautifulSoup, sel: str) -> str:
    el = soup.select_one(sel)
    if not el:
        return ""
    return re.sub(r"\s+", " ", el.get_text(" ", strip=True)).strip()

def get_xml_soup(text: str) -> BeautifulSoup:
    return BeautifulSoup(text, "lxml-xml")

def _maybe_decompress(response: requests.Response) -> str:
    ct = (response.headers.get("Content-Type") or "").lower()
    if "gzip" in ct or response.url.endswith(".gz"):
        return gzip.decompress(response.content).decode(response.encoding or "utf-8", errors="replace")
    return response.text

def _url_passes_paths(url: str, allow_paths, deny_paths) -> bool:
    p = urlparse(url).path.lower()
    if deny_paths and any(dp in p for dp in deny_paths):
        return False
    if allow_paths and not any(ap in p for ap in allow_paths):
        return False
    return True

def _looks_like_investment_html(soup: BeautifulSoup) -> bool:
    # heurystyka: klasy / słowa kluczowe
    txt = soup.get_text(" ", strip=True).lower()[:200000]
    for h in AUTO_BRAND_HINTS:
        if h.lower() in txt:
            return True
    # typowe struktury
    if soup.select(".apartment__price__item, .apartmentTile, .flat-detail-value"):
        return True
    return False

def maybe_auto_allow(url: str, main_domain: str, allow_paths, deny_paths) -> bool:
    """Próbuje dodać nowy host do dozwolonych, jeśli wygląda na stronę inwestycji/mieszkania."""
    if not AUTO_WHITELIST:
        return False
    try:
        u = urlparse(url)
        host = (u.netloc or "").lower()
        main = (main_domain or "").lower()
        if _host_matches(host, main):
            return True  # i tak jest dozwolony
        # już dodany?
        if any(_host_matches(host, w) for w in FOLLOW_WHITELIST.get(main, set()) | _dynamic_allowed_hosts):
            return True
        # limit?
        if len(_dynamic_allowed_hosts) >= AUTO_WHITELIST_MAX_HOSTS:
            return False
        # URL/ścieżka wygląda sensownie?
        if not any(h in (u.path or "").lower() for h in AUTO_URL_HINTS):
            return False
        # szybka weryfikacja HTTP
        resp = SESSION.get(url, timeout=AUTO_TEST_TIMEOUT, allow_redirects=True)
        if resp.status_code != 200:
            return False
        soup = BeautifulSoup(resp.text, "lxml")
        if not is_polish_page(soup):
            return False
        if not _looks_like_investment_html(soup):
            return False
        # przechodzi: dodaj host
        _dynamic_allowed_hosts.add(host)
        print(f"✅ AUTO-WHITELIST: dodano host '{host}' (root: {main}) na podstawie {url}")
        return True
    except Exception:
        return False

# ------------------- URL klasyfikacja -------------------
def looks_like_flat_with_id(path: str, query: str) -> bool:
    # domd.pl przypadek: /pl-pl/<miasto>/mieszkanie?id=...
    if APT_PATH_MIESZKANIE.search(path):
        q = parse_qs(query)
        vid = (q.get("id") or [""])[0]
        # odrzuć spacje/plusy/kropki i zbyt długie wartości, trzymaj się wzorca
        if not vid or "+" in vid or " " in vid or "." in vid or len(vid) > 64:
            return False
        return bool(ID_QUERY_VAL.match(vid))
    # klasyczne: /mieszkanie/<slug>/<id>  lub /mieszkanie/<id> (także /mieszkania/, /apartamenty-i-lokale/)
    parts = path.strip("/").split("/")
    for anchor in ("mieszkanie", "mieszkania", "apartamenty-i-lokale"):
        try:
            i = parts.index(anchor)
            break
        except ValueError:
            i = None
    if i is None:
        return False
    if i + 1 < len(parts):
        last = parts[-1]
        return bool(ID_SEGMENT.match(last))
    return False

def is_project_link(url: str, anchor_text: str = "") -> bool:
    txt = (anchor_text or "").lower()
    u = url.lower()
    return any(k in u for k in PROJECT_HINTS) or any(k in txt for k in PROJECT_HINTS)

def is_apartment_link(url: str, require_id: bool = False) -> bool:
    pu = urlparse(url)
    p = pu.path.lower()
    if "bez-lokalizacji" in p or "/en/" in p:
        return False
    if APT_REGEX.search(p) or APT_PATH_MIESZKANIE.search(p):
        return looks_like_flat_with_id(p, pu.query) if require_id else True
    return False

# ------------------- Normalizacja projektu -------------------
def normalize_project_slug(slug: str) -> str:
    s = (slug or "").strip().lower()
    s = re.sub(r"-(etap|stage|phase)-?\d+[a-z]?$", "", s)
    s = re.sub(r"-\d+[a-z]?$", "", s)
    return s

def extract_project_from_url(url: str) -> str:
    parts = urlparse(url).path.strip("/").split("/")
    cand = ""
    for key in ("mieszkanie", "mieszkania", "apartamenty-i-lokale"):
        try:
            idx = parts.index(key)
            if idx + 2 < len(parts):
                cand = parts[idx + 1]
            break
        except ValueError:
            continue
    return normalize_project_slug(cand) if cand else ""

# ------------------- Sitemap -------------------
def extract_from_sitemap(start_url: str, domain: str, allow_paths=None, deny_paths=None, sitemap_max: int = 0):
    """
    Zbiera URL-e z sitemap i sitemap-index. Akceptuje też www.* i subdomeny tej samej marki
    (przez _host_matches + is_polish_url). Opcjonalnie filtruje ścieżki i limituje liczbę URL-i.
    """
    allow_paths = [p.strip().lower() for p in (allow_paths or []) if p.strip()]
    deny_paths  = [p.strip().lower() for p in (deny_paths  or []) if p.strip()]

    candidates = [
        urljoin(start_url, "/sitemap.xml"),
        urljoin(start_url, "/sitemap_index.xml"),
        urljoin(start_url, "/sitemap-index.xml"),
        urljoin(start_url, "/sitemap.xml.gz"),
        urljoin(start_url, "/sitemap_index.xml.gz"),
        urljoin(start_url, "/sitemap-index.xml.gz"),
    ]

    found_sitemaps = set()

    # 1) Odkryj sitemapy (indeksy i zwykłe) – akceptuj hosty zgodne z _host_matches
    for sm in candidates:
        try:
            r = SESSION.get(sm, timeout=(5, 25))
            if r.status_code != 200:
                continue
            text = _maybe_decompress(r)
            soup = get_xml_soup(text)
            if soup.find("sitemapindex"):
                for loc in soup.find_all("loc"):
                    link = (loc.get_text() or "").strip()
                    if not link:
                        continue
                    if _host_matches(urlparse(link).netloc, domain):
                        found_sitemaps.add(link)
            elif soup.find("urlset"):
                found_sitemaps.add(sm)
        except Exception:
            continue

    # 2) Zbierz URL-e z wszystkich sitemap; filtruj host, język i ścieżki
    all_urls = []
    for sm in list(found_sitemaps):
        try:
            r = SESSION.get(sm, timeout=(5, 25))
            if r.status_code != 200:
                continue
            text = _maybe_decompress(r)
            soup = get_xml_soup(text)
            for url in soup.find_all("url"):
                loc = url.find("loc")
                if not loc:
                    continue
                link = (loc.get_text() or "").strip()
                if not link:
                    continue
                # Akceptuj www.* i subdomeny, następnie filtr PL/deny/allow
                if not is_polish_url(link, domain):
                    continue
                if deny_paths and any(dp in urlparse(link).path.lower() for dp in deny_paths):
                    continue
                if allow_paths and not any(ap in urlparse(link).path.lower() for ap in allow_paths):
                    continue
                all_urls.append(normalize_url(link))
        except Exception:
            continue

    # dedupe + ewentualny limit
    all_urls = list(dict.fromkeys(all_urls))
    if sitemap_max and sitemap_max > 0:
        all_urls = all_urls[:sitemap_max]

    print(f"ℹ️ Sitemap URLs (po filtrach): {len(all_urls)}")
    return set(all_urls)

# ------------------- BFS crawl -------------------
def crawl(start_url: str, domain: str, max_pages: int, delay: float,
          allow_paths=None, deny_paths=None, max_depth: int = 3):
    from collections import deque
    allow_paths = [p.strip().lower() for p in (allow_paths or []) if p.strip()]
    deny_paths  = [p.strip().lower() for p in (deny_paths  or []) if p.strip()]

    seen = set()
    q = deque([(start_url, 0)])
    pages = 0

    while q and (max_pages <= 0 or pages < max_pages):
        url, depth = q.popleft()
        url = normalize_url(url)
        if url in seen:
            continue
        seen.add(url)

        # AUTO-WHITELIST: jeżeli URL nie przechodzi filtra hosta, spróbuj dodać host
        if not is_polish_url(url, domain):
            maybe_auto_allow(url, domain, allow_paths, deny_paths)
            if not is_polish_url(url, domain):
                continue

        path = urlparse(url).path.lower()
        if any(dp in path for dp in deny_paths):
            continue

        try:
            r = SESSION.get(url, timeout=(5, 25), allow_redirects=True)
            r.raise_for_status()
            soup = BeautifulSoup(r.text, "lxml")
        except Exception:
            continue

        pages += 1
        yield url, soup

        if depth >= max_depth:
            continue

        # standardowe <a href=...>
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if href.startswith(("mailto:", "tel:")):
                continue
            nxt = urljoin(url, href)

            # AUTO-WHITELIST przed filtrami
            if not is_polish_url(nxt, domain):
                maybe_auto_allow(nxt, domain, allow_paths, deny_paths)
                if not is_polish_url(nxt, domain):
                    continue

            if not _url_passes_paths(nxt, allow_paths, deny_paths):
                continue

            nurl = normalize_url(nxt)
            if nurl not in seen:
                q.append((nurl, depth + 1))

        # linki w atrybucie data-link (np. kafelki ATAL)
        for el in soup.select("[data-link]"):
            dl = (el.get("data-link") or "").strip()
            if not dl:
                continue
            nxt = urljoin(url, dl)

            # AUTO-WHITELIST przed filtrami
            if not is_polish_url(nxt, domain):
                maybe_auto_allow(nxt, domain, allow_paths, deny_paths)
                if not is_polish_url(nxt, domain):
                    continue

            if not _url_passes_paths(nxt, allow_paths, deny_paths):
                continue

            nurl = normalize_url(nxt)
            if nurl not in seen:
                q.append((nurl, depth + 1))

        if delay:
            time.sleep(delay)

# ------------------- Parser mieszkania (ogólne) -------------------
def resolve_best_url(flat_url: str):
    resp = SESSION.get(flat_url, timeout=(5, 25), allow_redirects=True)
    resp.raise_for_status()

    ct = (resp.headers.get("Content-Type") or "").lower()
    txt = resp.text
    looks_xml = "xml" in ct or txt.lstrip().startswith("<?xml")
    if looks_xml:
        soup = get_xml_soup(txt)
        return resp.url, soup

    soup = BeautifulSoup(txt, "lxml")
    final_url = resp.url
    canonical = ""
    link_canon = soup.select_one('link[rel="canonical"]')
    if link_canon and link_canon.get("href"):
        href = link_canon["href"].strip()
        if href.startswith(("http://", "https://")):
            canonical = href
    best_url = canonical or final_url
    return best_url, soup

def enrich_from_ldjson(soup: BeautifulSoup, data: dict):
    for sc in soup.find_all("script", type=lambda v: v and "ld+json" in v):
        try:
            payload = json.loads(sc.string or "{}")
        except Exception:
            continue
        objs = payload if isinstance(payload, list) else [payload]
        for obj in objs:
            if not isinstance(obj, dict):
                continue
            offer = obj.get("offers") or obj.get("offer")
            if isinstance(offer, dict):
                price = offer.get("price") or offer.get("priceSpecification", {}).get("price")
                if price and not data.get("price"):
                    data["price"] = str(price)
            ps = obj.get("priceSpecification") or (offer.get("priceSpecification") if isinstance(offer, dict) else {})
            if isinstance(ps, dict):
                unit_price = ps.get("price")
                unit_text = (ps.get("unitText") or "").lower()
                if unit_price and ("m2" in unit_text or "m²" in unit_text) and not data.get("price_per_m2"):
                    data["price_per_m2"] = str(unit_price)
            size = obj.get("floorSize") or obj.get("size")
            if isinstance(size, dict):
                val = size.get("value")
                if val and not data.get("m2"):
                    data["m2"] = f"{val}"
            floor = obj.get("floorLevel") or obj.get("floorNumber")
            if floor and not data.get("floor"):
                data["floor"] = str(floor)
            avail = (obj.get("availability") or "").lower()
            if avail and not data.get("status"):
                data["status"] = avail.rsplit("/", 1)[-1]

# --------- Pomocnicze: wybór właściwej ceny/ppm ----------
def _pln_to_float(txt: str) -> float:
    """'13 350 zł/m²' -> 13350.0  |  '1 003 871 zł' -> 1003871.0"""
    if not txt:
        return float("inf")
    s = str(txt).lower().replace("\xa0", " ")
    s = re.sub(r"[^0-9,.\s-]", "", s)
    s = s.replace(" ", "")
    if "," in s and "." in s:
        s = s.replace(".", "")
    s = s.replace(",", ".")
    try:
        return float(re.search(r"-?\d+(?:\.\d+)?", s).group())
    except Exception:
        return float("inf")

def _best_price_from_container(soup: BeautifulSoup, container_sel: str, unit_suffix: str) -> str:
    """
    Z kontenera (np. .m-FlatCard__info-priceLeft/Right albo .apartment__price) wybierz:
    - jeśli jest element z klasą .red-color -> jego wartość
    - w przeciwnym razie najmniejszą znalezioną kwotę
    Zwraca łańcuch z dopiętą jednostką: 'zł/m²' lub 'zł'.
    """
    box = soup.select_one(container_sel)
    if not box:
        return ""

    # 1) Preferuj czerwone (promocyjne)
    red = box.select_one(".red-color")
    if red:
        txt = re.sub(r"\s+", " ", red.get_text(" ", strip=True))
        if re.search(r"zł|pln", txt, flags=re.I):
            return txt
        val = _pln_to_float(txt)
        return f"{format(int(val), ',').replace(',', ' ')} {unit_suffix}" if val != float("inf") else ""

    # 2) Inaczej: zbierz wszystkie kwoty i wybierz najmniejszą
    amounts = []
    for t in box.find_all(string=True):
        m = re.findall(r"([\d\s.,]+)\s*(?:zł|pln)", t, flags=re.I)
        for g in m:
            amounts.append(g)
    if not amounts:
        txt = box.get_text(" ", strip=True)
        m = re.findall(r"([\d\s.,]+)", txt)
        for g in m:
            if re.search(r"\d", g):
                amounts.append(g)
    if not amounts:
        return ""

    vals = [(a, _pln_to_float(a)) for a in amounts]
    vals = [v for v in vals if v[1] != float("inf")]
    if not vals:
        return ""
    best = min(vals, key=lambda x: x[1])[1]
    return f"{format(int(round(best)), ',').replace(',', ' ')} {unit_suffix}"

# ------------------- Parser: DOMYŚLNY (np. ronson.pl) -------------------
def parse_flat_default(best_url: str, soup: BeautifulSoup) -> dict:
    status        = norm_text(soup, "dl.is-status dd")
    m2            = norm_text(soup, "dl.is-size dd")
    floor         = norm_text(soup, "dl.is-floor dd")
    price         = norm_text(soup, "dl.is-price dd span")
    price_per_m2  = norm_text(soup, "dl.is-price dd small")
    completion    = norm_text(soup, "dl.is-completion dd")

    if not any([status, m2, floor, price, price_per_m2, completion]):
        for box in soup.select("dl"):
            dt = box.select_one("dt"); dd = box.select_one("dd")
            if not dt or not dd:
                continue
            key = re.sub(r"\s+", " ", dt.get_text(" ", strip=True)).lower()
            val = re.sub(r"\s+", " ", dd.get_text(" ", strip=True))
            if "status" in key:
                status = status or val
            elif any(k in key for k in ["metraż", "powierzch", "m2", "m²"]):
                m2 = m2 or val
            elif "piętro" in key or "pietro" in key:
                floor = floor or val
            elif "cena" in key and "m" in key:
                price_per_m2 = price_per_m2 or val
            elif "cena" in key:
                price = price or val
            elif "termin" in key or "realizac" in key:
                completion = completion or val

    return {
        "status": status, "m2": m2, "floor": floor,
        "price": price, "price_per_m2": price_per_m2, "completion": completion
    }

# ------------------- Parser: DOM DEVELOPMENT (domd.pl) -------------------
def parse_flat_domd(best_url: str, soup: BeautifulSoup) -> dict:
    """
    DOM Development:
      - .m-FlatCard__info-details  -> 'm2 • pokoje • piętro'
      - .m-FlatCard__info-priceLeft  -> cena/m² (czerwone = aktualne; inaczej najmniejsza)
      - .m-FlatCard__info-priceRight -> cena całkowita (jw.)
    """
    details_html = soup.select_one(".m-FlatCard__info-details")
    details = re.sub(r"\s+", " ", details_html.get_text(" ", strip=True)) if details_html else ""

    m2 = ""
    floor = ""
    if details:
        m2m = re.search(r"(\d+(?:[.,]\d+)?)\s*m[²2]", details, flags=re.I)
        if m2m:
            m2 = m2m.group(1).replace(",", ".")
        fm = re.search(r"pi[eę]tro\s+(\d+)|parter", details, flags=re.I)
        if fm:
            floor = fm.group(1) if fm.group(1) else "0"

    price_per_m2 = _best_price_from_container(soup, ".m-FlatCard__info-priceLeft", "zł/m²")
    price        = _best_price_from_container(soup, ".m-FlatCard__info-priceRight", "zł")

    status = ""  # DOMD zwykle nie podaje badge — zostaw puste

    return {
        "status": status, "m2": m2, "floor": floor,
        "price": price, "price_per_m2": price_per_m2, "completion": ""
    }

# ------------------- Parser: ATAL (atal.pl) -------------------
def parse_flat_atal(best_url: str, soup: BeautifulSoup) -> dict:
    """
    Obsługa 3 wariantów:
      A) .flat-detail-value / .price-detail-value
      B) .apartment__price__item__label/value + .apartment__data__parameters__item (label → value)
      C) kafelki: .apartmentTile__*  (fallback)
    """
    def clean_txt(x: str) -> str:
        return re.sub(r"\s+", " ", (x or "").replace("\xa0", " ")).strip()

    status = ""
    m2 = ""
    floor = ""
    price = ""
    price_per_m2 = ""
    completion = ""

    # ---------- B) nowy układ "apartment__*" ----------
    price_items = soup.select(".apartment__price__item")
    if price_items:
        label_map = {}
        for blk in price_items:
            lab = blk.select_one(".apartment__price__item__label")
            val = blk.select_one(".apartment__price__item__value")
            if not lab or not val:
                continue
            ltxt = clean_txt(lab.get_text(" ", strip=True)).lower()
            vtxt = clean_txt(val.get_text(" ", strip=True))
            inner = blk.select_one(".apartment__price__item__value__price")
            if inner:
                vtxt = clean_txt(inner.get_text(" ", strip=True))
            vtxt = vtxt.replace("  ", " ").strip()
            label_map[ltxt] = vtxt

        # preferuj „cena mieszkania brutto”, jeśli brak – „cena całkowita brutto”
        for pref in ("cena mieszkania brutto", "cena całkowita brutto"):
            for k, v in label_map.items():
                if pref in k:
                    price = v
                    break
            if price:
                break

        # cena za m²
        for k, v in label_map.items():
            if "cena brutto za m" in k:
                price_per_m2 = v
                break

    params = soup.select(".apartment__data__parameters__item")
    if params:
        for it in params:
            lab = it.select_one(".apartment__data__parameters__item__label")
            val = it.select_one(".apartment__data__parameters__item__value")
            if not lab or not val:
                continue
            ltxt = clean_txt(lab.get_text(" ", strip=True)).lower()
            vtxt = clean_txt(val.get_text(" ", strip=True))
            if ltxt == "status":
                status = vtxt
            elif "powierzchnia" in ltxt and not m2:
                m = re.search(r"(\d+(?:[.,]\d+)?)\s*m(?:\^?2|[²2])", vtxt, flags=re.I)
                if m:
                    m2 = m.group(1).replace(",", ".")
            elif "kondygnacja" in ltxt and not floor:
                m = re.search(r"\d+", vtxt)
                floor = m.group(0) if m else ("0" if "parter" in vtxt.lower() else "")

    # ---------- A) starszy układ "flat-detail-value" ----------
    if not any([status, m2, price, price_per_m2]):
        detail_vals = [clean_txt(el.get_text(" ", strip=True)) for el in soup.select(".flat-detail-value")]
        price_vals  = [clean_txt(el.get_text(" ", strip=True)) for el in soup.select(".price-detail-value")]

        # status
        for txt in detail_vals:
            low = txt.lower()
            if any(k in low for k in ("wolne", "rezerw", "sprzed")):
                status = status or txt
                break

        # metraż
        for txt in detail_vals:
            m = re.search(r"(\d+(?:[.,]\d+)?)\s*m(?:\^?2|[²2])", txt, flags=re.I)
            if m:
                m2 = m2 or m.group(1).replace(",", ".")
                break

        # ceny
        for txt in price_vals:
            if re.search(r"m(?:\^?2|[²2])", txt, flags=re.I):
                price_per_m2 = price_per_m2 or txt
            elif re.search(r"(zł|pln)", txt, flags=re.I):
                if not re.search(r"m(?:\^?2|[²2])", txt, flags=re.I):
                    price = price or txt

    # ---------- C) fallback z kafelków "apartmentTile__*" ----------
    if not any([m2, floor, price, price_per_m2, status]):
        el = soup.select_one(".apartmentTile__price__sqm")
        if el:
            price_per_m2 = clean_txt(el.get_text(" ", strip=True))
        el = soup.select_one(".apartmentTile__price__value")
        if el:
            price = clean_txt(el.get_text(" ", strip=True))
        # metraż / piętro
        for row in soup.select(".apartmentTile__data__item"):
            lab_el = row.select_one(".apartmentTile__data__item__label")
            val_el = row.select_one(".apartmentTile__data__item__value")
            lab = clean_txt(lab_el.get_text(" ", strip=True)) if lab_el else ""
            val = clean_txt(val_el.get_text(" ", strip=True)) if val_el else ""
            if not lab or not val:
                continue
            low = lab.lower()
            if "metraż" in low or "metraz" in low:
                m = re.search(r"(\d+(?:[.,]\d+)?)", val)
                if m:
                    m2 = m.group(1).replace(",", ".")
            elif "piętro" in low or "pietro" in low:
                m = re.search(r"\d+", val)
                if m:
                    floor = m.group(0)
        el = soup.select_one(".apartmentTile__basicData__item__badge")
        if el:
            status = clean_txt(el.get_text(" ", strip=True))

    # Fallbacki cenowe
    if not price:
        price = (_best_price_from_container(soup, ".apartment__price", "zł")
                 or _best_price_from_container(soup, ".price-detail-value", "zł")
                 or price)
    if not price_per_m2:
        cand = soup.find(string=re.compile(r"(pln|zł)\s*/?\s*m(?:\^?2|[²2])", re.I))
        if cand:
            price_per_m2 = clean_txt(str(cand))

    return {
        "status": status,
        "m2": m2,
        "floor": floor,
        "price": price,
        "price_per_m2": price_per_m2,
        "completion": completion,
    }

# Router parserów per-domena
PARSERS_BY_DOMAIN = {
    "domd.pl": parse_flat_domd,
    "www.domd.pl": parse_flat_domd,
    "atal.pl": parse_flat_atal,
    "www.atal.pl": parse_flat_atal,
    # domyślne: parse_flat_default
}

def select_parser_for(url: str):
    host = urlparse(url).netloc.lower()
    if host.endswith("domd.pl"):
        return parse_flat_domd
    return PARSERS_BY_DOMAIN.get(host, parse_flat_default)

def parse_apartment_page(ap_url: str, project_name_guess: str, developer: str, require_id: bool):
    best_url, soup = resolve_best_url(ap_url)

    # odrzuć kanoniczne "bez-lokalizacji"
    if "bez-lokalizacji" in urlparse(best_url).path.lower():
        return None

    # odrzuć nie-PL
    if not is_polish_page(soup):
        return None

    # Ustal ID:
    pu_best = urlparse(best_url)
    seg_best = pu_best.path.strip("/").split("/")
    flat_id = seg_best[-1] if seg_best else best_url

    # domd.pl: ID w query ?id=
    if APT_PATH_MIESZKANIE.search(pu_best.path):
        q = parse_qs(pu_best.query)
        qid = (q.get("id") or [""])[0]
        if qid and ID_QUERY_VAL.match(qid) and "+" not in qid and " " not in qid and "." not in qid and len(qid) <= 64:
            flat_id = qid

    # fallback do ap_url, jeśli nadal niesensowne
    if not (ID_SEGMENT.match(flat_id) or ID_QUERY_VAL.match(flat_id)):
        pu_in = urlparse(ap_url)
        if APT_PATH_MIESZKANIE.search(pu_in.path):
            qin = parse_qs(pu_in.query)
            qid_in = (qin.get("id") or [""])[0]
            if qid_in and ID_QUERY_VAL.match(qid_in) and "+" not in qid_in and " " not in qid_in and "." not in qid_in and len(qid_in) <= 64:
                flat_id = qid_in
        else:
            seg_in = pu_in.path.strip("/").split("/")
            if seg_in:
                last_in = seg_in[-1]
                if ID_SEGMENT.match(last_in):
                    flat_id = last_in

    if require_id and not (ID_SEGMENT.match(flat_id) or ID_QUERY_VAL.match(flat_id)):
        # brak sensownego ID — traktuj jak brak danych
        return {"status": "", "m2": "", "price": ""}

    # wybór parsera per-domena
    parser = select_parser_for(best_url)
    fields = parser(best_url, soup)

    # 🔒 Dodatkowy bezpiecznik dla DOMD: brak typowych danych -> nie-mieszkanie
    if parser is parse_flat_domd:
        if not any([fields.get("m2"), fields.get("price"), fields.get("price_per_m2")]):
            return None

    # status „Dostępne” tylko jeśli faktycznie mamy jakieś dane mieszkania
    f_status = (fields.get("status","") or "").strip()
    has_any_core = any([fields.get("m2"), fields.get("price"), fields.get("price_per_m2"), fields.get("floor")])
    status_final = f_status if f_status else ("Dostępne" if has_any_core else "")

    data = {
        "id": flat_id or best_url,
        "status": status_final,
        "m2": fields.get("m2",""),
        "floor": fields.get("floor",""),
        "price": fields.get("price",""),
        "price_per_m2": fields.get("price_per_m2",""),
        "completion": fields.get("completion",""),
        "url": best_url,
        "project_url": "",
        "project_name": "",
        "developer": developer,  # przypisujemy do domeny startowej (np. atal.pl), nawet gdy host z AUTO-WHITELIST
        "timestamp": datetime.now().isoformat()
    }
    # LD+JSON może jeszcze coś dopisać
    enrich_from_ldjson(soup, data)

    # projekt ze ścieżki (jeśli dostępny)
    proj = extract_project_from_url(best_url)
    if not proj:
        proj = normalize_project_slug(project_name_guess or "")
    data["project_name"] = proj or ""

    return data

# ------------------- Porównanie i zapis -------------------
def compare_and_log(db_path: str, new_data: dict):
    last = get_last_reading(db_path, new_data["id"])
    if not last:
        print(f"📌 {new_data['url']}: pierwszy zapis.")
        save_reading(db_path, new_data)
        return

    last_map = {
        "status":       last[1],
        "m2":           last[2],
        "floor":        last[3],
        "price":        last[4],
        "price_per_m2": last[5],
        "completion":   last[6],
    }

    changed = False
    for f in FIELDS:
        old = (last_map.get(f, "") or "").strip()
        new = (new_data.get(f, "") or "").strip()
        if old != new:
            changed = True
            print(f"🔔 {new_data['url']} — {f}: {old} → {new}")
            save_change(db_path, new_data["id"], new_data["url"], f, old, new)

    if not changed:
        print(f"— {new_data['url']}: brak zmian.")

    save_reading(db_path, new_data)

# ------------------- CLI -------------------
def parse_args():
    ap = argparse.ArgumentParser(description="Crawler inwestycji/mieszkań od strony głównej dewelopera.")
    ap.add_argument("--start", required=True, help="Strona główna (np. https://ronson.pl/ albo https://www.domd.pl/)")
    ap.add_argument("--domain", help="Domena; domyślnie wyciągana z --start")
    ap.add_argument("--db", default=DEFAULT_DB, help=f"Ścieżka do SQLite (domyślnie {DEFAULT_DB})")
    ap.add_argument("--max-pages", type=int, default=400, help="Limit stron BFS (0 = pomiń BFS)")
    ap.add_argument("--max-depth", type=int, default=4, help="Maksymalna głębokość BFS")
    ap.add_argument("--delay", type=float, default=0.35, help="Opóźnienie (sek) między żądaniami")
    ap.add_argument("--prefer-sitemap", action="store_true", help="Najpierw spróbuj zebrać URL-e z sitemap.xml")
    ap.add_argument("--sitemap-only", action="store_true", help="Przetwarzaj tylko URL-e z sitemap (bez BFS)")
    ap.add_argument("--sitemap-max", type=int, default=0, help="Maksymalna liczba URL-i z sitemap (0 = bez limitu)")
    ap.add_argument("--allow-paths", default="inwest,oferta,mieszkan,apartamenty-i-lokale", help="CSV fragmentów ścieżek do wpuszczenia w BFS")
    ap.add_argument("--deny-paths", default="blog,aktualnosci,news,kariera,praca,regulamin,polityka-prywatnosci,bez-lokalizacji,/en/", help="CSV fragmentów ścieżek do pominięcia w BFS")
    ap.add_argument("--require-id", action="store_true", help="Wymaga poprawnego ID (segment URL lub query id)")
    return ap.parse_args()

# ------------------- MAIN -------------------
def main():
    args = parse_args()
    start = args.start if args.start.endswith("/") else args.start + "/"
    domain = args.domain or urlparse(start).netloc
    db_path = args.db

    ensure_schema(db_path)
    developer = domain  # przypisujemy wszystko do domeny „root” tego przebiegu

    print(f"▶ Start: {start} (domain={domain})")
    print("⏳ Zbieram URL-e…")

    projects = set()
    flats = set()

    stats = {
        "found_flats": 0,
        "after_dedupe": 0,
        "processed": 0,
        "skipped_no_data": 0,
        "skipped_non_pl_page": 0,
        "skipped_no_id": 0,
        "errors": 0,
    }

    # przygotuj allow/deny JEDEN raz
    allow_paths = [p.strip().lower() for p in (args.allow_paths or "").split(",") if p.strip()]
    deny_paths  = [p.strip().lower() for p in (args.deny_paths  or "").split(",") if p.strip()]

    # 1) sitemap
    if args.prefer_sitemap or args.sitemap_only:
        try:
            sm_urls = extract_from_sitemap(
                start, domain,
                allow_paths=allow_paths,
                deny_paths=deny_paths,
                sitemap_max=args.sitemap_max
            )
            for u in sm_urls:
                if is_apartment_link(u, require_id=args.require_id):
                    flats.add(u); stats["found_flats"] += 1
                elif is_project_link(u):
                    projects.add(u)
        except Exception as e:
            print("ℹ️ Błąd sitemap – kontynuuję bez niej.", e)

    # 2) seed z homepage
    if not args.sitemap_only:
        try:
            r = SESSION.get(start, timeout=(5, 25), allow_redirects=True)
            r.raise_for_status()
            home = BeautifulSoup(r.text, "lxml")
            for a in home.find_all("a", href=True):
                nxt = normalize_url(urljoin(start, a["href"].strip()))
                if not is_polish_url(nxt, domain):
                    maybe_auto_allow(nxt, domain, [], [])
                    if not is_polish_url(nxt, domain):
                        continue
                if is_apartment_link(nxt, require_id=args.require_id):
                    flats.add(nxt); stats["found_flats"] += 1
                elif is_project_link(nxt, a.get_text(" ", strip=True)):
                    projects.add(nxt)
            # ... i data-link z homepage (np. kafle)
            for el in home.select("[data-link]"):
                dl = (el.get("data-link") or "").strip()
                if not dl:
                    continue
                nxt = normalize_url(urljoin(start, dl))
                if not is_polish_url(nxt, domain):
                    maybe_auto_allow(nxt, domain, [], [])
                    if not is_polish_url(nxt, domain):
                        continue
                if is_apartment_link(nxt, require_id=args.require_id):
                    flats.add(nxt); stats["found_flats"] += 1
                elif is_project_link(nxt):
                    projects.add(nxt)
        except Exception:
            pass

    # 3) BFS
    if not args.sitemap_only and (args.max_pages > 0):
        for url, soup in crawl(start, domain, args.max_pages, args.delay,
                               allow_paths=allow_paths, deny_paths=deny_paths, max_depth=args.max_depth):
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                nxt = normalize_url(urljoin(url, href))
                if not is_polish_url(nxt, domain):
                    maybe_auto_allow(nxt, domain, allow_paths, deny_paths)
                    if not is_polish_url(nxt, domain):
                        continue
                text = a.get_text(" ", strip=True)
                if not _url_passes_paths(nxt, allow_paths, deny_paths):
                    continue
                if is_apartment_link(nxt, require_id=args.require_id):
                    flats.add(nxt); stats["found_flats"] += 1
                elif is_project_link(nxt, text):
                    projects.add(nxt)
            # również data-link w BFS
            for el in soup.select("[data-link]"):
                dl = (el.get("data-link") or "").strip()
                if not dl:
                    continue
                nxt = normalize_url(urljoin(url, dl))
                if not is_polish_url(nxt, domain):
                    maybe_auto_allow(nxt, domain, allow_paths, deny_paths)
                    if not is_polish_url(nxt, domain):
                        continue
                if not _url_passes_paths(nxt, allow_paths, deny_paths):
                    continue
                if is_apartment_link(nxt, require_id=args.require_id):
                    flats.add(nxt); stats["found_flats"] += 1
                elif is_project_link(nxt):
                    projects.add(nxt)

    stats["after_dedupe"] = len(flats)
    print(f"🏗 Znalezione inwestycje: {len(projects)}  |  mieszkania (po dedupe): {len(flats)}")
    if _dynamic_allowed_hosts:
        print(f"🔓 AUTO-WHITELIST (dynamiczne hosty): {', '.join(sorted(_dynamic_allowed_hosts))}")

    # 4) Pobieranie i zapis mieszkań
    processed = 0
    for ap_url in sorted(flats):
        try:
            guess_proj = extract_project_from_url(ap_url)
            data = parse_apartment_page(ap_url, guess_proj, developer, require_id=args.require_id)

            if data is None:
                stats["skipped_non_pl_page"] += 1
                continue

            if not any([data.get("status"), data.get("m2"), data.get("price")]):
                # czy to kwestia ID?
                pu = urlparse(ap_url)
                if args.require_id and not looks_like_flat_with_id(pu.path, pu.query):
                    stats["skipped_no_id"] += 1
                else:
                    stats["skipped_no_data"] += 1
                continue

            compare_and_log(db_path, data)
            processed += 1
            stats["processed"] = processed
            if processed % 100 == 0:
                print(f"…przetworzono {processed} mieszkań")

        except requests.HTTPError as e:
            code = getattr(e.response, "status_code", None)
            if code not in (404, 410):
                print(f"⚠️ HTTP błąd {ap_url}: {e}")
        except Exception as e:
            stats["errors"] += 1
            print(f"⚠️ Inny błąd {ap_url}: {e}")

        if args.delay:
            time.sleep(args.delay)

    print(f"✅ Zakończono. Przetworzono mieszkań: {processed}")
    print(
        f"ℹ️ Statystyki: znalezione={stats['found_flats']}, "
        f"po_dedupe={stats['after_dedupe']}, zapisane={stats['processed']}, "
        f"brak_danych={stats['skipped_no_data']}, brak_ID={stats['skipped_no_id']}, "
        f"nie_PL_strona={stats['skipped_non_pl_page']}, błędy={stats['errors']}"
    )

if __name__ == "__main__":
    main()
