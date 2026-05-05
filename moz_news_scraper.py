#!/usr/bin/env python3
"""
Mozambique News Scraper v5
Scrapes RSS feeds, deduplicates via SQLite, exports Parquet, and optionally
uploads to Google Cloud Storage.

INSTALL:
    pip install requests feedparser colorama pyarrow google-cloud-storage

USAGE:
    # Single run — scrape new articles, save Parquet locally
    python moz_news_scraper.py

    # Poll every 10 minutes, 6 times (covers 1 hour of a cron slot)
    python moz_news_scraper.py --poll --poll-interval 600 --poll-rounds 6

    # Upload each Parquet file to GCS after scraping
    python moz_news_scraper.py --upload --gcs-bucket my-bucket

    # Typical GitHub Actions invocation (key from GCS_SA_KEY secret)
    python moz_news_scraper.py \\
        --poll --poll-interval 600 --poll-rounds 6 \\
        --upload --gcs-bucket my-bucket --gcs-prefix news/mozambique \\
        --gcs-keep-local

    # Filters still work
    python moz_news_scraper.py --province "Cabo Delgado" --filter security
"""

import argparse
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path

try:
    import feedparser
    import pyarrow as pa
    import pyarrow.parquet as pq
    import requests
    from colorama import Fore, Style, init as colorama_init
    colorama_init(autoreset=True)
except ImportError:
    print("Missing dependencies. Install with:")
    print("  pip install requests feedparser colorama pyarrow google-cloud-storage")
    sys.exit(1)


# ─────────────────────────────────────────────────────────────────────────────
# News sources
# ─────────────────────────────────────────────────────────────────────────────

SOURCES = {
    "opais": {
        "name": "O País", "lang": "PT",
        "rss": "https://opais.co.mz/feed/",
        "url": "https://opais.co.mz",
        "note": "Main independent daily. Politics, economy, society.",
    },
    "noticias": {
        "name": "Jornal Notícias", "lang": "PT",
        "rss": "https://www.jornalnoticias.co.mz/feed/",
        "url": "https://jornalnoticias.co.mz",
        "note": "State-owned flagship daily.",
    },
    "rm": {
        "name": "Rádio Moçambique", "lang": "PT",
        "rss": "https://www.rm.co.mz/feed/",
        "url": "https://rm.co.mz",
        "note": "Public broadcaster. Highest article count.",
    },
    "verdade": {
        "name": "A Verdade", "lang": "PT",
        "rss": "https://www.verdade.co.mz/feed/",
        "url": "https://verdade.co.mz",
        "note": "Independent. Politics and accountability.",
    },
    "domingo": {
        "name": "Jornal Domingo", "lang": "PT",
        "rss": "https://www.jornaldomingo.co.mz/feed/",
        "url": "https://jornaldomingo.co.mz",
        "note": "National daily. Society, culture, economy.",
    },
    "carta": {
        "name": "Carta de Moçambique", "lang": "PT",
        "rss": "https://cartamz.com/feed/",
        "url": "https://cartamz.com",
        "note": "Investigative. Politics, crime, economy.",
    },
    "club": {
        "name": "Club of Mozambique", "lang": "EN",
        "rss": "https://clubofmozambique.com/feed/",
        "url": "https://clubofmozambique.com",
        "note": "English daily digest. Business, politics.",
    },
    "zitamar": {
        "name": "Zitamar News", "lang": "EN",
        "rss": "https://zitamar.com/feed/",
        "url": "https://zitamar.com",
        "note": "Energy, security, economy.",
    },
    "allafrica": {
        "name": "AllAfrica — Mozambique", "lang": "EN",
        "rss": "https://allafrica.com/tools/headlines/rdf/mozambique/headlines.rdf",
        "url": "https://allafrica.com/mozambique/",
        "note": "Aggregates many African sources.",
    },
    # ── Uncomment if running from a Mozambican IP / VPN ──────────────────────
    # "savana":   {"name": "Savana",             "lang": "PT", "rss": "https://savanainformacao.co.mz/feed/",    "url": "https://savanainformacao.co.mz"},
    # "canal":    {"name": "Canal de Moçambique", "lang": "PT", "rss": "https://canaldemocambique.co.mz/feed/",  "url": "https://canaldemocambique.co.mz"},
    # "aim":      {"name": "AIM",                "lang": "PT", "rss": "https://www.aim.org.mz/feed/",           "url": "https://aim.org.mz"},
    # "tvm":      {"name": "TVM",                "lang": "PT", "rss": "https://tvm.co.mz/feed/",                "url": "https://tvm.co.mz"},
    # "folha":    {"name": "Folha de Maputo",     "lang": "PT", "rss": "https://folhademaputo.co.mz/feed/",     "url": "https://folhademaputo.co.mz"},
    # "mediafax": {"name": "Mediafax",            "lang": "PT", "rss": "https://www.mediafax.co.mz/feed/",      "url": "https://mediafax.co.mz"},
}


# ─────────────────────────────────────────────────────────────────────────────
# SQLite deduplication
# ─────────────────────────────────────────────────────────────────────────────

DEFAULT_DB = Path(os.environ.get("SCRAPER_DB", "scraper_seen.db"))


def init_db(db_path: Path) -> sqlite3.Connection:
    """Open (or create) the SQLite dedup database and return a connection."""
    conn = sqlite3.connect(str(db_path))
    conn.execute("""
        CREATE TABLE IF NOT EXISTS seen_articles (
            guid        TEXT PRIMARY KEY,
            source_id   TEXT NOT NULL,
            scraped_at  TEXT NOT NULL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source ON seen_articles(source_id)")
    conn.commit()
    return conn


def is_new(conn: sqlite3.Connection, guid: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM seen_articles WHERE guid = ?", (guid,)
    ).fetchone() is None


def mark_seen(conn: sqlite3.Connection, guid: str, source_id: str) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO seen_articles (guid, source_id, scraped_at) VALUES (?,?,?)",
        (guid, source_id, datetime.utcnow().isoformat()),
    )
    conn.commit()


def make_guid(entry, source_id: str) -> str:
    """
    Derive a stable unique ID for an RSS entry.
    Priority: entry.id → entry.link → md5(source_id + title).
    """
    raw = getattr(entry, "id", None) or getattr(entry, "link", None)
    if raw:
        return raw.strip()
    import hashlib
    title = getattr(entry, "title", "")
    return f"{source_id}:{hashlib.md5((source_id + title).encode()).hexdigest()}"


# ─────────────────────────────────────────────────────────────────────────────
# Province detection
# ─────────────────────────────────────────────────────────────────────────────

PROVINCE_KEYWORDS: list[tuple[str, list[str]]] = [
    ("Cabo Delgado", [
        "cabo delgado", "pemba", "mocímboa", "mocimboa", "mueda", "montepuez",
        "macomia", "quissanga", "ibo", "chiure", "muidumbe", "nangade",
        "palma", "namuno", "ancuabe", "balama", "metuge", "insurgênci",
        "insurgenci", "al-shabaab", "al shabaab", "rwand",
    ]),
    ("Niassa", [
        "niassa", "lichinga", "cuamba", "mandimba", "lago niassa", "lago malawi",
        "lago nyasa", "metangula", "sanga", "marrupa", "mecula", "muembe",
        "ngauma", "mavago",
    ]),
    ("Nampula", [
        "nampula", "nacala", "angoche", "ilha de moçambique", "ilha de mocambique",
        "monapo", "ribáuè", "ribaue", "meconta", "moma", "murrupula",
        "memba", "mossuril", "mogincual", "eráti", "erati",
    ]),
    ("Zambézia", [
        "zambézia", "zambezia", "quelimane", "mocuba", "guruè", "gurue",
        "ile", "milange", "lugela", "maganja", "namacurra", "nicoadala",
        "pebane", "mopeia", "inhassunge",
    ]),
    ("Tete", [
        "tete", "moatize", "changara", "cahora bassa", "cahora-bassa",
        "zumbo", "angónia", "angonia", "chiuta", "macanga", "mágoè", "magoe",
        "mutarara", "chifunde",
    ]),
    ("Manica", [
        "manica", "chimoio", "gondola", "sussundenga",
        "mossurize", "báruè", "barue", "macossa", "tambara",
    ]),
    ("Sofala", [
        "sofala", "beira", "gorongosa", "dondo", "nhamatanda", "chibabava",
        "buzi", "caia", "cheringoma", "marínguè", "machanga", "muanza", "chemba",
    ]),
    ("Inhambane", [
        "inhambane", "maxixe", "vilankulo", "vilanculos", "tofo", "massinga",
        "morrumbene", "homoíne", "homoine", "jangamo", "inharrime",
        "funhalouro", "mabote", "panda", "govuro", "zavala",
    ]),
    ("Gaza", [
        "gaza", "xai-xai", "xaixai", "chokwè", "chokwe", "manjacaze",
        "chibuto", "guijá", "guija", "chicualacuala", "mapai", "massangena",
        "mabalane", "bilene", "limpopo",
    ]),
    ("Maputo Província", [
        "maputo província", "maputo provincia", "manhiça", "manhica",
        "marracuene", "moamba", "namaacha", "boane", "magude",
    ]),
    ("Maputo Cidade", [
        "cidade de maputo", "sommerschield", "polana", "malhangalene",
        "maxaquene", "xipamanine", "hulene", "katembe", "catembe", "matola",
    ]),
]

NATIONAL_KEYWORDS = [
    "moçambique", "mocambique", "mozambique", "nacional", "governo",
    "parlamento", "assembleia", "república", "republica",
]


def detect_province(title: str, description: str) -> str:
    text = (title + " " + (description or "")).lower()
    matched = [prov for prov, kws in PROVINCE_KEYWORDS if any(kw in text for kw in kws)]
    if len(matched) == 1:
        return matched[0]
    if len(matched) > 1:
        return " | ".join(matched)
    if any(kw in text for kw in NATIONAL_KEYWORDS):
        return "Nacional"
    return "Desconhecido"


# ─────────────────────────────────────────────────────────────────────────────
# Category, sentiment, keywords
# ─────────────────────────────────────────────────────────────────────────────

CATEGORIES = {
    "politics":       ["governo", "política", "eleição", "eleições", "ministro", "parlamento", "presidente", "partido", "lei", "decreto", "frelimo", "renamo", "mdm", "government", "election", "minister", "parliament", "president", "party", "political", "vote", "assembleia"],
    "economy":        ["economia", "negócio", "investimento", "petróleo", "gás", "banco", "empresa", "mercado", "preço", "imposto", "pib", "business", "investment", "economy", "gas", "oil", "bank", "market", "tax", "gdp", "inflation", "trade", "metical"],
    "security":       ["segurança", "ataque", "conflito", "cabo delgado", "insurgência", "militar", "polícia", "crime", "violência", "terrorismo", "mortos", "attack", "conflict", "security", "insurgency", "military", "police", "violence", "terrorism", "killed"],
    "society":        ["saúde", "educação", "social", "família", "mulher", "criança", "hospital", "escola", "comunidade", "direitos", "pobreza", "health", "education", "community", "women", "children", "rights", "humanitarian", "aid", "poverty"],
    "sport":          ["futebol", "desporto", "jogo", "campeonato", "liga", "atleta", "football", "sport", "match", "league", "championship", "golo", "equipa", "seleção"],
    "environment":    ["ambiente", "clima", "natureza", "floresta", "pesca", "environment", "climate", "nature", "forest", "conservation", "wildlife", "cyclone", "flood", "drought", "ciclone", "cheias", "seca"],
    "infrastructure": ["estrada", "ponte", "energia", "electricidade", "água", "saneamento", "construção", "infrastructure", "road", "bridge", "energy", "electricity", "water", "construction", "porto", "aeroporto", "airport"],
}

POSITIVE_WORDS = ["crescimento", "desenvolvimento", "melhoria", "progresso", "sucesso", "aprovado", "inaugurado", "lançado", "investimento", "acordo", "parceria", "recuperação", "paz", "estabilidade", "vitória", "growth", "development", "improvement", "success", "approved", "launched", "investment", "agreement", "partnership", "recovery", "peace", "stability", "victory", "award", "signed"]
NEGATIVE_WORDS = ["morte", "mortes", "mortos", "ataque", "violência", "crise", "colapso", "tragédia", "acidente", "desastre", "corrupção", "fraude", "condenado", "preso", "detido", "conflito", "guerra", "terror", "fome", "seca", "death", "deaths", "killed", "attack", "violence", "crisis", "collapse", "tragedy", "accident", "disaster", "corruption", "fraud", "convicted", "arrested", "conflict", "war", "terror", "hunger", "drought", "flood", "ciclone", "cheias"]

STOPWORDS = {"de","da","do","das","dos","em","no","na","nos","nas","e","a","o","os","as","um","uma","para","com","por","que","se","ao","aos","às","pela","pelo","mais","mas","ou","também","já","foi","são","está","ser","ter","sobre","the","an","in","of","to","and","for","on","is","at","by","with","from","that","this","are","was","has","have","will","be","as","it","its","not","but","or","he","she","they","we","his","her","their","after","says","said","após","segundo","durante","entre","novo","nova","dois","três","governo","moçambique","mozambique","nacional"}


def categorize(title, desc):
    text = (title + " " + (desc or "")).lower()
    for cat, kws in CATEGORIES.items():
        if any(kw in text for kw in kws):
            return cat
    return "general"


def detect_sentiment(title, desc):
    text = (title + " " + (desc or "")).lower()
    pos = sum(1 for w in POSITIVE_WORDS if w in text)
    neg = sum(1 for w in NEGATIVE_WORDS if w in text)
    if pos > neg:           return "positive"
    if neg > pos:           return "negative"
    if pos == neg == 0:     return "neutral"
    return "mixed"


def extract_keywords(title, desc, max_kw=6):
    text = title + " " + (desc or "")[:200]
    tokens = re.findall(r"\b[A-ZÁÉÍÓÚÂÊÎÔÛÃÕÀÈÌÒÙÇ][a-záéíóúâêîôûãõàèìòùç]{2,}\b", text)
    tokens += [w for w in re.findall(r"\b[a-záéíóúâêîôûãõ]{6,}\b", text.lower()) if w not in STOPWORDS]
    seen: set[str] = set()
    unique = []
    for t in tokens:
        if t.lower() not in seen and t.lower() not in STOPWORDS:
            seen.add(t.lower())
            unique.append(t)
    return ", ".join(unique[:max_kw])


# ─────────────────────────────────────────────────────────────────────────────
# Fetching
# ─────────────────────────────────────────────────────────────────────────────

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0",
]
_ua_idx = 0


def next_ua():
    global _ua_idx
    ua = USER_AGENTS[_ua_idx % len(USER_AGENTS)]
    _ua_idx += 1
    return ua


def clean_html(raw):
    text = re.sub(r"<[^>]+>", " ", raw)
    text = re.sub(r"&(?:[a-zA-Z]+|#\d+);", " ", text)
    return " ".join(text.split())


def parse_date(entry):
    for attr in ("published_parsed", "updated_parsed"):
        val = getattr(entry, attr, None)
        if val:
            try:
                return datetime(*val[:6]).strftime("%Y-%m-%d %H:%M")
            except Exception:
                pass
    return ""


def fetch_source(
    source_id: str,
    source: dict,
    db_conn: sqlite3.Connection,
    limit: int = 50,
    retries: int = 2,
) -> list[dict]:
    """
    Fetch the RSS feed and return ONLY articles whose GUID has never been seen.
    New GUIDs are immediately written to the DB so re-runs stay clean.
    """
    last_err = None
    for attempt in range(retries + 1):
        ua = next_ua()
        try:
            if attempt == 0:
                feed = feedparser.parse(
                    source["rss"], agent=ua,
                    request_headers={
                        "Accept": "application/rss+xml, application/xml, text/xml, */*",
                        "Accept-Language": "pt-MZ,pt;q=0.9,en;q=0.8",
                    },
                )
                status = getattr(feed, "status", 200)
                if status in (401, 403, 404, 410):
                    raise PermissionError(f"HTTP {status}")
                if status >= 500:
                    raise ConnectionError(f"HTTP {status}")
            else:
                session = requests.Session()
                session.headers.update({
                    "User-Agent": ua,
                    "Accept": "application/rss+xml, application/xml, text/xml, */*",
                    "Accept-Language": "pt-MZ,pt;q=0.9,en;q=0.8",
                    "Referer": source["url"],
                })
                resp = session.get(source["rss"], timeout=15, allow_redirects=True)
                resp.raise_for_status()
                feed = feedparser.parse(resp.content)

            if not feed.entries:
                raise ValueError("Feed returned 0 entries")

            articles = []
            for entry in feed.entries[:limit]:
                guid = make_guid(entry, source_id)

                # Skip already-seen articles
                if not is_new(db_conn, guid):
                    continue
                mark_seen(db_conn, guid, source_id)

                raw_desc = (
                    getattr(entry, "summary", "")
                    or getattr(entry, "description", "")
                    or (getattr(entry, "content", [{}]) or [{}])[0].get("value", "")
                )
                title    = clean_html(getattr(entry, "title", "")).strip()
                desc     = clean_html(str(raw_desc))[:600]
                pub_date = parse_date(entry)

                articles.append({
                    "scraped_at":      datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "guid":            guid,
                    "source_id":       source_id,
                    "source_name":     source["name"],
                    "language":        source["lang"],
                    "title":           title,
                    "description":     desc,
                    "url":             getattr(entry, "link", "").strip(),
                    "pub_date":        pub_date,
                    "province":        detect_province(title, desc),
                    "category":        categorize(title, desc),
                    "sentiment":       detect_sentiment(title, desc),
                    "keywords":        extract_keywords(title, desc),
                    "desc_word_count": len(desc.split()) if desc else 0,
                    "has_image":       "yes" if any(t in str(raw_desc).lower() for t in ["<img", "enclosure", "media:content"]) else "no",
                    "day_of_week":     datetime.strptime(pub_date, "%Y-%m-%d %H:%M").strftime("%A") if pub_date else "",
                    "hour_published":  pub_date[11:13] if len(pub_date) >= 13 else "",
                    "tags":            ", ".join(t.get("term", "") for t in getattr(entry, "tags", []) if t.get("term")),
                    "author":          getattr(entry, "author", ""),
                })
            return articles

        except PermissionError:
            raise
        except Exception as e:
            last_err = e
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
    raise last_err


# ─────────────────────────────────────────────────────────────────────────────
# Parquet export
# ─────────────────────────────────────────────────────────────────────────────

# Explicit schema — every file has the same columns and types even if a run
# produces zero rows for some fields.
PARQUET_SCHEMA = pa.schema([
    pa.field("scraped_at",      pa.string()),
    pa.field("guid",            pa.string()),
    pa.field("source_id",       pa.string()),
    pa.field("source_name",     pa.string()),
    pa.field("language",        pa.string()),
    pa.field("title",           pa.string()),
    pa.field("description",     pa.string()),
    pa.field("url",             pa.string()),
    pa.field("pub_date",        pa.string()),
    pa.field("province",        pa.string()),
    pa.field("category",        pa.string()),
    pa.field("sentiment",       pa.string()),
    pa.field("keywords",        pa.string()),
    pa.field("desc_word_count", pa.int32()),
    pa.field("has_image",       pa.string()),
    pa.field("day_of_week",     pa.string()),
    pa.field("hour_published",  pa.string()),
    pa.field("tags",            pa.string()),
    pa.field("author",          pa.string()),
])


def export_parquet(articles: list[dict], output_path: Path) -> None:
    if not articles:
        table = pa.table(
            {f.name: pa.array([], type=f.type) for f in PARQUET_SCHEMA},
            schema=PARQUET_SCHEMA,
        )
    else:
        table = pa.Table.from_pylist(articles, schema=PARQUET_SCHEMA)

    pq.write_table(
        table,
        str(output_path),
        compression="snappy",       # good balance of size vs speed
        write_statistics=True,
        row_group_size=10_000,
    )


# ─────────────────────────────────────────────────────────────────────────────
# Google Cloud Storage upload
# ─────────────────────────────────────────────────────────────────────────────

def upload_to_gcs(
    local_path: Path,
    bucket_name: str,
    prefix: str = "",
    key_file: str | None = None,
    key_json: str | None = None,
) -> tuple[str, str]:
    """
    Upload a file to GCS. Returns (gs:// URI, https:// URL).

    Auth priority:
      1. key_json  — raw JSON string (ideal for GitHub Actions secrets)
      2. key_file  — path to a service-account JSON key file
      3. GOOGLE_APPLICATION_CREDENTIALS env var
      4. Application Default Credentials (gcloud auth application-default login)
    """
    try:
        from google.cloud import storage
        from google.oauth2 import service_account
    except ImportError:
        print(f"{Fore.RED}google-cloud-storage not installed.{Style.RESET_ALL}")
        print("Run:  pip install google-cloud-storage")
        sys.exit(1)

    if key_json:
        info = json.loads(key_json)
        credentials = service_account.Credentials.from_service_account_info(info)
        client = storage.Client(credentials=credentials)
    elif key_file:
        credentials = service_account.Credentials.from_service_account_file(key_file)
        client = storage.Client(credentials=credentials)
    else:
        client = storage.Client()   # falls back to GOOGLE_APPLICATION_CREDENTIALS / ADC

    bucket    = client.bucket(bucket_name)
    filename  = local_path.name
    blob_name = f"{prefix.rstrip('/')}/{filename}" if prefix else filename
    blob      = bucket.blob(blob_name)

    blob.upload_from_filename(
        str(local_path),
        content_type="application/octet-stream",
    )

    gcs_uri   = f"gs://{bucket_name}/{blob_name}"
    https_url = f"https://storage.googleapis.com/{bucket_name}/{blob_name}"
    return gcs_uri, https_url


# ─────────────────────────────────────────────────────────────────────────────
# Terminal display
# ─────────────────────────────────────────────────────────────────────────────

CAT_COLORS = {
    "politics": Fore.BLUE, "economy": Fore.YELLOW, "security": Fore.RED,
    "society": Fore.GREEN, "sport": Fore.CYAN, "environment": Fore.GREEN,
    "infrastructure": Fore.MAGENTA, "general": Fore.WHITE,
}
SENTIMENT_ICONS = {
    "positive": f"{Fore.GREEN}▲{Style.RESET_ALL}",
    "negative": f"{Fore.RED}▼{Style.RESET_ALL}",
    "mixed":    f"{Fore.YELLOW}◆{Style.RESET_ALL}",
    "neutral":  f"{Style.DIM}–{Style.RESET_ALL}",
}


def print_article(article: dict, index: int) -> None:
    cat   = article["category"]
    color = CAT_COLORS.get(cat, Fore.WHITE)
    sent  = SENTIMENT_ICONS.get(article["sentiment"], "")
    prov  = article["province"]
    date_str = f"{Style.DIM}{article['pub_date']}{Style.RESET_ALL}" if article["pub_date"] else ""
    print(f"\n{Style.DIM}{index:3}.{Style.RESET_ALL} {Fore.CYAN}{article['source_name']}{Style.RESET_ALL}  "
          f"{color}[{cat}]{Style.RESET_ALL}  {Fore.MAGENTA}{prov}{Style.RESET_ALL}  {sent}  {date_str}")
    print(f"     {Style.BRIGHT}{article['title']}{Style.RESET_ALL}")
    if article["description"]:
        snippet = article["description"][:180]
        print(f"     {Style.DIM}{snippet}{'…' if len(article['description']) > 180 else ''}{Style.RESET_ALL}")
    if article["keywords"]:
        print(f"     {Fore.YELLOW}🔑 {article['keywords']}{Style.RESET_ALL}")
    if article["url"]:
        print(f"     {Fore.BLUE}{article['url']}{Style.RESET_ALL}")


def print_summary(all_articles: list[dict], results: dict) -> None:
    total_ok   = sum(1 for ok, _, _ in results.values() if ok)
    total_fail = len(results) - total_ok
    print(f"\n{'─'*64}")
    print(f"{Style.BRIGHT}Results by source{Style.RESET_ALL}  "
          f"({Fore.GREEN}{total_ok} ok{Style.RESET_ALL} / {Fore.RED}{total_fail} failed{Style.RESET_ALL})")
    print(f"{'─'*64}")
    for sid, (ok, count, err) in results.items():
        name = SOURCES[sid]["name"]
        if ok:
            print(f"  {Fore.GREEN}✓{Style.RESET_ALL}  {name:<35} {count} new articles")
        else:
            msg = str(err)
            if "Max retries" in msg or "ConnectionPool" in msg:
                msg = "timeout (geo-blocked or server down)"
            elif len(msg) > 60:
                msg = msg[:60] + "…"
            print(f"  {Fore.RED}✗{Style.RESET_ALL}  {name:<35} {Fore.RED}{msg}{Style.RESET_ALL}")

    if not all_articles:
        return

    def bar_chart(counter, lw=18):
        for key, n in sorted(counter.items(), key=lambda x: -x[1]):
            bar   = "█" * min(n, 28)
            color = CAT_COLORS.get(key, Fore.WHITE)
            print(f"    {color}{key:<{lw}}{Style.RESET_ALL} {bar} {n}")

    cats  = {}
    provs = {}
    sents = {}
    for a in all_articles:
        cats[a["category"]]  = cats.get(a["category"], 0) + 1
        for p in a["province"].split(" | "):
            provs[p] = provs.get(p, 0) + 1
        sents[a["sentiment"]] = sents.get(a["sentiment"], 0) + 1

    print(f"\n  {Style.BRIGHT}By category{Style.RESET_ALL}");  bar_chart(cats)
    print(f"\n  {Style.BRIGHT}By province{Style.RESET_ALL}");  bar_chart(provs, 22)
    print(f"\n  {Style.BRIGHT}By sentiment{Style.RESET_ALL}"); bar_chart(sents)
    print(f"\n  {Style.BRIGHT}Total new: {len(all_articles)} articles{Style.RESET_ALL}")


# ─────────────────────────────────────────────────────────────────────────────
# Core scrape round
# ─────────────────────────────────────────────────────────────────────────────

def run_scrape_round(
    source_ids: list[str],
    db_conn: sqlite3.Connection,
    args,
) -> list[dict]:
    """Fetch all sources once; return filtered list of NEW articles."""
    all_new: list[dict] = []
    results: dict = {}

    for sid in source_ids:
        src = SOURCES[sid]
        print(f"  Fetching {src['name']:<35}", end="", flush=True)
        try:
            articles = fetch_source(sid, src, db_conn, limit=args.limit)
            all_new.extend(articles)
            results[sid] = (True, len(articles), None)
            print(f"{Fore.GREEN}{len(articles)} new{Style.RESET_ALL}")
        except Exception as e:
            results[sid] = (False, 0, e)
            msg = str(e)
            if "Max retries" in msg or "ConnectionPool" in msg:
                msg = "timeout (geo-blocked?)"
            elif len(msg) > 55:
                msg = msg[:55] + "…"
            print(f"{Fore.RED}FAILED  {msg}{Style.RESET_ALL}")
        time.sleep(0.4)

    all_new.sort(key=lambda x: x.get("pub_date") or "", reverse=True)

    # Apply CLI filters
    filtered = all_new
    if args.category:
        filtered = [a for a in filtered if a["category"] == args.category]
    if args.province:
        prov_lc = args.province.lower()
        filtered = [a for a in filtered if prov_lc in a["province"].lower()]
    if args.search:
        kw = args.search.lower()
        filtered = [a for a in filtered if kw in a["title"].lower() or kw in a["description"].lower()]
    if args.sentiment:
        filtered = [a for a in filtered if a["sentiment"] == args.sentiment]

    if not args.quiet:
        for i, article in enumerate(filtered, 1):
            print_article(article, i)

    print_summary(all_new, results)

    active_filters = []
    if args.category:  active_filters.append(f"category={args.category}")
    if args.province:  active_filters.append(f"province={args.province}")
    if args.search:    active_filters.append(f"search='{args.search}'")
    if args.sentiment: active_filters.append(f"sentiment={args.sentiment}")
    if active_filters:
        print(f"\n  Filters: {', '.join(active_filters)}  →  {Style.BRIGHT}{len(filtered)} matched{Style.RESET_ALL}")

    return filtered


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Scrape Mozambican news, deduplicate via SQLite, export Parquet, optionally upload to GCS.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Source IDs: " + ", ".join(SOURCES.keys()),
    )

    # Scraping options
    parser.add_argument("--sources",   nargs="+", metavar="ID")
    parser.add_argument("--lang",      choices=["PT", "EN"])
    parser.add_argument("--filter",    dest="category", metavar="CATEGORY",
                        choices=list(CATEGORIES.keys()) + ["general"])
    parser.add_argument("--province",  metavar="NAME")
    parser.add_argument("--search",    metavar="KEYWORD")
    parser.add_argument("--sentiment", choices=["positive", "negative", "neutral", "mixed"])
    parser.add_argument("--limit",     type=int, default=50, metavar="N",
                        help="Max entries read per RSS feed per round (default: 50)")

    # Polling
    poll = parser.add_argument_group("High-frequency polling")
    poll.add_argument("--poll",          action="store_true",
                      help="Run multiple rounds (designed for GitHub Actions hourly jobs)")
    poll.add_argument("--poll-interval", type=int, default=600, metavar="SECONDS",
                      help="Seconds between rounds (default: 600 = 10 min)")
    poll.add_argument("--poll-rounds",   type=int, default=6, metavar="N",
                      help="Number of rounds per job run (default: 6 → covers 1 h). "
                           "Set to 0 for infinite (local use only).")

    # Deduplication DB
    parser.add_argument("--db", metavar="PATH", default=str(DEFAULT_DB),
                        help=f"SQLite dedup database path (default: {DEFAULT_DB}). "
                             "Commit this file to your repo (or cache it in CI) to persist across runs.")

    # Output
    parser.add_argument("--output",    metavar="FILE",
                        help="Local Parquet filename (default: mozambique_news_TIMESTAMP.parquet)")
    parser.add_argument("--no-export", action="store_true", help="Skip Parquet export")
    parser.add_argument("--quiet",     action="store_true", help="Suppress per-article terminal output")
    parser.add_argument("--list-sources", action="store_true", help="Print source list and exit")

    # GCS
    gcs = parser.add_argument_group("Google Cloud Storage")
    gcs.add_argument("--upload",         action="store_true",
                     help="Upload Parquet to GCS after each round")
    gcs.add_argument("--gcs-bucket",     metavar="BUCKET",
                     help="GCS bucket name (required with --upload)")
    gcs.add_argument("--gcs-prefix",     metavar="PREFIX", default="mozambique-news",
                     help='Folder path inside bucket (default: "mozambique-news")')
    gcs.add_argument("--gcs-key-file",   metavar="PATH",
                     help="Path to service account JSON key file")
    gcs.add_argument("--gcs-key-json",   metavar="JSON",
                     help="Service account JSON as a raw string. "
                          "Reads from GCS_SA_KEY env var automatically if not passed.")
    gcs.add_argument("--gcs-keep-local", action="store_true",
                     help="Keep local Parquet file after uploading (default: delete it)")

    args = parser.parse_args()

    # Pick up GCS key from environment if not passed as CLI arg
    if not args.gcs_key_json:
        args.gcs_key_json = os.environ.get("GCS_SA_KEY")

    if args.list_sources:
        print(f"\n{'ID':<12} {'Name':<35} {'Lang':<6} URL")
        print("─" * 78)
        for sid, s in SOURCES.items():
            print(f"{sid:<12} {s['name']:<35} {s['lang']:<6} {s['url']}")
            if s.get("note"):
                print(f"{'':12}   {Style.DIM}{s['note']}{Style.RESET_ALL}")
        print()
        return

    if args.upload and not args.gcs_bucket:
        print(f"{Fore.RED}--upload requires --gcs-bucket BUCKET_NAME{Style.RESET_ALL}")
        sys.exit(1)

    # Resolve source list
    if args.sources:
        invalid = [s for s in args.sources if s not in SOURCES]
        if invalid:
            print(f"{Fore.RED}Unknown source(s): {', '.join(invalid)}{Style.RESET_ALL}")
            sys.exit(1)
        source_ids = args.sources
    else:
        source_ids = list(SOURCES.keys())

    if args.lang:
        source_ids = [s for s in source_ids if SOURCES[s]["lang"] == args.lang]

    # Open dedup DB
    db_path = Path(args.db)
    db_conn = init_db(db_path)

    print(f"\n{Style.BRIGHT}Mozambique News Scraper v5{Style.RESET_ALL}")
    print(f"DB    : {db_path.resolve()}")
    print(f"Format: Parquet (snappy)")
    print(f"Sources: {len(source_ids)}  |  Limit: {args.limit}/feed  |  {datetime.now():%Y-%m-%d %H:%M}\n")

    # ── Polling loop ──────────────────────────────────────────────────────────
    rounds         = args.poll_rounds if args.poll else 1
    infinite       = args.poll and rounds == 0
    round_num      = 0
    total_exported = 0

    while True:
        round_num += 1
        if args.poll:
            print(f"\n{'═'*64}")
            print(f"  Round {round_num}"
                  f"{' of ' + str(rounds) if not infinite else ' (∞)'}"
                  f"  —  {datetime.now():%Y-%m-%d %H:%M:%S}")
            print(f"{'═'*64}\n")

        filtered = run_scrape_round(source_ids, db_conn, args)

        # ── Export ────────────────────────────────────────────────────────────
        if not args.no_export and filtered:
            timestamp  = datetime.now().strftime("%Y%m%d_%H%M%S")
            local_path = Path(args.output) if args.output else Path(f"mozambique_news_{timestamp}.parquet")
            export_parquet(filtered, local_path)
            total_exported += len(filtered)
            size_kb = local_path.stat().st_size / 1024
            print(f"\n  {Fore.GREEN}✓ Saved  {len(filtered)} articles → {local_path.resolve()}  ({size_kb:.1f} KB){Style.RESET_ALL}")

            # ── Upload ────────────────────────────────────────────────────────
            if args.upload:
                print(f"  Uploading to gs://{args.gcs_bucket}/{args.gcs_prefix}/…", end="", flush=True)
                try:
                    gcs_uri, https_url = upload_to_gcs(
                        local_path=local_path,
                        bucket_name=args.gcs_bucket,
                        prefix=args.gcs_prefix,
                        key_file=args.gcs_key_file,
                        key_json=args.gcs_key_json,
                    )
                    print(f" {Fore.GREEN}done{Style.RESET_ALL}")
                    print(f"  {Fore.GREEN}✓ GCS URI  : {gcs_uri}{Style.RESET_ALL}")
                    print(f"  {Fore.GREEN}✓ HTTPS URL: {https_url}{Style.RESET_ALL}")

                    if not args.gcs_keep_local and not args.output:
                        local_path.unlink(missing_ok=True)
                        print(f"  {Style.DIM}(local file removed — use --gcs-keep-local to keep it){Style.RESET_ALL}")
                except Exception as e:
                    print(f" {Fore.RED}FAILED{Style.RESET_ALL}")
                    print(f"\n  {Fore.RED}Upload error: {e}{Style.RESET_ALL}")
                    print(f"  Local Parquet kept at: {local_path.resolve()}\n")
        elif not filtered:
            print(f"\n  {Style.DIM}No new articles this round — nothing exported.{Style.RESET_ALL}")

        # ── Loop control ──────────────────────────────────────────────────────
        if not infinite and round_num >= rounds:
            break

        wait = args.poll_interval
        print(f"\n  {Style.DIM}Next poll in {wait}s  (Ctrl-C to stop)…{Style.RESET_ALL}")
        try:
            time.sleep(wait)
        except KeyboardInterrupt:
            print(f"\n  {Fore.YELLOW}Interrupted by user.{Style.RESET_ALL}")
            break

    db_conn.close()
    print(f"\n  {Style.BRIGHT}Session complete. Total articles exported: {total_exported}{Style.RESET_ALL}\n")


if __name__ == "__main__":
    main()