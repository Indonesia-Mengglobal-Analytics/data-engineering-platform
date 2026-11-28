"""University logos and countries for the people pages (brand.json, sealed with the site PIN).

Every university name in people gold is looked up in the university database:
  1. config/universities.yml           curated: name, aliases, website domain, country
  2. pipeline/data/world_universities.json  about 10,000 universities (Hipo university-domains-list, MIT licence)

A match gives the university's website domain and country. The logo is the icon the university publishes on that
website, fetched when the job runs (never in the browser), kept as a small image inside brand.json and reused on
later runs. A university with no match or no icon gets no logo; the site draws its initials instead.

Nothing here reads or publishes personal data: the input is the list of university names, the output is one
image per website domain.
"""

from __future__ import annotations

import base64
import json
import re
import time
import unicodedata
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
CURATED = ROOT / "config" / "universities.yml"
WORLD = Path(__file__).resolve().parent / "data" / "world_universities.json"
DOMAIN = re.compile(r"^[a-z0-9-]+(\.[a-z0-9-]+)+$")
MAX_LOGO_BYTES = 60_000          # one logo
MAX_TOTAL_BYTES = 4_000_000      # all logos in brand.json
RECHECK_HIT_DAYS, RECHECK_MISS_DAYS = 120, 14
TIMEOUT_S, BUDGET_S, WORKERS = 8, 150, 12
MAGIC = ((b"\x89PNG\r\n\x1a\n", "image/png"), (b"\xff\xd8\xff", "image/jpeg"), (b"GIF8", "image/gif"),
         (b"\x00\x00\x01\x00", "image/x-icon"))


def norm(name) -> str:
    """Comparison key: lower case, no accents or punctuation, '&' as 'and', no leading 'the'."""
    s = unicodedata.normalize("NFKD", str(name or "")).encode("ascii", "ignore").decode().lower().replace("&", " and ")
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return re.sub(r"^the ", "", s)


def _variants(k: str):
    """The same university written the other common ways."""
    yield k
    if ", " in k or " university of london" in k:
        yield k.split(" university of london")[0].strip()
    m = re.match(r"(?:university of|universitas) (.+)$", k)
    if m:
        yield f"{m.group(1)} university"
        yield f"university of {m.group(1)}"
        yield f"universitas {m.group(1)}"
    m = re.match(r"(.+) university$", k)
    if m:
        yield f"university of {m.group(1)}"
        yield f"universitas {m.group(1)}"
    m = re.match(r"universitat (.+)$", k)
    if m:
        yield f"university of {m.group(1)}"
        yield f"{m.group(1)} university"


class Universities:
    def __init__(self, curated: Path | None = None, world: Path | None = None):
        cfg = (yaml.safe_load((curated or CURATED).read_text()) or {}).get("universities") or {}
        self.curated: dict[str, dict] = {}
        self.alias: dict[str, str] = {}          # alias key -> canonical name (people_gold.university uses this)
        for name, v in cfg.items():
            info = {"name": name, "domain": str(v["domain"]).lower(), "country": str(v["country"]).upper()}
            self.curated[norm(name)] = info
            for a in v.get("aliases") or []:
                self.alias[norm(a)] = name
                self.curated.setdefault(norm(a), info)
        self.world: dict[str, dict | None] = {}
        path = world or WORLD
        if path.exists():
            for name, domain, country in json.loads(path.read_text()):
                for k in {norm(name), norm(name.split(",")[0])}:
                    info = {"name": name, "domain": domain, "country": country}
                    # Two different universities with one name (Northeastern in the US and in China): no guess.
                    self.world[k] = info if k not in self.world or (self.world[k] or {}).get("domain") == domain else None

    def canonical(self, raw) -> str | None:
        """The one name for a short name or other spelling, when it is in the curated list."""
        k = norm(raw)
        return self.alias.get(k) or (self.curated[k]["name"] if k in self.curated else None)

    def lookup(self, name) -> dict | None:
        """{'domain', 'country'} for a university name, or None."""
        k = norm(name)
        if not k:
            return None
        for v in _variants(k):
            if v in self.curated:
                return {"domain": self.curated[v]["domain"], "country": self.curated[v]["country"]}
        for v in _variants(k):
            hit = self.world.get(v)
            if hit:
                return {"domain": hit["domain"], "country": hit["country"]}
        return None


_DB: Universities | None = None


def db() -> Universities:
    global _DB
    if _DB is None:
        _DB = Universities()
    return _DB


# ---------------------------------------------------------------- logos

def sniff(data: bytes) -> str | None:
    """Image type from the first bytes; anything that is not a plain raster image is refused."""
    for magic, mime in MAGIC:
        if data.startswith(magic):
            return mime
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


def http_get(url: str) -> bytes | None:
    """The body of a 200 answer, or None. Reads no more than a logo can be."""
    req = urllib.request.Request(url, headers={"User-Agent": "IM-Data-Platform/1.0 (university logos for an internal dashboard)"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as res:
            if res.status != 200:
                return None
            return res.read(MAX_LOGO_BYTES + 1)
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return None


def logo_urls(domain: str) -> list[str]:
    return [f"https://www.google.com/s2/favicons?domain={domain}&sz=64", f"https://icons.duckduckgo.com/ip3/{domain}.ico",
            f"https://{domain}/favicon.ico", f"https://www.{domain}/favicon.ico"]


def fetch_logo(domain: str, get=http_get) -> str | None:
    """A data: URI of the icon on the university's website, or None."""
    if not DOMAIN.match(domain):
        return None
    for url in logo_urls(domain):
        data = get(url)
        if not data or not 70 <= len(data) <= MAX_LOGO_BYTES:
            continue
        mime = sniff(data)
        if mime:
            return f"data:{mime};base64,{base64.b64encode(data).decode()}"
    return None


def build(names: dict[str, int], previous: dict | None = None, get=http_get, fetch: bool = True,
          today: datetime | None = None, budget_s: float = BUDGET_S) -> dict:
    """names: university name -> people (the most common get their logo first).

    Returns the brand.json content: {'universities': {name: {domain, country}}, 'logos': {domain: data URI},
    'checked': {domain: date}, 'stats': {...}}. Logos from the previous run are reused until they are due a re-check.
    """
    today = today or datetime.now(timezone.utc)
    stamp = today.strftime("%Y-%m-%d")
    previous = previous or {}
    old_logos, checked = dict(previous.get("logos") or {}), dict(previous.get("checked") or {})
    universities, weight = {}, {}
    for name, n in names.items():
        hit = db().lookup(name)
        if hit:
            universities[name] = hit
            weight[hit["domain"]] = weight.get(hit["domain"], 0) + n

    def due(domain: str) -> bool:
        seen = checked.get(domain)
        if not seen:
            return True
        try:
            age = today - datetime.strptime(seen, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError:
            return True
        return age > timedelta(days=RECHECK_HIT_DAYS if domain in old_logos else RECHECK_MISS_DAYS)

    order = sorted(weight, key=lambda d: (-weight[d], d))
    todo = [d for d in order if due(d)] if fetch else []
    fetched: dict[str, str | None] = {}
    if todo:
        deadline = time.monotonic() + budget_s

        def one(domain: str):
            return (domain, fetch_logo(domain, get)) if time.monotonic() < deadline else (domain, "skipped")
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            for domain, logo in pool.map(one, todo):
                if logo != "skipped":
                    fetched[domain] = logo
                    checked[domain] = stamp
    logos, total = {}, 0
    for domain in order:
        # A failed re-check keeps the logo we already have.
        logo = fetched.get(domain) or old_logos.get(domain)
        if logo and total + len(logo) <= MAX_TOTAL_BYTES:
            logos[domain] = logo
            total += len(logo)
    return {"universities": universities, "logos": logos, "checked": {d: checked[d] for d in order if d in checked},
            "stats": {"universities": len(names), "matched": len(universities), "domains": len(order), "with_logo": len(logos),
                      "names_with_logo": sum(1 for u in universities.values() if u["domain"] in logos),
                      "fetched_now": sum(1 for v in fetched.values() if v), "not_found_now": sum(1 for v in fetched.values() if not v),
                      "waiting": len([d for d in todo if d not in fetched])}}
