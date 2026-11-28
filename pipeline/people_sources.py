"""Manage the people sources (config/people_sources_state.yml).

    python pipeline/people_sources.py archive mentee_2024 --reason "replaced by new consolidated" --actor someone
    python pipeline/people_sources.py restore mentee_2024 --actor someone
    python pipeline/people_sources.py preview --sheet <Google Sheets link or ID> --tab Sheet1 --label MASTER_MENTEE --year 2026
    python pipeline/people_sources.py connect <key> --actor someone
    python pipeline/people_sources.py discard <key>
    python pipeline/people_sources.py list

Remove: an archived source (a source tab or pairing sheet) is not read by the people job, so it drops out of people
gold and every page until restored.

Add: a sheet is first put in *preview*. The next people run reads it but keeps it out of people gold, and publishes
what connecting it would change (people added, people already known, roles gained, rows left out). `connect` then
makes it a source; `discard` forgets it. Sources defined in config/people.yml are never edited here.

Run from GitHub Actions by .github/workflows/people-sources.yml, started from the site (People -> Sources).
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
STATE = ROOT / "config" / "people_sources_state.yml"
CONFIG = ROOT / "config" / "people.yml"
HEADER = """# People sources: what is archived, and which sheets were connected from the site. Managed by
# .github/workflows/people-sources.yml (People -> Sources on the site), which commits each change here with who,
# when and why.
#   archived  not read, so the source drops out of people gold, the tree, every count and the lineage until restored.
#             Keys are source keys from config/people.yml or from `added` below.
#   added     sheets connected from the site. stage "preview": read, kept out of people gold, impact shown on the
#             site. stage "connected": a source like any other. Discarding removes the entry.
"""
SHEET_ID = re.compile(r"^[A-Za-z0-9_-]{20,100}$")
SHEET_URL = re.compile(r"/spreadsheets/(?:u/\d+/)?d/([A-Za-z0-9_-]{20,100})")
# Stage a row gets when the sheet has no column that says otherwise.
DEFAULT_STATUS = {"MASTER_MENTEE": "CANDIDATE", "MASTER_MENTOR": "CANDIDATE", "PHD_MENTEE": "CANDIDATE", "PHD_MENTOR": "CANDIDATE",
                  "EVENT_PARTICIPANT": "REGISTERED", "EVENT_SPEAKER": "CONFIRMED", "EVENT_COMMITTEE": "CONFIRMED",
                  "MANAGEMENT_CANDIDATE": "APPLIED", "MANAGEMENT_MEMBER": "ACTIVE"}
SELECTED_COLUMN = {"MASTER_MENTEE": "is_selected_mentee", "PHD_MENTEE": "is_selected_mentee",
                   "MASTER_MENTOR": "is_selected_mentor", "PHD_MENTOR": "is_selected_mentor"}


def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def state_path() -> Path:
    """config/people_sources_state.yml, or the file named by PEOPLE_SOURCES_STATE (tests and local trials)."""
    return Path(os.environ["PEOPLE_SOURCES_STATE"]) if os.environ.get("PEOPLE_SOURCES_STATE") else STATE


def load_state(path: Path | None = None) -> dict:
    path = path or state_path()
    data = (yaml.safe_load(path.read_text()) or {}) if path.exists() else {}
    return {"archived": data.get("archived") or {}, "added": data.get("added") or {}}


def save_state(state: dict, path: Path | None = None) -> None:
    path = path or state_path()
    body = yaml.safe_dump({"archived": state.get("archived") or {}, "added": state.get("added") or {}},
                          sort_keys=True, allow_unicode=True, default_flow_style=False)
    path.write_text(HEADER + body)


def _config(config_path: Path | None = None) -> dict:
    return yaml.safe_load((config_path or CONFIG).read_text())["people"]


def known_keys(config_path: Path | None = None, state: dict | None = None) -> dict[str, str]:
    """Every source that can be archived or restored: config sources, pairing sheets and connected sheets."""
    cfg = _config(config_path)
    keys = {s["key"]: s.get("title", s["key"]) for s in cfg.get("sources", []) + cfg.get("pairings", [])}
    for k, v in ((state or {}).get("added") or {}).items():
        if v.get("stage") == "connected":
            keys[k] = v.get("title", k)
    return keys


def spreadsheet_id(raw: str) -> str | None:
    """The ID from a Google Sheets link, or the ID itself."""
    s = str(raw or "").strip()
    m = SHEET_URL.search(s)
    if m:
        return m.group(1)
    return s if SHEET_ID.match(s) else None


def as_source(key: str, entry: dict) -> dict:
    """A state `added` entry as a source the people job can read (same shape as config/people.yml sources)."""
    label = entry["label"]
    src = {"key": key, "title": entry.get("title") or key, "spreadsheet_id": entry["spreadsheet_id"], "tab": entry["tab"],
           "label": label, "status": DEFAULT_STATUS.get(label, ""), "added": {k: entry.get(k) for k in ("at", "by", "note", "stage")}}
    if label in SELECTED_COLUMN:
        src["selected_column"] = SELECTED_COLUMN[label]
    for k in ("year", "header_row", "event_column"):
        if entry.get(k):
            src[k] = entry[k]
    return src


def added_sources(state: dict, stage: str) -> list[dict]:
    return [as_source(k, v) for k, v in sorted((state.get("added") or {}).items()) if v.get("stage") == stage]


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(text).lower()).strip("_")[:24]


def new_entry(args, cfg: dict, state: dict) -> tuple[str | None, dict | str]:
    """Validate a preview request -> (key, entry), or (None, the reason it was refused)."""
    sid = spreadsheet_id(args.sheet)
    if not sid:
        return None, "Give the Google Sheets link (docs.google.com/spreadsheets/d/…) or the spreadsheet ID."
    tab = re.sub(r"\s+", " ", str(args.tab or "")).strip()
    if not tab or len(tab) > 100 or any(c in tab for c in "'\"\\\n"):
        return None, "Give the tab name exactly as it shows in the sheet (no quotes)."
    labels = sorted(cfg.get("labels", {}))
    if args.label not in labels:
        return None, f"Unknown label '{args.label}'. Choose one of: {', '.join(labels)}."
    entry = {"spreadsheet_id": sid, "tab": tab, "label": args.label, "stage": "preview", "at": now(), "by": args.actor,
             "note": re.sub(r"\s+", " ", args.reason or "").strip()[:200]}
    if args.year:
        if not re.fullmatch(r"\d{4}", str(args.year)) or not int(cfg.get("min_year", 2015)) <= int(args.year) <= datetime.now(timezone.utc).year + 1:
            return None, f"Year must be between {cfg.get('min_year', 2015)} and next year, or left empty to read it from the sheet."
        entry["year"] = int(args.year)
    if args.header_row and str(args.header_row).strip() not in ("", "1"):
        if not re.fullmatch(r"\d{1,2}", str(args.header_row).strip()) or int(args.header_row) < 1:
            return None, "Header row must be a row number (1 when the first row holds the column names)."
        entry["header_row"] = int(args.header_row)
    event_column = re.sub(r"\s+", " ", str(args.event_column or "")).strip()[:100]
    if args.label.startswith("EVENT_"):
        if not event_column:
            return None, "An event sheet needs the name of the column that holds the event name."
        entry["event_column"] = event_column
    title = re.sub(r"\s+", " ", str(args.title or "")).strip()[:120]
    entry["title"] = title or f"{args.label.replace('_', ' ').title()} · {tab}"
    same = [k for k, s in {**{s["key"]: s for s in cfg.get("sources", [])}, **(state.get("added") or {})}.items()
            if s.get("spreadsheet_id") == sid and s.get("tab") == tab and s.get("label") == args.label]
    if same:
        return None, f"This tab is already a source with this label ({same[0]})."
    taken = set(known_keys(state=state)) | set(state.get("added") or {})
    base = f"site_{_slug(entry['title']) or _slug(tab) or 'sheet'}"
    key, n = base, 2
    while key in taken:
        key, n = f"{base}_{n}", n + 1
    return key, entry


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["archive", "restore", "preview", "connect", "discard", "list"])
    ap.add_argument("source", nargs="?")
    ap.add_argument("--reason", default="")
    ap.add_argument("--actor", default="unknown")
    ap.add_argument("--sheet", default="")
    ap.add_argument("--tab", default="")
    ap.add_argument("--label", default="")
    ap.add_argument("--year", default="")
    ap.add_argument("--title", default="")
    ap.add_argument("--header-row", default="")
    ap.add_argument("--event-column", default="")
    args = ap.parse_args(argv)
    state = load_state()
    keys = known_keys(state=state)
    added = state["added"]
    if args.action == "list":
        for k, title in keys.items():
            a = state["archived"].get(k)
            print(f"{'ARCHIVED' if a else 'active  '}  {k:32} {title}" + (f"  ({a.get('at')} by {a.get('by')}: {a.get('reason')})" if a else ""))
        for k, v in added.items():
            if v.get("stage") == "preview":
                print(f"preview   {k:32} {v.get('title', k)}  ({v.get('at')} by {v.get('by')})")
        return 0
    if args.action == "preview":
        key, entry = new_entry(args, _config(), state)
        if key is None:
            print(entry, file=sys.stderr)
            return 2
        added[key] = entry
        print(f"In preview: {key} ({entry['title']}). The next people run shows what connecting it would change.")
    elif args.action in ("connect", "discard"):
        if args.source not in added:
            print(f"'{args.source}' is not a sheet added from the site. Added: {', '.join(sorted(added)) or 'none'}", file=sys.stderr)
            return 2
        if args.action == "connect":
            if added[args.source].get("stage") == "connected":
                print(f"{args.source} is already connected; nothing to do.")
                return 0
            added[args.source].update({"stage": "connected", "connected_at": now(), "connected_by": args.actor})
            print(f"Connected {args.source} ({added[args.source].get('title')}). The next people run adds it to people gold.")
        else:
            title = added.pop(args.source).get("title")
            state["archived"].pop(args.source, None)
            print(f"Discarded {args.source} ({title}).")
    elif args.source not in keys:
        print(f"Unknown source '{args.source}'. Known: {', '.join(sorted(keys))}", file=sys.stderr)
        return 2
    elif args.action == "archive":
        if args.source in state["archived"]:
            print(f"{args.source} is already archived; nothing to do.")
            return 0
        state["archived"][args.source] = {"at": now(), "by": args.actor, "reason": args.reason.strip() or "no reason given",
                                          "title": keys[args.source]}
        print(f"Archived {args.source} ({keys[args.source]}).")
    else:
        if args.source not in state["archived"]:
            print(f"{args.source} is not archived; nothing to do.")
            return 0
        del state["archived"][args.source]
        print(f"Restored {args.source} ({keys[args.source]}).")
    save_state(state)
    return 0


if __name__ == "__main__":
    sys.exit(main())
