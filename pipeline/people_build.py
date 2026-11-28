"""Run the people dataset job.

    python pipeline/people_build.py                            # Google, needs GOOGLE_SERVICE_ACCOUNT_JSON
    python pipeline/people_build.py --fixtures tests/fixtures/people --lakehouse build/lake

Env: SITE_PIN (12 digits), PREVIOUS_DIR (last published site/data, for run history, the last numbers of archived
sources and the logos already fetched).
Writes site/data/people.json (aggregates only, sealed), brand.json (university logos, sealed) and refreshes the
people passages in site/data/knowledge.json when it exists. Rows go only to the lakehouse (people/*.parquet) and the
PEOPLE spreadsheet in the Shared Drive's outputs/ folder.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import yaml

sys.path.insert(0, str(Path(__file__).parent))

import knowledge  # noqa: E402
import lakehouse  # noqa: E402
import people as P  # noqa: E402
import people_gold as G  # noqa: E402
import people_anomaly as A  # noqa: E402
import brand  # noqa: E402
import people_catalog  # noqa: E402
import people_impact  # noqa: E402
import people_sources  # noqa: E402
import people_lineage  # noqa: E402
from exports import GoogleSheets, LocalSheets, table  # noqa: E402
from seal import Sealer, unseal  # noqa: E402
from sources import GoogleSource, active_environment  # noqa: E402
from storage import DriveStorage, LocalStorage  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
TASK_KEYS = ("read", "normalize", "resolve", "gold", "detect", "build", "store", "publish")
K = 5  # small-group rule for people counts on the site
MAX_RUNS = 50


def read_google(google: GoogleSource, sources: list[dict]) -> dict:
    """Every configured tab. A tab that still fails after retries is recorded as unreachable, with the
    reason, and the run goes on with the others (the run then shows as partial)."""
    from googleapiclient.errors import HttpError

    def get(spreadsheet_id: str, rng: str) -> list:
        # num_retries retries timeouts, connection errors, 429 and 5xx with exponential backoff.
        return google.sheets.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id, range=rng, valueRenderOption="FORMATTED_VALUE").execute(num_retries=RETRIES).get("values", [])

    tabs: dict = {}
    cache: dict = {}
    for s in sources:
        try:
            values = get(s["spreadsheet_id"], f"'{s['tab']}'")
            if s.get("header_from_column_metadata"):
                key = s["spreadsheet_id"]
                if key not in cache:
                    cache[key] = get(key, "'COLUMN_METADATA'")
                values = rename_from_metadata(values, cache[key])
            tabs[s["key"]] = values
        except HttpError as error:
            status = error.resp.status
            tabs[s["key"]] = Exception(f"no access: share with {google.account}" if status in (403, 404) else f"HTTP {status}")
        except (TimeoutError, OSError) as error:
            tabs[s["key"]] = Exception(f"Google did not answer after {RETRIES + 1} tries ({type(error).__name__}); retried next run")
    return tabs


RETRIES = 4


def rename_from_metadata(values: list[list], meta: list[list]) -> list[list]:
    """DATA tabs keep form questions as headers; COLUMN_METADATA gives their snake_case names."""
    if not values or not meta:
        return values
    head = [str(h).strip() for h in meta[0]]
    if "column_name" not in head:
        return values
    i = head.index("column_name")
    names = [r[i] for r in meta[1:] if len(r) > i and r[i]]
    header = list(values[0])
    for j, n in enumerate(names[:len(header)]):
        header[j] = n
    return [header] + values[1:]


def read_fixtures(folder: Path, sources: list[dict]) -> dict:
    tabs: dict = {}
    books = {}
    for p in folder.glob("*.json"):
        b = json.loads(p.read_text())
        books[b["spreadsheet_id"]] = b
    for s in sources:
        b = books.get(s.get("spreadsheet_id"))
        if not b or s["tab"] not in b["tabs"]:
            tabs[s["key"]] = Exception("no access: not in fixtures")
            continue
        values = b["tabs"][s["tab"]]
        if s.get("header_from_column_metadata") and "COLUMN_METADATA" in b["tabs"]:
            values = rename_from_metadata(values, b["tabs"]["COLUMN_METADATA"])
        tabs[s["key"]] = values
    return tabs


def suppress(n: int | None) -> int | None:
    return None if n is None or 0 < n < K else n


def aggregates(records, result, inventory, labels_cfg, config) -> dict:
    people, acts, review = result["people"], result["activities"], result["review"]
    kept = [r for r in records if not r.excluded]
    by_label = defaultdict(lambda: {"people": set(), "activities": 0, "status": Counter()})
    for a in acts:
        d = by_label[a["label"]]
        d["people"].add(a["person_id"])
        d["activities"] += 1
        d["status"][a["status"]] += 1
    labels = sorted(by_label)
    label_people = {lbl: by_label[lbl]["people"] for lbl in labels}
    overlap = [[suppress(len(label_people[a] & label_people[b])) for b in labels] for a in labels]
    combos = Counter(" + ".join(p["labels"]) for p in people)
    years = defaultdict(lambda: defaultdict(set))
    for a in acts:
        if a["activity_year"]:
            years[a["activity_year"]][labels_cfg.get(a["label"], {}).get("domain", a["label"])].add(a["person_id"])
    # Journeys across roles, by first year in each.
    first = defaultdict(dict)
    for a in acts:
        if a["activity_year"]:
            f = first[a["person_id"]]
            f[a["label"]] = min(f.get(a["label"], 9999), a["activity_year"])
    def journey(a, b):
        return sum(1 for f in first.values() if a in f and b in f and f[a] <= f[b])
    journeys = [
        ("Master mentee → Master mentor", "MASTER_MENTEE", "MASTER_MENTOR"),
        ("PhD mentee → PhD mentor", "PHD_MENTEE", "PHD_MENTOR"),
        ("Master mentee → PhD mentee", "MASTER_MENTEE", "PHD_MENTEE"),
        ("Mentee → management", "MASTER_MENTEE", "MANAGEMENT_MEMBER"),
        ("Event participant → mentee", "EVENT_PARTICIPANT", "MASTER_MENTEE"),
        ("Mentor → event speaker", "MASTER_MENTOR", "EVENT_SPEAKER"),
        ("Management candidate → member", "MANAGEMENT_CANDIDATE", "MANAGEMENT_MEMBER"),
    ]
    anomalies = defaultdict(lambda: {"count": 0, "by_source": Counter()})
    for r in records:
        for a in set(r.anomalies):
            anomalies[a]["count"] += 1
            anomalies[a]["by_source"][r.source] += 1
    return {
        "kpis": {
            "sources_configured": sum(1 for s in inventory if s["status"] != "archived"),
            "sources_read": sum(1 for s in inventory if s["status"] == "read"),
            "sources_archived": sum(1 for s in inventory if s["status"] == "archived"),
            "records": len(records), "excluded": len(records) - len(kept), "people": len(people), "activities": len(acts),
            "merged_records": len(kept) - len(people), "review_items": len(review),
            "with_phone": sum(1 for p in people if p["phone"]), "multi_role": sum(1 for p in people if len(p["labels"]) > 1),
        },
        "labels": [{"label": lbl, **{k: v for k, v in labels_cfg.get(lbl, {}).items()},
                    "people": suppress(len(by_label[lbl]["people"])), "activities": suppress(by_label[lbl]["activities"]),
                    "status": {k: suppress(v) for k, v in by_label[lbl]["status"].items()}} for lbl in labels],
        "overlap": {"labels": labels, "matrix": overlap},
        "combinations": [{"labels": c, "people": n} for c, n in combos.most_common(15) if n >= K],
        "years": [{"year": y, **{d: suppress(len(ids)) for d, ids in sorted(doms.items())}} for y, doms in sorted(years.items())],
        "journeys": [{"name": n, "from": a, "to": b, "people": suppress(journey(a, b))} for n, a, b in journeys],
        "anomalies": [{"rule": k, "severity": P.ANOMALY_INFO[k][0], "description": P.ANOMALY_INFO[k][1],
                       "action": P.ANOMALY_INFO[k][2], "count": v["count"], "by_source": dict(v["by_source"])}
                      for k, v in sorted(anomalies.items(), key=lambda kv: (["error", "warn", "info"].index(P.ANOMALY_INFO[kv[0]][0]), -kv[1]["count"]))],
        "review": dict(Counter(r["type"] for r in review)),
        "sources": [{k: v for k, v in s.items() if k != "header"} for s in inventory],
        "not_used": config.get("not_used", []),
        "rules": {"key": "normalized email (Gmail dots and +tags removed)", "min_group_size": K,
                  "no_auto_merge": ["same phone", "same name", "mentor and mentee in the same year"]},
    }


def write_tables(con, records, result, inventory) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS people")
    con.execute("""CREATE OR REPLACE TABLE people.records (source VARCHAR, sheet_row BIGINT, label VARCHAR, status VARCHAR,
                   year INTEGER, event VARCHAR, email_raw VARCHAR, email VARCHAR, full_name VARCHAR, phone VARCHAR,
                   anomalies VARCHAR, excluded BOOLEAN, person_id VARCHAR)""")
    insert_many(con, "INSERT INTO people.records VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", [
        [r.source, r.sheet_row, r.label, r.status, r.year, r.event, None if r.email_raw is None else str(r.email_raw),
         r.email, r.name, r.phone, ", ".join(sorted(set(r.anomalies))), r.excluded,
         None if r.excluded or not r.email else P.person_id(r.email)] for r in records])
    con.execute("""CREATE OR REPLACE TABLE people.people (person_id VARCHAR, full_name VARCHAR, email VARCHAR, email_key VARCHAR, other_emails VARCHAR,
                   phone VARCHAR, linkedin VARCHAR, years VARCHAR, first_year INTEGER, last_year INTEGER, labels VARCHAR,
                   n_records INTEGER, n_sources INTEGER, name_variants VARCHAR, review_ids VARCHAR)""")
    review_by_person = defaultdict(list)
    for rv in result["review"]:
        for pid in rv["person_ids"]:
            review_by_person[pid].append(rv["review_id"])
    insert_many(con, "INSERT INTO people.people VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", [
        [p["person_id"], p["full_name"], p["email"], p["email_key"], ", ".join(p["raw_emails"]), p["phone"], p["linkedin"],
         ", ".join(map(str, p["years"])), p["first_year"], p["last_year"], ", ".join(p["labels"]), p["n_records"],
         p["n_sources"], " | ".join(p["name_variants"]), ", ".join(review_by_person[p["person_id"]])] for p in result["people"]])
    con.execute("""CREATE OR REPLACE TABLE people.activities (activity_id VARCHAR, person_id VARCHAR, full_name VARCHAR,
                   email VARCHAR, activity_year INTEGER, label VARCHAR, domain VARCHAR, education_level VARCHAR, role VARCHAR,
                   status VARCHAR, event VARCHAR, sources VARCHAR)""")
    return_rows = []
    for a in result["activities"]:
        info = LABELS.get(a["label"], {})
        return_rows.append([a["activity_id"], a["person_id"], a["full_name"], a["email"], a["activity_year"], a["label"],
                            info.get("domain"), info.get("education_level"), info.get("role"), a["status"], a["event"],
                            ", ".join(sorted(a["sources"]))])
    insert_many(con, "INSERT INTO people.activities VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", return_rows)
    con.execute("""CREATE OR REPLACE TABLE people.anomalies AS
                   SELECT source, sheet_row, unnest(string_split(anomalies, ', ')) AS rule, label, year, email_raw, full_name, excluded
                   FROM people.records WHERE anomalies <> ''""")
    con.execute("""CREATE OR REPLACE TABLE people.review (review_id VARCHAR, type VARCHAR, person_ids VARCHAR, detail VARCHAR,
                   suggestion VARCHAR, decision VARCHAR)""")
    insert_many(con, "INSERT INTO people.review VALUES (?,?,?,?,?,'')", [
        [r["review_id"], r["type"], ", ".join(r["person_ids"]), r["detail"], r["suggestion"]] for r in result["review"]])
    con.execute("CREATE OR REPLACE TABLE people.sources (key VARCHAR, title VARCHAR, label VARCHAR, status VARCHAR, rows BIGINT, records BIGINT, excluded BIGINT, error VARCHAR)")
    insert_many(con, "INSERT INTO people.sources VALUES (?,?,?,?,?,?,?,?)", [
        [s["key"], s["title"], s["label"], s["status"], s.get("rows", 0), s.get("records", 0), s.get("excluded", 0), s.get("error")]
        for s in inventory])


def insert_many(con, sql: str, rows) -> None:
    """executemany that accepts no rows (an archived or empty source leaves a table empty)."""
    rows = list(rows)
    if rows:
        con.executemany(sql, rows)


def pairing_tabs(pairings: list[dict]) -> list[dict]:
    """The tabs the pairing sources need: the pairs, and the id lookup tabs (key__mentor, key__mentee)."""
    out = []
    for s in pairings:
        out.append({"key": s["key"], "spreadsheet_id": s["spreadsheet_id"], "tab": s["tab"]})
        for side, lk in (s.get("lookups") or {}).items():
            out.append({"key": f"{s['key']}__{side}", "spreadsheet_id": s["spreadsheet_id"], "tab": lk["tab"]})
    return out


def write_detect(con, records, dups: list[dict], result: dict) -> None:
    con.execute("ALTER TABLE people.records ADD COLUMN IF NOT EXISTS dummy_probability DOUBLE")
    con.execute("ALTER TABLE people.records ADD COLUMN IF NOT EXISTS dummy_level VARCHAR")
    con.execute("ALTER TABLE people.records ADD COLUMN IF NOT EXISTS dummy_reasons VARCHAR")
    con.execute("CREATE TEMP TABLE _scores (source VARCHAR, sheet_row BIGINT, p DOUBLE, lvl VARCHAR, why VARCHAR)")
    insert_many(con, "INSERT INTO _scores VALUES (?,?,?,?,?)", [
        [r.source, r.sheet_row, round(r.dummy_p, 4), A.level(r.dummy_p), "; ".join(label for _, label, _ in r.dummy_reasons)] for r in records])
    con.execute("""UPDATE people.records AS t SET dummy_probability = s.p, dummy_level = s.lvl, dummy_reasons = s.why
                   FROM _scores s WHERE t.source = s.source AND t.sheet_row = s.sheet_row""")
    con.execute("DROP TABLE _scores")
    con.execute("""CREATE OR REPLACE TABLE people.anomalies AS
                   SELECT source, sheet_row, unnest(string_split(anomalies, ', ')) AS rule, label, year, email_raw, full_name, excluded,
                          dummy_probability FROM people.records WHERE anomalies <> ''""")
    people = {p["person_id"]: p for p in result["people"]}
    con.execute("""CREATE OR REPLACE TABLE people.duplicate_candidates (probability DOUBLE, type VARCHAR, reasons VARCHAR, person_a VARCHAR,
                   name_a VARCHAR, email_a VARCHAR, person_b VARCHAR, name_b VARCHAR, email_b VARCHAR, name_similarity DOUBLE, review_id VARCHAR)""")
    insert_many(con, "INSERT INTO people.duplicate_candidates VALUES (?,?,?,?,?,?,?,?,?,?,?)", [
        [d["probability"], d["type"], "; ".join(f"{label} ({w:+.1f})" for _, label, w in d["reasons"]), d["a"], people[d["a"]]["full_name"],
         people[d["a"]]["email"], d["b"], people[d["b"]]["full_name"], people[d["b"]]["email"], d["name_similarity"], d["review_id"]]
        for d in dups])


def write_gold(con, built: dict, mentorships: list[dict]) -> None:
    gold = built["gold"]
    cols = list(gold[0].keys()) if gold else ["person_id"]
    types = {bool: "BOOLEAN", int: "INTEGER"}
    sample = gold[0] if gold else {}
    defs = ", ".join(f'"{c}" {types.get(type(sample.get(c)), "VARCHAR")}' for c in cols)
    con.execute(f"CREATE OR REPLACE TABLE people.gold_people ({defs})")
    if gold:
        insert_many(con, f"INSERT INTO people.gold_people VALUES ({','.join('?' * len(cols))})", [[g[c] for c in cols] for g in gold])
    names = {g["person_id"]: (g["full_name"], g["email"]) for g in gold}
    con.execute("""CREATE OR REPLACE TABLE people.mentorships (mentorship_id VARCHAR, program VARCHAR, year INTEGER, mentor_id VARCHAR,
                   mentor_name VARCHAR, mentor_email VARCHAR, mentee_id VARCHAR, mentee_name VARCHAR, mentee_email VARCHAR,
                   "group" VARCHAR, match VARCHAR, source VARCHAR)""")
    insert_many(con, "INSERT INTO people.mentorships VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", [
        [m["mentorship_id"], m["program"], m["year"], m["mentor_id"], *names.get(m["mentor_id"], (None, None)),
         m["mentee_id"], *names.get(m["mentee_id"], (None, None)), m["group"], m["match"], m["source"]] for m in mentorships])
    con.execute("""CREATE OR REPLACE TABLE people.events (event_id VARCHAR, event_name VARCHAR, event_year INTEGER,
                   participants INTEGER, speakers INTEGER, committee INTEGER)""")
    insert_many(con, "INSERT INTO people.events VALUES (?,?,?,?,?,?)", [
        [e["event_id"], e["event_name"], e["event_year"], e["participants"], e["speakers"], e["committee"]] for e in built["events"]])
    con.execute("""CREATE OR REPLACE TABLE people.graph_nodes (node_id VARCHAR, node_type VARCHAR, label VARCHAR, properties VARCHAR)""")
    insert_many(con, "INSERT INTO people.graph_nodes VALUES (?,?,?,?)", [
        [n["node_id"], n["node_type"], n["label"], json.dumps({k: v for k, v in n.items() if k not in ("node_id", "node_type", "label")})]
        for n in built["nodes"]])
    con.execute("""CREATE OR REPLACE TABLE people.graph_edges (src VARCHAR, dst VARCHAR, edge_type VARCHAR, year INTEGER, properties VARCHAR)""")
    insert_many(con, "INSERT INTO people.graph_edges VALUES (?,?,?,?,?)", [
        [e["src"], e["dst"], e["edge_type"], e.get("year"), json.dumps({k: v for k, v in e.items() if k not in ("src", "dst", "edge_type", "year")})]
        for e in built["edges"]])


GOLD_TABLES = ("gold_people", "mentorships", "events", "graph_nodes", "graph_edges")
LABELS: dict = {}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixtures", help="folder of spreadsheet JSON fixtures instead of Google")
    parser.add_argument("--out", default=str(ROOT / "site" / "data"))
    parser.add_argument("--lakehouse", help="local lakehouse folder when no Shared Drive is configured")
    args = parser.parse_args()

    platform = yaml.safe_load((ROOT / "config" / "platform.yml").read_text())
    config = yaml.safe_load((ROOT / "config" / "people.yml").read_text())["people"]
    LABELS.update(config["labels"])
    # config/people_sources_state.yml: archived sources are not read (listed as archived everywhere); sheets connected
    # from the site are sources like any other; sheets in preview are read but kept out of people gold.
    state = people_sources.load_state()
    archived = state["archived"]
    all_sources, all_pairings = config["sources"] + people_sources.added_sources(state, "connected"), config.get("pairings", [])
    candidates = people_sources.added_sources(state, "preview")
    config["sources"] = [s for s in all_sources if s["key"] not in archived]
    config["pairings"] = [s for s in all_pairings if s["key"] not in archived]
    archived_entries = [{"key": s["key"], "title": s.get("title", s["key"]), "label": s.get("label") or f"{s.get('program')}_PAIRING",
                         "spreadsheet_id": s.get("spreadsheet_id"), "tab": s.get("tab"), "status": "archived", "rows": 0,
                         "archived": archived[s["key"]], "pairing": s in all_pairings, **({"added": s["added"]} if s.get("added") else {})}
                        for s in all_sources + all_pairings if s["key"] in archived]
    pin = os.environ.get("SITE_PIN", "").strip()
    sealer = Sealer(pin)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    previous_dir = os.environ.get("PREVIOUS_DIR")
    previous_runs, previous_doc, previous_brand = [], {}, {}
    if previous_dir and (Path(previous_dir) / "people.json").exists():
        try:
            previous_doc = unseal(json.loads((Path(previous_dir) / "people.json").read_text()), pin)
            previous_runs = previous_doc.get("runs", [])
        except Exception:
            print("warning: could not open previous people.json, starting fresh", file=sys.stderr)
    if previous_dir and (Path(previous_dir) / "brand.json").exists():
        try:
            previous_brand = unseal(json.loads((Path(previous_dir) / "brand.json").read_text()), pin)
        except Exception:
            print("warning: could not open previous brand.json, logos are fetched again", file=sys.stderr)
    # An archived source is not read, so what restoring it would bring back comes from the last run that read it.
    last_seen = {s["key"]: s for s in (previous_doc.get("sources") or []) + ((previous_doc.get("gold") or {}).get("mentorship") or {}).get("sources", [])}
    for e in archived_entries:
        old = last_seen.get(e["key"]) or {}
        if old.get("status") == "read":
            e["last_read"] = {"at": previous_doc.get("generated_at"), "rows": old.get("rows"), "records": old.get("records"),
                              "links": old.get("links"), "impact": old.get("impact")}
        elif old.get("last_read"):
            e["last_read"] = old["last_read"]

    run = {"run_id": (f"{os.environ['GITHUB_RUN_ID']}.{os.environ.get('GITHUB_RUN_ATTEMPT', '1')}"
                      if os.environ.get("GITHUB_RUN_ID") else f"local-{int(time.time())}-{os.getpid()}"),
           "run_number": os.environ.get("GITHUB_RUN_NUMBER"), "trigger": os.environ.get("GITHUB_EVENT_NAME", "local"),
           "actor": os.environ.get("GITHUB_ACTOR", os.environ.get("USER", "local")), "started_at": P.utcnow(),
           "environment": active_environment(platform)[0]}
    if os.environ.get("GITHUB_RUN_ID"):
        run["url"] = f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/{os.environ.get('GITHUB_REPOSITORY', '')}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
    tasks, started, failed, payload, directory, brand_doc, service_account = [], time.monotonic(), None, None, None, None, None
    max_year = datetime.now(timezone.utc).year + 1
    min_year = int(config.get("min_year", 2015))

    def step(key, fn, *a):
        t0 = time.monotonic()
        item = {"key": key, "status": "running"}
        tasks.append(item)
        try:
            res = fn(*a)
            item["status"] = "succeeded"
            return res
        except Exception as error:
            item.update({"status": "failed", "detail": f"{type(error).__name__}: {error}"})
            raise
        finally:
            item["duration_ms"] = int((time.monotonic() - t0) * 1000)

    con = duckdb.connect()
    try:
        google = None
        raw_key = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
        if raw_key and not args.fixtures:
            google = GoogleSource(json.loads(raw_key))
            service_account = google.account
        folder = platform.get("storage", {}).get("shared_drive_folder_id", "")
        if google and folder:
            storage = DriveStorage(google.drive, folder)
            writer = GoogleSheets(google.drive, google.sheets, storage)
        else:
            storage = LocalStorage(Path(args.lakehouse or ROOT / "build" / "lakehouse"))
            writer = LocalSheets(Path(args.lakehouse) / "sheets") if args.lakehouse else None
        run["storage"] = storage.kind

        def read():
            wanted = config["sources"] + candidates + pairing_tabs(config.get("pairings", []))
            if args.fixtures:
                return read_fixtures(Path(args.fixtures), wanted)
            if google is None:
                raise RuntimeError("GOOGLE_SERVICE_ACCOUNT_JSON is not set")
            return read_google(google, wanted)
        tabs = step("read", read)
        records, inventory = step("normalize", P.run_checks, config["sources"], tabs, config["columns"], min_year, max_year,
                                  config.get("attributes", {}))
        # Sheets connected from the site say so wherever sources are listed.
        from_site = {s["key"]: s["added"] for s in config["sources"] if s.get("added")}
        for e in inventory:
            if e["key"] in from_site:
                e["added"] = from_site[e["key"]]
        inventory += [e for e in archived_entries if not e["pairing"]]
        result = step("resolve", P.resolve, records)

        places_cfg = yaml.safe_load((ROOT / "config" / "places.yml").read_text())

        def gold():
            places = G.Places(places_cfg)
            links, pair_inventory = G.read_pairings(config.get("pairings", []), tabs, result, records)
            pair_inventory += [{**e, "program": e["label"].split("_")[0], "year": None, "links": 0} for e in archived_entries if e["pairing"]]
            return G.build(records, result, links, places), links, pair_inventory
        built, links, pair_inventory = step("gold", gold)

        def detect():
            for r in records:
                r.dummy_p, r.dummy_reasons = A.dummy_score(r)
            dups = A.duplicate_candidates(result, records, {g["person_id"]: g for g in built["gold"]}, result["review"])
            summary = A.summary(records, inventory, dups)
            summary["unnamed"] = A.unnamed(records, result, inventory)
            return dups, summary
        dups, detector = step("detect", detect)

        def build():
            # What each source gives people gold: shown before a source is archived (People -> Sources).
            impact, pair_impact = people_impact.source_impact(records, links), people_impact.pairing_impact(links)
            for s in inventory:
                if s["status"] == "read":
                    s["impact"] = impact.get(s["key"]) or people_impact.no_impact()
            for s in pair_inventory:
                if s["status"] == "read":
                    s["impact"] = pair_impact.get(s["key"]) or {"pairs_lost": 0, "mentors_unpaired": 0, "mentees_unpaired": 0}
            doc = aggregates(records, result, inventory, config["labels"], config)
            # Sheets in preview: read and checked like a source, never merged; only what connecting them would change.
            cand_records, cand_inventory = P.run_checks(candidates, tabs, config["columns"], min_year, max_year, config.get("attributes", {}))
            for r in cand_records:
                r.dummy_p, r.dummy_reasons = A.dummy_score(r)
            doc["candidates"] = []
            for c, entry in zip(candidates, cand_inventory):
                entry["added"] = c["added"]
                if entry["status"] == "read":
                    rows = tabs.get(c["key"]) or []
                    hr = int(c.get("header_row", 1))
                    entry["impact"] = people_impact.candidate_impact(
                        [r for r in cand_records if r.source == c["key"]], result,
                        [str(h) for h in rows[hr - 1]] if len(rows) >= hr else [], entry.get("mapped_columns"))
                doc["candidates"].append(entry)
            return doc
        payload = step("build", build)
        payload["gold"] = G.site_aggregates(built, links, pair_inventory, K)
        # Flags: country name -> ISO code (site/assets/flags). Logos: one sealed file, fetched here, never in the browser.
        payload["countries"] = {c: v["iso"].lower() for c, v in places_cfg.get("countries", {}).items() if v.get("iso")}
        uni_names = Counter(u for g in built["gold"] for u in {g["institution"], g["target_university"]} if u)
        try:
            brand_doc = brand.build(dict(uni_names), previous_brand,
                                    fetch=bool(config.get("university_logos", True)) and not args.fixtures and os.environ.get("BRAND_FETCH", "1") != "0")
        except Exception as error:  # logos are decoration: never fail the dataset for them
            print(f"warning: university logos not refreshed: {type(error).__name__}: {error}", file=sys.stderr)
            brand_doc = {**{"universities": {}, "logos": {}, "checked": {}}, **{k: v for k, v in previous_brand.items() if k in ("universities", "logos", "checked")},
                         "stats": {"universities": len(uni_names), "matched": 0, "domains": 0, "with_logo": len(previous_brand.get("logos") or {}),
                                   "names_with_logo": 0, "fetched_now": 0, "not_found_now": 0, "waiting": 0}}
        payload["brand"] = brand_doc["stats"]
        unnamed_rows = detector["unnamed"].pop("rows")
        payload["detector"] = detector
        directory = G.directory(built, links, result["review"], dups, records, {s["key"]: s["title"] for s in inventory}, unnamed_rows) \
            if config.get("publish_directory") else None

        def store():
            write_tables(con, records, result, inventory)
            write_gold(con, built, links)
            write_detect(con, records, dups, result)
            sizes = {f"people.{t}": lakehouse.save(con, storage, "people", t)
                     for t in ("records", "people", "activities", "anomalies", "review", "sources", "duplicate_candidates") + GOLD_TABLES}
            link = None
            if writer is not None:
                tabs_out = {
                    "Gold": table(con, "SELECT * FROM people.gold_people ORDER BY full_name NULLS LAST"),
                    "Mentorships": table(con, "SELECT * FROM people.mentorships ORDER BY program, year, mentor_name, mentee_name"),
                    "Events": table(con, "SELECT * FROM people.events ORDER BY event_year DESC, participants DESC"),
                    "Dummy check": table(con, """SELECT round(dummy_probability * 100) AS dummy_pct, dummy_level, dummy_reasons, source, sheet_row,
                                                 full_name, email_raw, excluded FROM people.records WHERE dummy_probability >= 0.5
                                                 ORDER BY dummy_probability DESC, source, sheet_row"""),
                    "Duplicate check": table(con, """SELECT round(probability * 100) AS same_person_pct, type, reasons, name_a, email_a, name_b,
                                                     email_b, person_a, person_b, review_id FROM people.duplicate_candidates ORDER BY probability DESC"""),
                    "People": table(con, "SELECT * FROM people.people ORDER BY full_name NULLS LAST"),
                    "Activities": table(con, "SELECT * FROM people.activities ORDER BY person_id, activity_year, label"),
                    "Anomalies": table(con, "SELECT * FROM people.anomalies ORDER BY excluded DESC, rule, source, sheet_row"),
                    "Review": table(con, "SELECT * FROM people.review ORDER BY review_id"),
                    "Sources": table(con, "SELECT * FROM people.sources"),
                    "About": (["item", "value"], [["run_id", run["run_id"]], ["generated_at", run["started_at"]],
                              ["person key", "normalized email (Gmail dots and +tags removed); person_id is stable per email"],
                              ["not merged automatically", "same phone, same name, mentor and mentee in the same year: see Review"],
                              ["Review.decision", "note your decision here; to merge, fix the email in the source sheet (this tab is rewritten each run)"],
                              ["labels", "from [Data-020] glossary; MASTER_* mirror PHD_* until the glossary defines them"],
                              ["Gold", "one row per person: roles, where they live (city, province, island region), birth place, study and target country, institution, events attended, mentees mentored"],
                              ["Mentorships", "mentor-mentee pairs from the pairing sheets; match = how each side was found (email, phone, name)"],
                              ["Dummy check", "rows with a dummy-data probability of 50% or more, with the signals behind each score (estimates: check before deleting)"],
                              ["Duplicate check", "pairs of people that may be one person, with a probability and its signals; never merged automatically"],
                              ["graph", "people.graph_nodes and people.graph_edges in the lakehouse (SQL editor): ATTENDED, SPOKE_AT, MENTORED, LIVES_IN, BORN_IN, STUDIED_IN, TARGETS, STUDIED_AT, HAS_ROLE"]]),
                }
                link = writer.upsert("outputs", "PEOPLE", tabs_out)
            return {"bytes": sizes, "sheet": link, "kind": storage.kind}
        stored = step("store", store)
        payload["outputs"] = {"sheet": stored["sheet"], "storage": stored["kind"]}
        payload["catalog"] = people_catalog.build(con, bool(config.get("publish_directory")))
        payload["lineage"] = people_lineage.build(inventory, pair_inventory, records, result, built, links, config, payload["outputs"])
        run["status"] = "succeeded" if all(s["status"] in ("read", "archived") for s in inventory) else "partial"
        run["summary"] = {k: payload["kpis"][k] for k in ("records", "excluded", "people", "merged_records", "review_items", "sources_read")}
        run["summary"]["mentorships"] = len(links)
        run["summary"].update({"university_logos": brand_doc["stats"]["with_logo"], "sheets_in_preview": len(candidates)})
        run["summary"].update({"dummy_likely": detector["dummy"]["likely"], "dummy_suspicious": detector["dummy"]["suspicious"],
                               "duplicate_pairs_50": detector["duplicates"]["likely"] + detector["duplicates"]["suspicious"],
                               "duplicate_pairs_80": detector["duplicates"]["likely"], "people_without_name": detector["unnamed"]["people"]})
    except Exception as error:
        failed = error
        run.update({"status": "failed", "error": f"{type(error).__name__}: {error}"})
    finally:
        con.close()

    run["finished_at"] = P.utcnow()
    run["duration_s"] = round(time.monotonic() - started, 1)
    done = {t["key"] for t in tasks}
    run["tasks"] = tasks + [{"key": k, "status": "skipped"} for k in TASK_KEYS if k not in done and k != "publish"]
    run["tasks"].append({"key": "publish", "status": "succeeded" if payload else "skipped"})
    runs = ([run] + previous_runs)[:MAX_RUNS]
    if payload is None and previous_dir and (Path(previous_dir) / "people.json").exists():
        try:  # keep the last good aggregates, only the run history changes
            payload = unseal(json.loads((Path(previous_dir) / "people.json").read_text()), pin)
        except Exception:
            payload = None
    env_name, env = active_environment(platform)
    doc = {**(payload or {}), "generated_at": run["finished_at"], "runs": runs,
           "workflow": {"repository": platform["github"]["repository"], "file": "people.yml",
                        "environment": env_name, "environment_label": env["label"],
                        # Who a new sheet must be shared with (shown in "Connect a spreadsheet").
                        "service_account": service_account or (payload or {}).get("workflow", {}).get("service_account")}}
    (out / "people.json").write_text(json.dumps(sealer.seal(doc)))
    # Names for the tree view: a separate sealed file, written only when the run succeeded (a failed run
    # keeps the last one) and removed when publishing is switched off.
    dir_path = out / "people_directory.json"
    if not config.get("publish_directory"):
        dir_path.unlink(missing_ok=True)
    elif payload is not None and not failed and directory is not None:
        dir_path.write_text(json.dumps(sealer.seal({**directory, "generated_at": run["finished_at"]})))
    # University logos: written when the run succeeded; a failed run keeps the file that is already published.
    if brand_doc is not None and not failed:
        (out / "brand.json").write_text(json.dumps(sealer.seal({**brand_doc, "generated_at": run["finished_at"]})))

    kb_path = out / "knowledge.json"
    if payload and kb_path.exists():
        try:
            kb = unseal(json.loads(kb_path.read_text()), pin)
            kb["passages"] = knowledge.with_people(kb["passages"], doc)
            kb_path.write_text(json.dumps(sealer.seal(kb)))
        except Exception as error:
            print(f"warning: knowledge base not updated: {error}", file=sys.stderr)
    print(json.dumps({k: run.get(k) for k in ("status", "summary", "duration_s", "error")}))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
