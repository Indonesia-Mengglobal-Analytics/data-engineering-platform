"""What each people source gives people gold, so the site can show the impact before a source is removed or added.

Counts only, never names. Three questions are answered here:

  source_impact     "what happens if this source is archived?"  for every source that was read
  pairing_impact    the same for a pairing sheet (mentor-mentee pairs)
  candidate_impact  "what happens if this new sheet is connected?"  for a sheet in preview (people_sources.py)

A person leaves people gold only when every one of their records comes from the source; people who are also in
another source stay, and may lose a role. The numbers are what the next run would produce, to the row.
"""

from __future__ import annotations

from collections import Counter, defaultdict

import people as P
from people_gold import event_key


def _kept(records) -> dict[str, list]:
    by_pid: dict[str, list] = defaultdict(list)
    for r in records:
        if not r.excluded and r.email:
            by_pid[P.person_id(r.email)].append(r)
    return by_pid


def no_impact() -> dict:
    """A source that was read and gave nothing (empty tab, or every row left out)."""
    return {"records": 0, "people": 0, "people_removed": 0, "people_kept": 0, "people_losing_role": 0, "roles_lost": {},
            "removed_by_role": {}, "pairs_lost": 0, "events_removed": 0, "attendance": 0}


def source_impact(records, links: list[dict]) -> dict[str, dict]:
    """source key -> what people gold loses when the source is no longer read."""
    by_pid = _kept(records)
    out: dict[str, dict] = defaultdict(lambda: {**no_impact(), "roles_lost": Counter(), "removed_by_role": Counter()})
    only: dict[str, set] = defaultdict(set)
    events: dict[tuple, set] = defaultdict(set)
    for pid, recs in by_pid.items():
        labels: dict[str, set] = defaultdict(set)
        for r in recs:
            labels[r.source].add(r.label)
            out[r.source]["records"] += 1
            if r.label.startswith("EVENT_") and r.event:
                events[(event_key(r.event), r.year)].add(r.source)
                out[r.source]["attendance"] += 1
        for s, mine in labels.items():
            d = out[s]
            d["people"] += 1
            if len(labels) == 1:
                d["people_removed"] += 1
                only[s].add(pid)
                d["removed_by_role"].update(mine)
                continue
            d["people_kept"] += 1
            lost = mine - set().union(*(v for k, v in labels.items() if k != s))
            if lost:
                d["people_losing_role"] += 1
                d["roles_lost"].update(lost)
    for srcs in events.values():
        if len(srcs) == 1:
            out[next(iter(srcs))]["events_removed"] += 1
    for s, gone in only.items():
        out[s]["pairs_lost"] = sum(1 for m in links if m["mentor_id"] in gone or m["mentee_id"] in gone)
    return {s: {**d, "roles_lost": dict(d["roles_lost"]), "removed_by_role": dict(d["removed_by_role"])} for s, d in out.items()}


def pairing_impact(links: list[dict]) -> dict[str, dict]:
    """pairing key -> the pairs it holds, and the mentors and mentees who have no pair without it."""
    mentees_of: dict[str, set] = defaultdict(set)
    mentors_of: dict[str, set] = defaultdict(set)
    for m in links:
        mentees_of[m["mentor_id"]].add(m["source"])
        mentors_of[m["mentee_id"]].add(m["source"])
    out: dict[str, dict] = defaultdict(lambda: {"pairs_lost": 0, "mentors_unpaired": 0, "mentees_unpaired": 0})
    for m in links:
        out[m["source"]]["pairs_lost"] += 1
    for srcs in mentees_of.values():
        if len(srcs) == 1:
            out[next(iter(srcs))]["mentors_unpaired"] += 1
    for srcs in mentors_of.values():
        if len(srcs) == 1:
            out[next(iter(srcs))]["mentees_unpaired"] += 1
    return dict(out)


def candidate_impact(candidate_records, result: dict, header: list[str] | None = None, mapped: dict | None = None) -> dict:
    """What connecting a sheet in preview would add: new people, people already known, roles they gain, rows left out."""
    known = {p["person_id"]: set(p["labels"]) for p in result["people"]}
    labels: dict[str, set] = defaultdict(set)
    excluded_why: Counter = Counter()
    usable = 0
    for r in candidate_records:
        if r.excluded or not r.email:
            excluded_why.update(a for a in set(r.anomalies) if a in P.EXCLUDING)
            continue
        usable += 1
        labels[P.person_id(r.email)].add(r.label)
    new = {pid for pid in labels if pid not in known}
    gaining = {pid: labels[pid] - known[pid] for pid in labels if pid in known and labels[pid] - known[pid]}
    used = {v for v in (mapped or {}).values() if v}
    return {
        "records": len(candidate_records), "usable": usable, "excluded": len(candidate_records) - usable,
        "excluded_why": dict(excluded_why), "people": len(labels), "people_added": len(new),
        "people_known": len(labels) - len(new), "people_gaining_role": len(gaining),
        "roles_gained": dict(Counter(lbl for lost in gaining.values() for lbl in lost)),
        "added_by_role": dict(Counter(lbl for pid in new for lbl in labels[pid])),
        "dummy_likely": sum(1 for r in candidate_records if r.dummy_p >= 0.8),
        "columns_used": {k: v for k, v in (mapped or {}).items() if v},
        "columns_unused": [h for h in (header or []) if str(h).strip() and h not in used][:40],
        "has_email_column": bool((mapped or {}).get("email")),
    }
