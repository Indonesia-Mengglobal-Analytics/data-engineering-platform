"""Adding and removing people sources with the impact shown first, and the flags and university logos.

The promise on People -> Sources is that the numbers shown before a change are what the next run produces. The
end-to-end tests here make the change and compare. All data is invented.
"""

import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipeline"))

import brand  # noqa: E402
import people as P  # noqa: E402
import people_gold as G  # noqa: E402
import people_impact as I  # noqa: E402
import people_sources as S  # noqa: E402
from seal import unseal  # noqa: E402

PIN = "123456789012"
FIXTURES = ROOT / "tests" / "fixtures" / "people"
NEW_SHEET = "1NEWsheetInventedForTests0000000000000000000"


def rec(source, email, label, event=None, year=2024, name="Some Person"):
    r = P.Record(source=source, sheet_row=2, label=label, status="", email_raw=email, name_raw=name, phone_raw=None, year=year, event=event)
    P.check(r, 2015, 2030)
    return r


# ---------------------------------------------------------------- impact numbers

def test_removing_a_source_counts_who_leaves_and_who_loses_a_role():
    records = [
        rec("s1", "only@kampus.id", "MASTER_MENTEE"),                                    # only in s1: leaves
        rec("s1", "both@kampus.id", "MASTER_MENTEE"), rec("s2", "both@kampus.id", "MASTER_MENTOR"),   # stays, loses mentee
        rec("s1", "same@kampus.id", "MASTER_MENTEE"), rec("s2", "same@kampus.id", "MASTER_MENTEE"),   # stays, loses nothing
        rec("s1", "test@test.com", "MASTER_MENTEE"),                                     # dummy: never counted
        rec("s3", "only@kampus.id", "EVENT_PARTICIPANT", event="Webinar A"), rec("s3", "guest@kampus.id", "EVENT_PARTICIPANT", event="Webinar A"),
    ]
    links = [{"mentor_id": P.person_id("guest@kampus.id"), "mentee_id": P.person_id("both@kampus.id"), "source": "pairs"}]
    out = I.source_impact(records, links)
    # "only" is also in s3, so nobody is only in s1.
    assert out["s1"]["people"] == 3 and out["s1"]["people_removed"] == 0 and out["s1"]["people_kept"] == 3
    assert out["s1"]["people_losing_role"] == 2 and out["s1"]["roles_lost"] == {"MASTER_MENTEE": 2}
    assert out["s1"]["records"] == 3                                                    # the dummy row is not a record of anyone
    assert out["s2"]["people_removed"] == 0 and out["s2"]["roles_lost"] == {"MASTER_MENTOR": 1}
    assert out["s3"]["people_removed"] == 1 and out["s3"]["removed_by_role"] == {"EVENT_PARTICIPANT": 1}
    assert out["s3"]["events_removed"] == 1 and out["s3"]["attendance"] == 2
    assert out["s3"]["pairs_lost"] == 1                                                 # the guest mentors someone
    assert I.pairing_impact(links) == {"pairs": {"pairs_lost": 1, "mentors_unpaired": 1, "mentees_unpaired": 1}}


def test_connecting_a_sheet_counts_new_people_known_people_and_rows_left_out():
    result = {"people": [{"person_id": P.person_id("known@kampus.id"), "labels": ["MASTER_MENTEE"]},
                         {"person_id": P.person_id("mentor@kampus.id"), "labels": ["MASTER_MENTOR"]}]}
    cand = [rec("new", "known@kampus.id", "MASTER_MENTEE"), rec("new", "mentor@kampus.id", "MASTER_MENTEE"),
            rec("new", "fresh@kampus.id", "MASTER_MENTEE"), rec("new", "Fresh@Kampus.id", "MASTER_MENTEE"),   # same person twice
            rec("new", None, "MASTER_MENTEE"), rec("new", "not an email", "MASTER_MENTEE")]
    out = I.candidate_impact(cand, result, ["Email", "Full Name", "Shoe size"], {"email": "Email", "full_name": "Full Name", "phone": None})
    assert (out["records"], out["usable"], out["excluded"]) == (6, 4, 2)
    assert out["excluded_why"] == {"missing_email": 1, "invalid_email": 1}
    assert (out["people"], out["people_added"], out["people_known"], out["people_gaining_role"]) == (3, 1, 2, 1)
    assert out["roles_gained"] == {"MASTER_MENTEE": 1} and out["added_by_role"] == {"MASTER_MENTEE": 1}
    assert out["columns_unused"] == ["Shoe size"] and out["has_email_column"] is True
    assert I.candidate_impact([], result, [], {"email": None})["has_email_column"] is False


# ---------------------------------------------------------------- the CLI behind the site buttons

def test_preview_connect_discard(tmp_path, monkeypatch):
    monkeypatch.setenv("PEOPLE_SOURCES_STATE", str(tmp_path / "state.yml"))
    link = f"https://docs.google.com/spreadsheets/d/{NEW_SHEET}/edit#gid=0"
    assert S.main(["preview", "--sheet", "not a link", "--tab", "Sheet1", "--label", "MASTER_MENTEE"]) == 2
    assert S.main(["preview", "--sheet", link, "--tab", "", "--label", "MASTER_MENTEE"]) == 2
    assert S.main(["preview", "--sheet", link, "--tab", "Sheet1", "--label", "NOT_A_LABEL"]) == 2
    assert S.main(["preview", "--sheet", link, "--tab", "Sheet1", "--label", "EVENT_PARTICIPANT"]) == 2      # needs the event column
    assert S.main(["preview", "--sheet", link, "--tab", "Sheet1", "--label", "MASTER_MENTEE", "--year", "1999"]) == 2
    assert not (tmp_path / "state.yml").exists()                                        # a refused request changes nothing
    assert S.main(["preview", "--sheet", link, "--tab", "Sheet1", "--label", "MASTER_MENTEE", "--year", "2026",
                   "--title", "Mentee 2026", "--actor", "hani"]) == 0
    st = S.load_state()
    (key, entry), = st["added"].items()
    assert key == "site_mentee_2026" and entry["stage"] == "preview" and entry["spreadsheet_id"] == NEW_SHEET and entry["by"] == "hani"
    assert key not in S.known_keys(state=st)                                            # not a source yet
    assert S.main(["preview", "--sheet", NEW_SHEET, "--tab", "Sheet1", "--label", "MASTER_MENTEE"]) == 2     # the same tab twice
    assert [s["key"] for s in S.added_sources(st, "preview")] == [key] and S.added_sources(st, "connected") == []
    src = S.as_source(key, entry)
    assert src["label"] == "MASTER_MENTEE" and src["year"] == 2026 and src["selected_column"] == "is_selected_mentee"
    assert S.main(["connect", "no_such_key"]) == 2
    assert S.main(["connect", key, "--actor", "hani"]) == 0
    st = S.load_state()
    assert st["added"][key]["stage"] == "connected" and key in S.known_keys(state=st)
    assert S.main(["archive", key, "--reason", "wrong sheet"]) == 0                     # a connected sheet is a source like any other
    assert S.main(["discard", key]) == 0
    assert S.load_state() == {"archived": {}, "added": {}}
    assert S.main(["discard", "mentee_2024"]) == 2                                      # config sources are archived, never discarded


def test_inputs_are_validated_not_trusted():
    assert S.spreadsheet_id(f"https://docs.google.com/spreadsheets/u/0/d/{NEW_SHEET}/edit") == NEW_SHEET
    assert S.spreadsheet_id("https://evil.example/x?d=1") is None and S.spreadsheet_id("../../etc/passwd") is None
    wf = (ROOT / ".github" / "workflows" / "people-sources.yml").read_text()
    run_blocks = re.findall(r"run: \|\n((?:\s{10,}.*\n)+)", wf)
    assert run_blocks and not any("${{" in block for block in run_blocks), "workflow inputs must reach the shell as env vars only"


# ---------------------------------------------------------------- end to end: the numbers shown are the numbers that happen

def run_people(tmp_path, name, fixtures, state=None, previous=None):
    out = tmp_path / name
    env = {**{k: v for k, v in os.environ.items() if not k.startswith("GITHUB_")}, "SITE_PIN": PIN,
           "PEOPLE_SOURCES_STATE": str(state or tmp_path / "empty_state.yml")}
    if previous:
        env["PREVIOUS_DIR"] = str(previous)
    res = subprocess.run([sys.executable, str(ROOT / "pipeline" / "people_build.py"), "--fixtures", str(fixtures),
                          "--lakehouse", str(tmp_path / f"lake_{name}"), "--out", str(out)], env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stderr
    return unseal(json.loads((out / "people.json").read_text()), PIN), out


@pytest.fixture(scope="module")
def baseline(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("base")
    doc, out = run_people(tmp, "base", FIXTURES)
    return doc, out, tmp


def test_archive_impact_is_what_the_next_run_does(baseline, tmp_path):
    base, base_out, _ = baseline
    src = {s["key"]: s for s in base["sources"]}
    key = max((k for k, s in src.items() if s["status"] == "read"), key=lambda k: src[k]["impact"]["people_removed"])
    impact = src[key]["impact"]
    assert impact["people_removed"] > 0 and impact["people"] == impact["people_removed"] + impact["people_kept"]
    state = tmp_path / "state.yml"
    S.save_state({"archived": {key: {"at": "2026-11-01T00:00:00Z", "by": "tester", "reason": "test", "title": src[key]["title"]}}, "added": {}}, state)
    off, _ = run_people(tmp_path, "off", FIXTURES, state, previous=base_out)
    assert off["kpis"]["people"] == base["kpis"]["people"] - impact["people_removed"]
    assert off["kpis"]["records"] == base["kpis"]["records"] - src[key]["rows"]
    # Restoring: the archived source carries the numbers of the last run that read it.
    archived = next(s for s in off["sources"] if s["key"] == key)
    assert archived["status"] == "archived" and archived["last_read"]["impact"] == impact and archived["last_read"]["rows"] == src[key]["rows"]
    # ... and keeps them on later runs, when the previous run no longer read it.
    later, _ = run_people(tmp_path, "later", FIXTURES, state, previous=tmp_path / "off")
    assert next(s for s in later["sources"] if s["key"] == key)["last_read"]["impact"] == impact


def test_pairing_sheet_impact(baseline):
    base = baseline[0]
    pairs = base["gold"]["mentorship"]["sources"]
    assert pairs and all(s["impact"]["pairs_lost"] == s["links"] for s in pairs if s["status"] == "read")


def test_sheet_in_preview_is_read_but_not_merged_until_connected(baseline, tmp_path):
    base = baseline[0]
    fixtures = tmp_path / "fx"
    shutil.copytree(FIXTURES, fixtures)
    known = json.loads((FIXTURES / "all_time.json").read_text())["tabs"]["Mentee"]
    email_col = [h.lower() for h in known[0]].index("email")
    rows = [["Email", "Full Name", "Batch", "Shoe size"]]
    rows += [[f"baru.orang{i}@kampus-uji.ac.id", f"Orang Baru {'ABCDEFG'[i]}", "2026", "42"] for i in range(7)]
    rows += [[r[email_col], "Sudah Ada", "2026", "40"] for r in known[1:4]]
    rows += [["", "Tanpa Email", "2026", ""], ["test@test.com", "Test Test", "2026", ""]]
    (fixtures / "new_sheet.json").write_text(json.dumps({"spreadsheet_id": NEW_SHEET, "title": "Mentee 2026", "tabs": {"Form": rows}}))
    state = tmp_path / "state.yml"
    env = {"PEOPLE_SOURCES_STATE": str(state)}
    cli = lambda *a: subprocess.run([sys.executable, str(ROOT / "pipeline" / "people_sources.py"), *a], env={**os.environ, **env}, capture_output=True, text=True)  # noqa: E731
    assert cli("preview", "--sheet", NEW_SHEET, "--tab", "Form", "--label", "MASTER_MENTEE", "--title", "Mentee 2026", "--actor", "hani").returncode == 0

    preview, _ = run_people(tmp_path, "preview", fixtures, state)
    assert preview["kpis"]["people"] == base["kpis"]["people"] and preview["kpis"]["records"] == base["kpis"]["records"]
    assert [s["key"] for s in preview["sources"]] == [s["key"] for s in base["sources"]]         # not a source, not in lineage
    cand, = preview["candidates"]
    impact = cand["impact"]
    assert cand["status"] == "read" and cand["added"]["by"] == "hani" and cand["added"]["stage"] == "preview"
    assert (impact["records"], impact["usable"], impact["people_added"], impact["people_known"]) == (12, 10, 7, 3)
    assert impact["excluded_why"] == {"missing_email": 1, "dummy_email": 1} or sum(impact["excluded_why"].values()) >= 2
    assert impact["columns_unused"] == ["Shoe size"] and impact["columns_used"]["email"] == "Email"
    assert preview["runs"][0]["summary"]["sheets_in_preview"] == 1

    assert cli("connect", cand["key"]).returncode == 0
    connected, out = run_people(tmp_path, "connected", fixtures, state)
    assert connected["kpis"]["people"] == base["kpis"]["people"] + impact["people_added"]          # exactly what was shown
    added = next(s for s in connected["sources"] if s["key"] == cand["key"])
    assert added["status"] == "read" and added["added"]["stage"] == "connected" and connected["candidates"] == []
    assert added["impact"]["people_removed"] == impact["people_added"]                            # and removable again, same count
    assert any(n["id"] == f"src:{cand['key']}" for n in connected["lineage"]["nodes"])
    # The directory says which sources each person is in (the site lists who a change affects).
    d = unseal(json.loads((out / "people_directory.json").read_text()), PIN)
    at = d["source_keys"].index(cand["key"])
    col = d["fields"].index("sources")
    assert sum(1 for p in d["people"] if p[col] == [at]) == impact["people_added"]
    assert all(all(0 <= i < len(d["source_keys"]) for i in p[col]) for p in d["people"])

    # A sheet the service account cannot open is shown with the reason, and nothing else changes.
    S.save_state({"archived": {}, "added": {"site_gone": {"spreadsheet_id": "1" * 44, "tab": "X", "label": "PHD_MENTOR", "stage": "preview",
                                                             "title": "Gone", "at": "2026-11-01T00:00:00Z", "by": "t"}}}, state)
    gone, _ = run_people(tmp_path, "gone", fixtures, state)
    assert gone["candidates"][0]["status"] == "unreachable" and gone["candidates"][0]["error"] and "impact" not in gone["candidates"][0]
    assert gone["kpis"]["people"] == base["kpis"]["people"] and gone["runs"][0]["status"] == base["runs"][0]["status"]


# ---------------------------------------------------------------- flags

def test_every_country_has_a_code_and_a_flag(baseline):
    places = yaml.safe_load((ROOT / "config" / "places.yml").read_text())
    flags = {f.stem for f in (ROOT / "site" / "assets" / "flags").glob("*.svg")}
    assert len(flags) > 240 and (ROOT / "site" / "assets" / "flags" / "LICENSE").exists()
    for country, v in places["countries"].items():
        assert isinstance(v.get("iso"), str) and re.fullmatch(r"[A-Z]{2}", v["iso"]), f"{country}: iso must be a quoted two-letter code"
        assert v["iso"].lower() in flags, f"no flag for {country} ({v['iso']})"
    published = baseline[0]["countries"]
    assert published["Indonesia"] == "id" and published["Norway"] == "no" and set(published) == set(places["countries"])
    aliases = [a for v in places["countries"].values() for a in v["aliases"]]
    assert len(aliases) == len(set(aliases)), "one alias, one country"
    assert G.Places(places).match("Oslo, Norwegia")["country"] == "Norway" and G.Places(places).match("Kamboja")["country"] == "Cambodia"


# ---------------------------------------------------------------- universities and logos

def test_university_database_is_consistent():
    cfg = yaml.safe_load((ROOT / "config" / "universities.yml").read_text())["universities"]
    flags = {f.stem for f in (ROOT / "site" / "assets" / "flags").glob("*.svg")}
    names, domains = {}, {}
    for name, v in cfg.items():
        assert brand.DOMAIN.match(v["domain"]), name
        assert isinstance(v["country"], str) and v["country"].lower() in flags, f"{name}: country must be a quoted ISO code with a flag"
        assert domains.setdefault(v["domain"], name) == name, f"{v['domain']} is listed twice"
        for a in [name, *v.get("aliases", [])]:
            assert names.setdefault(brand.norm(a), name) == name, f"'{a}' means two universities"
    for alias, canonical in G.UNIVERSITY_ALIASES.items():                              # the older alias list agrees with the database
        assert brand.db().canonical(canonical) == canonical, canonical
    assert (ROOT / "pipeline" / "data" / "world_universities.LICENSE.txt").exists()


@pytest.mark.parametrize("raw, name, domain, country", [
    ("UI", "Universitas Indonesia", "ui.ac.id", "ID"),
    ("university of indonesia", "Universitas Indonesia", "ui.ac.id", "ID"),
    ("unand", "Universitas Andalas", "unand.ac.id", "ID"),
    ("The London School of Economics and Political Science", "London School of Economics", "lse.ac.uk", "GB"),
    ("TU Delft", "Delft University of Technology", "tudelft.nl", "NL"),
    ("Universitas Islam Indonesia", "Universitas Islam Indonesia", "uii.ac.id", "ID"),
])
def test_university_names_become_one_campus_with_a_website(raw, name, domain, country):
    assert G.university(raw) == name
    assert brand.db().lookup(name) == {"domain": domain, "country": country}


def test_university_lookup_falls_back_to_the_world_list_and_never_guesses():
    hit = brand.db().lookup("Universitas Narotama")                                    # not curated, in the world list
    assert hit and hit["country"] == "ID" and brand.DOMAIN.match(hit["domain"])
    assert brand.db().lookup("Sekolah Tinggi Yang Tidak Ada") is None and brand.db().lookup("") is None
    assert G.university("Kampus Kecil Saya") == "Kampus Kecil Saya"                    # unknown names are kept as typed


PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 120


def test_logos_are_fetched_once_cached_and_never_trusted():
    calls = []

    def get(url):
        calls.append(url)
        if "ui.ac.id" in url and "google" in url:
            return PNG
        if "ox.ac.uk" in url and "duckduckgo" in url:
            return PNG
        if "itb.ac.id" in url:
            return b"<html>not an image</html>" * 10                                   # refused: not a raster image
        return None

    day = datetime(2026, 11, 1, tzinfo=timezone.utc)
    names = {"Universitas Indonesia": 50, "University of Oxford": 5, "Institut Teknologi Bandung": 9, "Kampus Yang Tidak Ada": 3}
    doc = brand.build(names, None, get=get, today=day)
    assert set(doc["universities"]) == {"Universitas Indonesia", "University of Oxford", "Institut Teknologi Bandung"}
    assert set(doc["logos"]) == {"ui.ac.id", "ox.ac.uk"} and doc["logos"]["ui.ac.id"].startswith("data:image/png;base64,")
    assert doc["stats"] == {"universities": 4, "matched": 3, "domains": 3, "with_logo": 2, "names_with_logo": 2, "fetched_now": 2,
                            "not_found_now": 1, "waiting": 0}
    assert all(u.startswith("https://") for u in calls)
    # Next day: nothing is fetched again (hits for 120 days, misses for 14).
    calls.clear()
    again = brand.build(names, doc, get=get, today=datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert calls == [] and again["logos"] == doc["logos"]
    # After 15 days the miss is tried again; a failed re-check of a hit keeps the logo we have.
    later = brand.build(names, doc, get=lambda url: None, today=datetime(2027, 6, 1, tzinfo=timezone.utc))
    assert later["logos"] == doc["logos"]
    # fetch=False (fixtures, tests, university_logos: false) never touches the network.
    offline = brand.build(names, None, get=lambda url: pytest.fail("no network in offline mode"), fetch=False)
    assert offline["logos"] == {} and len(offline["universities"]) == 3


def test_logo_bytes_are_checked():
    assert brand.sniff(PNG) == "image/png" and brand.sniff(b"\xff\xd8\xff\xe0" + b"0" * 80) == "image/jpeg"
    assert brand.sniff(b"<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>") is None      # no SVG, no HTML
    assert brand.fetch_logo("ui.ac.id", get=lambda url: PNG).startswith("data:image/png;base64,")
    assert brand.fetch_logo("ui.ac.id", get=lambda url: b"\x89PNG\r\n\x1a\n" + b"0" * (brand.MAX_LOGO_BYTES + 1)) is None    # too big
    assert brand.fetch_logo("localhost", get=lambda url: pytest.fail("not a public domain")) is None
    assert brand.fetch_logo("evil.com/?x=", get=lambda url: pytest.fail("not a domain")) is None


def test_brand_file_is_published_sealed_and_carried_by_both_workflows(baseline):
    doc, out, _ = baseline
    sealed = json.loads((out / "brand.json").read_text())
    assert sealed.get("sealed") == 1 and "universities" not in sealed                  # nothing readable without the PIN
    b = unseal(sealed, PIN)
    assert b["universities"] and b["logos"] == {} and doc["brand"]["matched"] == len(b["universities"])       # fixtures: no network
    for wf in ("pipeline.yml", "people.yml"):
        text = (ROOT / ".github" / "workflows" / wf).read_text()
        assert re.search(r"for f in [a-z_ ]*\bbrand\b", text), f"{wf} must carry brand.json across deploys"
    gov = {f["file"] for f in doc["catalog"]["governance"]["files"]}
    assert "brand.json" in gov


# ---------------------------------------------------------------- the site

def test_site_exports_a_real_spreadsheet_and_shows_impact_first():
    js = (ROOT / "site" / "assets" / "app.js").read_text()
    for needle in ('data-export="xlsx"', "async function buildXlsx", "xl/media/image1.png", "_xlnm._FilterDatabase", "plainCell(",   # workbook with logo, safe cells
                   "function removeImpactHtml", "function restoreImpactHtml", "function candidateImpactHtml", "function addSourceDialog",
                   "TREE.focus", "assets/flags/", "function loadBrand",
                   "const affected = (lay) =>", "TREE.follow", "Tree branches"):                    # People affected follows the open branches
        assert needle in js, needle
    assert "confirm(" not in js, "source changes use the impact dialog, not a bare confirm()"
    logo = (ROOT / "site" / "assets" / "logo.png").read_bytes()               # one file: sign-in, top bar, tab icon, tree root, workbook
    assert logo.startswith(b"\x89PNG") and len(logo) < 200_000
    html = (ROOT / "site" / "index.html").read_text()
    assert "assets/logo.png" in html and "logo.svg" not in html + js
