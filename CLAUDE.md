# IM Data Platform: notes for AI assistants and contributors

- **Environment: DEV.** `config/platform.yml` → `environment: dev`. Do not point anything at prd without the team.
- **Data sources follow `docs/DATA_SOURCE_RULES.md`.** Every new source must show on every page (Workspace, Catalog,
  Jobs, Job Runs, Ingestion, Governance, Quality, Dashboards / People, SQL editor, search, Ask). Pages read only the
  files the runs publish; never hard-code a list of sources in the site. `tests/test_source_coverage.py` enforces it.
- Two jobs deploy one site: `pipeline.yml` (registered sheets) and `people.yml` (people dataset). Each carries the
  other's published files; a new page must read both.
- People sources are added and removed with the impact shown first (People → Sources): removed sources are archived,
  not deleted; new sheets are read in preview before they are connected. State: `config/people_sources_state.yml`,
  changed only by the Manage people sources workflow. `pipeline/people_impact.py` computes the numbers; tests check
  they match the next run.
- Countries need an `iso` code in `config/places.yml` (flag in `site/assets/flags`); universities get their website,
  country and logo through `config/universities.yml`. Logos are fetched by the job into the sealed `brand.json`,
  never by the browser.
- Exports are built in the browser (`buildXlsx` in `site/assets/app.js`); text cells are never written as formulas.
- Never commit rows, exports or screenshots of real data. Test fixtures are invented.
- Run `pytest -q tests` before pushing.
