# Things only YOU can do (about 60-90 minutes total)

Everything else is already built and tested. Work top to bottom.

## A. On your laptop (10 min) - Week 4 deliverables
1. `python -m venv .venv` -> activate -> `pip install -r requirements.txt`
2. `python src/ingest.py --feed 2.5_day --max-events 25`  
   This creates **real** JSON files in `landing_zone/` - commit one or two as your "sample ingested JSON file". (The synthetic files in `tests/sample_data/` are only for the automated tests; their metadata says "SAMPLE DATA".)
3. `python src/load_raw.py` then `python src/transform_star.py` to see your live data flow through the local 3NF + star tables, and `pytest -q` to run the tests.
4. Fill in your name in `README.md`.

## B. GitHub (5 min)
1. Create a new empty repo (e.g. `quake-weather-pipeline`), then:  
   `git init && git add . && git commit -m "Track A pipeline" && git branch -M main && git remote add origin <your-repo-url> && git push -u origin main`
2. Commit a few times with meaningful messages (the brief says "commit frequently").

## C. Databricks Free Edition (30-45 min) - Week 5 deliverables
1. **Get the code into the workspace:** Workspace -> Create -> *Git folder* -> paste your repo URL.  
   (Fallback: import each file in `src/databricks/` via Workspace -> Import.)
2. Open `00_setup` -> Run all. It creates `workspace.quake_weather` and the landing Volume.
3. **Test internet access:** open `01_ingest_to_landing` -> Run all.
   - Works -> great, continue.
   - Network/403 error -> Free Edition limits outbound internet. Use the fallback: Catalog -> `workspace` -> `quake_weather` -> `landing` Volume -> upload the JSON files from your local `landing_zone/usgs` into `usgs/` and `landing_zone/weather` into `weather/`. Then the other notebooks work identically. (Mention this limitation in your video.)
4. Run `02_bronze`, `03_silver`, `04_gold_star_schema`, `05_quality_checks` in order. All checks should say PASS.
5. **Create the job:** Jobs & Pipelines -> Create job -> add 6 tasks (type *Notebook*) in the order shown in `resources/databricks_job.json`, each depending on the previous one; set the `01` task parameters (`feed`, `min_magnitude`, `max_events`) and retries = 2; add a schedule (hourly). Click *Run now* once and confirm it succeeds.  
   (Quickest alternative: Databricks CLI `databricks jobs create --json @resources/databricks_job.json` after replacing `<YOUR_EMAIL>`.)
6. **Build the dashboard:** Dashboards -> Create dashboard -> Data tab -> add each query from `sql/dashboard_queries.sql` as a dataset -> add widgets (counters, bar, point map, table). Publish. Take a screenshot into `docs/`.
7. Take screenshots of: job run graph, the Catalog tables, the dashboard -> save in `docs/screenshots/`.

## D. Demo video (20 min)
Follow `docs/demo_script.md`. Upload (YouTube unlisted / Drive / whatever your course asks) and paste the link into the README.

## E. Quick sanity points
* Don't commit secrets. Neither API needs a key; if you ever add one use `dbutils.secrets` / env vars.
* If Free Edition shows "serverless compute only" for jobs, that's fine - the job JSON omits clusters on purpose.
* Be upfront in the video about any Free Edition limits you hit (e.g. blocked outbound internet).
