# PROCESS

## Architecture

I first tried downloading the BLS files locally and that worked. When I tried the same thing from Databricks Free Edition it didn't, because BLS rejects requests coming from it (it looks like a bot to them). So I couldn't pull the data from inside a notebook or pipeline, and I moved the sourcing step to GitHub Actions instead. A small Python script (`ingest/ingest.py`) runs on a schedule, downloads everything from the BLS `pr` folder plus the population API, and uploads it to a Databricks Volume using the Databricks SDK. I send a User-Agent with a contact email, which is what the BLS access policy asks for. The email is stored as a GitHub secret so it isn't in the repo.

I didn't want to hardcode filenames or re-download everything each time. So the script reads BLS's directory listing on every run and works out what's there. It keeps a manifest file in the Volume with the modified time, size and a SHA-256 hash for each file. If a file looks the same, it's skipped. If the listing changed but the hash didn't, nothing gets uploaded. If BLS removes a file, I keep my copy and just mark it as removed in the manifest. The manifest is saved even if the run fails halfway, so a retry doesn't start over. I also added retries with backoff, a short pause between downloads, and a concurrency lock in the workflow so two runs can't overwrite the manifest at the same time.

Bronze is the files loaded as tables with almost no changes. Every column stays a string. I only trim the column names (BLS headers have trailing spaces), snake_case the population columns (Delta rejects "Nation ID"), and add `_source_file` and `_ingested_at`. The expectations here only drop rows I can't use at all, meaning a null series_id, year or period. I used materialized views rather than streaming tables because the files are small and BLS replaces them whole.

Silver is where I clean things up. I trim the padded values, cast year and value with `try_cast` so a bad value becomes null and gets dropped instead of crashing the run, check the period codes, and remove duplicates. I also added an `is_quarter` flag for Q01 to Q04. That matters because Q05 in this data is the annual average, not a fifth quarter, and it shouldn't be added in with the real quarters.

Gold has one table per question. Population stats for 2013 to 2018 give the mean and standard deviation (I show both sample and population std dev, with sample as the main number). Best year per series sums Q01 to Q04 per year and takes the top year, with ties going to the most recent year, and uses `series_title` as the readable label. The third table is series PRS30006032 for Q01 by year, left joined to population so years without a population number stay in with a null.

I wrote all three in SQL and in PySpark. SQL is the primary one feeding Gold because these are all simple filter, aggregate and window queries and SQL is easiest for an analyst to read. The PySpark versions live in `gold_alt_pyspark.py` and write `*_pyspark` tables, so I can compare them with an EXCEPT query.
I used genie to compare my results with bronze tables to gold tables.

Bronze, Silver and Gold are in separate schemas (`rearc.bronze`, `rearc.silver`, `rearc.gold`), and the catalog and schema names are pipeline parameters so dev and prod don't need code changes.

Deployment: the repo is a Databricks Asset Bundle (`databricks.yml`) with a dev and a prod target. It defines the pipeline and a job that refreshes it. Dev uses separate schemas (`dev_bronze`, `dev_silver`, `dev_gold`) so I can test without touching the real tables, and prod uses `bronze`, `silver` and `gold`. A GitHub Actions workflow (`deploy.yml`) validates the bundle on every pull request, and on a push to `main` it validates again and deploys to prod. The prod deploy goes through a GitHub environment with a required reviewer, so nothing reaches prod without an approval click. The workflow can also be started by hand for dev or prod, and can run the pipeline after deploying. A client team gets the workspace set up by forking the repo, adding the Databricks host and token as secrets, and running the workflow. Dev and prod share one raw Volume because Free Edition only gives me one workspace, which is fine since the raw files are the same source data either way. Free Edition also has no service principals, so the runs use my own identity. For a client I'd use a service principal that can only deploy this bundle and write to the one Volume.

I also added a read-only access setup for analysts (`governance/grants.sql`). They get USE CATALOG, USE SCHEMA and SELECT on the gold schema only, and nothing on bronze, silver or the raw Volume. On top of Gold I built a Genie space (`genie/genie_space.md` has the instructions I gave it). The instructions say that Q05 is the annual average and is never summed with the quarters, and that an incomplete year shows `n_quarters` below 4. After pointing Genie at Gold, it reports 283 series, with 10 of them peaking in 2022, which matches the Gold table.

One thing I noticed in the question 3 output: the population API has no value for 2020 or for 2025 and 2026, so those years show a null population. The left join keeps those years in instead of dropping them.

## Trade-offs and what I'd do next

Right now ingestion logs in with a personal access token. For a real client I'd use a service principal with OAuth that can only write to this one Volume.

Uploads overwrite files in place, so if the pipeline ran in the middle of an upload it could read a half-written file. I'd fix that by uploading to a temp name and renaming, or by only starting the pipeline after ingestion finishes.

The Bronze tables recompute fully every run. That's fine at a few MB, but with much more data I'd switch the data table to Auto Loader with dated copies of each file, which would also give me history. Overwriting a changed file loses the old version, and a real client would probably want that kept.

For schema drift, new columns would show up in Bronze on their own, but Silver picks columns by name, so I'd add a check that alerts when columns appear or disappear. For monitoring I'd alert on a failed workflow (GitHub also pauses scheduled workflows after 60 days of no repo activity), on high expectation drop rates, and on stale `_ingested_at` values. The ingestion script also parses an HTML listing with a regex, which will break if BLS changes the page. It fails loudly, but someone would still need to fix it.

For access control I'd give a read-only analyst group SELECT on the gold schema only, and keep Bronze, Silver and the raw Volume to engineers. Cost should be small for this size, and I'd only run the pipeline when ingestion actually lands new files.

A few choices I'd check with the client: leaving out Q05, sample vs population std dev, the tie-break toward the latest year, and how to treat the current year when it's incomplete.

## AI usage

I used Claude for most of the drafting: the ingestion script, the GitHub workflow, the pipeline code in SQL and PySpark, and a first draft of these notes. I ran everything myself in Databricks, and I looked at the raw files (headers, padding, the population JSON keys) before trusting any assumption in the code.

Things I had to catch or fix along the way:

- The pipeline failed on the population table with `DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES` because of the "Nation ID" column. The fix was renaming columns to snake_case.
- In review we found that renaming columns with `toDF()` could drop the hidden `_metadata` column I use for `_source_file`, so I changed it to capture that column first.
- The AI said the SDK upload was atomic, and that was wrong. I corrected it and listed it above as something to fix.
- When I built a Genie space on the Bronze tables, its answers for best year didn't match my Gold table. The SQL Genie wrote used `period LIKE 'Q%'`, which pulls in Q05. See below.

The definitions (leaving out Q05, std dev type, tie-breaks) were decisions I made, not something I just accepted.

## Retrospective

The hardest part was getting "quarter" right. The BLS data includes Q05, the annual average, and if you include it the best year changes for a lot of the % change series. I only caught it because the Genie space gave a different distribution than my Gold table. I compared the two by recomputing from Bronze both ways (on the Bronze version, about 28 series had 2022 as their best year and about 32 had 2021, while Gold has 10 and 11), and the cause was Q05. The BLS period lookup table says what Q05 means, and that's the kind of thing I should have read first.

Second hardest was ingestion that is safe to re-run. The source only gives you a text listing, so deciding what "already ingested" means, and still recovering from a failure partway through, took the most thought.

The third was all the small raw-data problems: padded keys and values, padded headers, and a JSON key Delta wouldn't accept. None of it was visible until the first real run.
