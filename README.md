# Citi Bike Data Pipeline

[![Tests](https://github.com/PratikMadnaik28/citibike-data-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/PratikMadnaik28/citibike-data-pipeline/actions/workflows/tests.yml)

An automated pipeline that collects live data from 2,520 Citi Bike stations, checks it, stores it in BigQuery and summarizes each station's day with PySpark. It runs entirely on free services.

**Question it answers:** which stations run out of bikes, and for how much of the day?

## How it works

```mermaid
flowchart LR
    A[Citi Bike live feed] --> B[Collect with Python]
    B --> C[Check every row with Pydantic]
    C --> D[(BigQuery: raw snapshots)]
    D --> E[7 data quality checks]
    D --> F[PySpark daily summary in Docker]
    F --> G[(BigQuery: station_daily)]
    H[Station names and locations] --> I[(BigQuery: stations)]
    D --> J[SQL views]
    I --> J
```

| Step | Tool | File |
|---|---|---|
| Collect and validate | Python, Pydantic | `src/collect.py` |
| Load and record each run | BigQuery | `src/pipeline.py` |
| Station names and locations | Python, BigQuery | `src/load_stations.py` |
| Data quality checks | SQL | `sql/quality_checks.sql`, `src/check_quality.py` |
| Daily summaries | PySpark, Docker | `src/daily_summary.py`, `Dockerfile` |
| Scheduling and tests | GitHub Actions, Pytest | `.github/workflows/`, `tests/` |

## Results

Measured over the first 24.5 hours, December 29 to 30, 2026.

| Measure | Result |
|---|---|
| Rows stored | 65,520 (26 snapshots of 2,520 stations) |
| Duplicate rows | 0 |
| Pipeline runs | 27: 26 loaded, 1 repeated snapshot skipped, 0 failed |
| Median time per run | 4.7 seconds |
| Automated tests | 22 |

**What the data shows**, from about 9 observed hours and 2,438 open stations:

- The average station was empty 4.0% of the time.
- 149 stations (6.1%) were empty at least 25% of the time.
- 184 stations (7.5%) were full at least 25% of the time, so riders could not return a bike there.
- Four stations had no bikes in any snapshot. The largest, Broadway & E 14 St, has 114 docks. The feed does not say why, so this could be a station problem and not high demand.

## Design decisions

- **Safe to run again.** Each snapshot has a fixed BigQuery job ID, so it cannot be loaded twice. This was tested for real when GitHub and my laptop collected the same snapshot at almost the same time: one loaded it and the other skipped it.
- **Bad data stops early.** Invalid rows are rejected. If more than 5% of a snapshot is invalid, the run stops and nothing is loaded.
- **Every run is recorded.** The `pipeline_runs` table stores the status, row counts and any error message, including for failed runs.
- **Time-weighted averages.** Snapshots do not arrive at even times. The PySpark job weights each reading by how long it lasted, up to 30 minutes, so gaps in the data do not distort the results.
- **No stored keys.** GitHub signs in to Google Cloud with Workload Identity Federation. The service account can write only to this project's dataset.

## Limits

- GitHub's free timer is not exact. It is set to every 15 minutes, but its first scheduled runs were 7 to 8 hours apart. A backup timer on my Mac (`scripts/mac_timer.sh`) fills the gaps while the Mac is awake. The median time between snapshots was 16 minutes and the longest gap was 472 minutes.
- The findings cover about one day in winter, so they do not describe a normal week or season.
- The BigQuery sandbox deletes data after 60 days.

## Run it yourself

You need Python 3.14, a Google Cloud project with the BigQuery sandbox (no payment card needed) and the `gcloud` tool.

The project ID `electricity-forecast-518920` appears in the SQL files and in `src/pipeline.py`. Replace it with your own first.

```bash
git clone https://github.com/PratikMadnaik28/citibike-data-pipeline.git
cd citibike-data-pipeline
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt pytest
gcloud auth application-default login

python src/run_sql.py sql/create_tables.sql   # create the tables
python src/load_stations.py                   # load station names
python src/pipeline.py                        # collect one snapshot
python src/check_quality.py                   # run the 7 checks
python src/run_sql.py sql/create_views.sql    # create the SQL views
```

Run the tests, which need no internet connection or Google Cloud account:

```bash
python -m pytest
```

This skips the 4 PySpark tests unless PySpark and Java are installed. To run all 22 tests in Docker:

```bash
docker build --target test -t citibike-test .
docker run --rm citibike-test
```

## Data source

Live station data from the public [Citi Bike GBFS feed](https://gbfs.citibikenyc.com/gbfs/en/station_status.json). This is a personal portfolio project and is not connected to Citi Bike or Lyft.
