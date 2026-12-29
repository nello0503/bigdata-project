# Big Data Pipeline – Swiss public transport punctuality

Exam project for **Algorithms and Data Structures for Big Data** (Università Niccolò Cusano).

End-to-end batch pipeline (ingestion, storage, processing, analytics) built with Apache Spark, analysing the punctuality of Swiss public transport from the official actual-data records.

## Dataset

**Ist-Daten (actual data)** – published daily by Open Data Mobility Switzerland.
Each daily file contains every stop of every journey operated on one day, with scheduled and actual arrival/departure times.

- Dataset page: https://data.opentransportdata.swiss/dataset/ist-daten-v2
- Period used: 7 days, 2026-10-28 → 2026-11-03 (about 4 GB of CSV, ~16.7 million rows)
- License: open use, the source must be cited

The exact files used are listed in `config/sources.txt`. Daily files stay online only for a limited period: older days are available in the historical archive of the portal.

## Architecture

ELT pipeline over a local data lake with three zones:

```
config/sources.txt
      │
      ▼  src/ingest.py           Extract + Load
data/raw/          CSV, unchanged (landing area)
      │
      ▼  src/convert_parquet.py  Transform: format only
data/parquet/      Parquet, partitioned by operating day
      │
      ▼  src/process.py          Transform: cleaning, delay computation
data/processed/    clean data with delay and punctuality columns
      │
      ▼  src/queries.py          Analytics (in progress)
data/results/      one small table per analysis question
```

## Requirements

- Linux or Windows with WSL2
- Java 17
- Python 3 with `venv`
- Docker and Docker Compose (for the results database, in progress)

## Setup

```bash
git clone https://github.com/nello0503/bigdata-project.git
cd bigdata-project
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python src/test_spark.py        # checks that Java, Spark and Parquet work
```

## Running the pipeline

Run the steps in this order from the project folder, with the virtual environment active:

```bash
python src/ingest.py            # download the files in config/sources.txt (~4 GB)
python src/convert_parquet.py   # CSV -> Parquet, partitioned by day
python src/process.py           # cleaning and delay computation
python src/queries.py           # analysis questions Q1-Q5 (in progress)
```

Each step can be re-run: `ingest.py` skips files already downloaded, the other steps overwrite their output.

Optional experiments:

```bash
python src/explore.py           # first exploration of one daily file
python src/benchmark_formats.py # CSV vs Parquet: disk space and query time
```

## Project structure

```
config/            sources.txt: list of daily files to download
data/              not versioned (data lake)
  raw/             landing area: original CSV files
  parquet/         same content in Parquet, partitioned by day
  processed/       cleaned data with delay columns
  results/         results of the analysis queries
src/               pipeline scripts and experiments
docs/              experiment outputs and diagrams
note.md            technical notes (decisions and numbers)
```

## Author

Aniello Matrisciano
