# Big Data Pipeline – Swiss public transport punctuality

Exam project for **Algorithms and Data Structures for Big Data** (Università Niccolò Cusano).

End-to-end batch pipeline (ingestion, storage, processing, analytics) built with Apache Spark and MongoDB. It analyses the punctuality of Swiss public transport from the official actual-data records.

![Pipeline](docs/5_1_pipeline.png)

## Data

| Dataset | Content | Used in the project |
|---|---|---|
| [Ist-Daten](https://data.opentransportdata.swiss/dataset/ist-daten-v2) | every stop of every journey, with scheduled and actual times (one CSV per day) | 7 days, 2026-10-28 → 2026-11-03: about 4 GB, 16.7 million rows |
| [Service Points v2](https://data.opentransportdata.swiss/dataset/service-point-v2) | reference list of all stops, with country and canton | version of 2026-12-30: 61,496 rows, 26 MB |

Source: [opentransportdata.swiss](https://opentransportdata.swiss), open use, the source must be cited.

The portal keeps daily files online only for a limited time. The exact files used here are published, unchanged, in the GitHub release [`data-v1`](https://github.com/nello0503/bigdata-project/releases/tag/data-v1), and `config/` points to them.

## Questions

| | Question | Technique |
|---|---|---|
| Q1 | Stops with the highest average delay, by transport mode | top N per group (window function) |
| Q2 | Train operators: journeys, punctuality, cancellations | multiple aggregations and join |
| Q3 | Train punctuality by canton | broadcast join with a second dataset |
| Q4 | Train punctuality by hour, weekdays and weekend | time fields and aggregation |
| Q5 | Delay gained or recovered along the journey | window function on each journey |

## Requirements

- Linux, or Windows with WSL2
- Java 17, Python 3.10+ with `venv`
- Docker with Docker Compose (for MongoDB)
- About 6 GB of free disk space

## Setup

```bash
git clone https://github.com/nello0503/bigdata-project.git
cd bigdata-project
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python src/test_spark.py            # checks that Java, Spark and Parquet work
```

## Running the pipeline

From the project folder, with the virtual environment active:

```bash
python src/ingest.py                # 1. download the source files (about 4 GB)
python src/convert_parquet.py       # 2. CSV -> Parquet, partitioned by day
python src/process.py               # 3. cleaning and delay computation
python src/prepare_reference.py     # 4. service points: 8 useful columns, Parquet
python src/queries.py               # 5. questions Q1-Q5

docker compose up -d                # 6. start MongoDB
python src/load_mongodb.py          # 7. load the results (7 collections, 151 documents)
python src/demo_mongodb.py          # 8. example queries on the results
python src/demo_mongodb.py ZH       #    same, for another canton
```

Every step can be re-run: `ingest.py` skips the files already downloaded, the other steps overwrite their output. To stop MongoDB: `docker compose down` (the data is kept in a volume).

**Check the downloaded files** against the original ones:

```bash
sha256sum -c config/checksums.sha256
```

**Use other days:** replace the links in `config/sources.txt` with those of the days to analyse, remove the old CSV files from `data/raw/`, and run the pipeline again. No code change is needed.

**Optional scripts:**

```bash
python src/plots.py                 # figures of the report (Q3 and Q4)
python src/checks.py                # data-quality checks and detail figures quoted in the report
python src/explore.py               # first exploration of one daily file
python src/benchmark_formats.py     # CSV vs Parquet: disk space and query time
```

## Project structure

```
config/               source lists and checksums of the original files
src/                  pipeline scripts and experiments
docs/                 diagrams, figures and experiment outputs
docker-compose.yml    MongoDB
note.md               technical notes (decisions and numbers)
data/                 data lake, not versioned
  raw/                landing area: original CSV files (reference/ for the service points)
  parquet/            same content in Parquet, partitioned by day
  processed/          cleaned data and service points
  results/            one or two small tables per question
```

## Author

Aniello Matrisciano
