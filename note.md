# Project Notes – Big Data Pipeline

Repository: https://github.com/nello0503/bigdata-project

## Development Environment

The project is developed on Windows through WSL2 (Windows Subsystem for Linux) running Ubuntu, on a PC with 16 GB of RAM. WSL2 runs a real Linux kernel: it avoids the known Spark/Hadoop compatibility issues on native Windows and reproduces the Linux environment typical of Big Data clusters. Compared to a traditional virtual machine, it allocates memory dynamically, leaving more resources available to Spark and to the containers.

| Component | Version | Role |
|---|---|---|
| Ubuntu (WSL2) | 26.04 | Linux environment |
| Java (OpenJDK) | 17.0.20.1 | Runtime required by Spark (JVM) |
| Python | 3.14.4 | Scripting language |
| PySpark | 4.3.0 | Distributed processing engine |
| pandas | 2.3.3 | Data exploration (< 3 for PySpark compatibility) |
| pyarrow | 26.0.0 | Parquet read/write |
| Docker | 29.9.2 | Service containerization |
| Docker Compose | 5.6.1 | Container orchestration |
| Git / GitHub | 2.53.0 | Version control |

## Design Rationale

- Docker: each service (storage, Spark, database) runs in a container with a pinned version, so the whole pipeline starts with a single command on any machine. This meets the reproducibility requirement.
- Spark: processes data in memory and in parallel; the same code runs locally and on a cluster, so the solution is ready to scale even if the current dataset is small.
- Python virtual environment + requirements.txt: pins library versions so that different runs produce the same results.
- pandas < 3: PySpark does not yet fully support pandas 3, so the version is pinned to avoid incompatibilities.
- Data excluded from the repository: datasets are not versioned because of their size; they are re-downloaded by the ingestion script from the original source, which is cited in the report.

## Repository Structure

~~~
bigdata-project/
├── data/raw/          downloaded data, never modified (data lake raw zone)
├── data/processed/    processed data in Parquet format
├── src/               ingestion, processing and query scripts
├── notebooks/         exploration and experiments
├── docs/              report and architecture diagrams
├── note.md            notes on design choices and rationale
└── requirements.txt   Python dependencies with pinned versions
~~~

## Environment Check

Tested with src/test_spark.py: creating a Spark DataFrame and writing it to Parquet completed successfully. Warnings about the loopback address and the native-hadoop library are expected in a local WSL environment and do not affect functionality.

## Issues Encountered

- Docker not available inside WSL: Docker Desktop was installed on Windows, but the `docker` command was not found in the Ubuntu distro. Fixed by enabling Settings → Resources → WSL Integration → Ubuntu in Docker Desktop.
- pandas 3 compatibility warning: running the Spark test printed a FutureWarning stating that PySpark does not yet fully support pandas >= 3.0.0. Fixed by downgrading with `pip install "pandas<3"` and updating requirements.txt.
- Docker Desktop must be running on Windows before using `docker` from the Ubuntu terminal, since the Docker engine runs in a separate WSL instance (docker-desktop) shared with the Ubuntu distro.
- Docker Desktop startup timeout (`HCS_E_CONNECTION_TIMEOUT`): the internal docker-desktop WSL instance did not respond. Fixed by running `wsl --shutdown`, updating WSL with `wsl --update` and restarting the PC.

## Dataset

- **Name:** Ist-Daten (actual data) – Swiss public transport
- **Publisher:** Open Data Mobility Switzerland (opentransportdata.swiss)
- **Dataset page:** https://data.opentransportdata.swiss/dataset/ist-daten-v2
- **File used:** 2026-10-31_istdaten.csv
- **Download URL:** https://data.opentransportdata.swiss/dataset/2091d9b2-8012-4d70-bf90-214ee6a9b458/resource/9f155590-7ca9-4e18-b292-f658fea49015/download/2026-10-31_istdaten.csv
- **License:** open use, source must be cited
- **Format:** CSV, `;` separator, UTF-8
- **Size:** 522 MB, 2,139,969 rows (one day of service), 22 columns

One file is published per day and contains every stop of every journey operated on that day (trains, buses, trams…), with scheduled and actual/forecast arrival and departure times. Daily files are only kept online for a limited period; older days are available in the historical archive.

### Main columns

| Column | Meaning |
|---|---|
| BETRIEBSTAG | Operating day |
| FAHRT_BEZEICHNER | Unique journey ID |
| BETREIBER_ABK / BETREIBER_NAME | Operator (e.g. SBB, DB) |
| PRODUKT_ID | Transport mode (Zug = train, Bus, Tram…) |
| LINIEN_TEXT / VERKEHRSMITTEL_TEXT | Line and service category (IC, IR, RE, S…) |
| ZUSATZFAHRT_TF | Extra journey not in timetable |
| FAELLT_AUS_TF | Journey cancelled |
| BPUIC / HALTESTELLEN_NAME | Stop code and name |
| ANKUNFTSZEIT / AN_PROGNOSE | Scheduled vs actual/forecast arrival |
| ABFAHRTSZEIT / AB_PROGNOSE | Scheduled vs actual/forecast departure |
| AN_PROGNOSE_STATUS / AB_PROGNOSE_STATUS | Quality of the actual time (REAL, PROGNOSE…) |
| DURCHFAHRT_TF | Pass-through without stopping |

Delay is computed as `AN_PROGNOSE - ANKUNFTSZEIT` (arrival) and `AB_PROGNOSE - ABFAHRTSZEIT` (departure).

### Data quality observations (first inspection)

- Separator is `;`, not `,`.
- Two timestamp formats: scheduled times as `dd.MM.yyyy HH:mm`, actual times as `dd.MM.yyyy HH:mm:ss`.
- Empty fields are expected: no arrival at the first stop, no departure at the last stop.
- Not all times are measured: the status columns distinguish real measurements (REAL) from forecasts (PROGNOSE). Delay analysis must state which statuses are included.
- Foreign stops are present (e.g. DB trains in Germany): a filter on Swiss stops may be needed.

## Analysis Questions

Definitions used throughout:
- Delay = actual/forecast time - scheduled time (AN_PROGNOSE - ANKUNFTSZEIT).
- Punctuality = share of arrivals with delay < 3 minutes (SBB definition).
- Journeys are counted as distinct FAHRT_BEZEICHNER, not as rows (one row = one journey at one stop).

1. **For each transport mode, which stops have the highest average arrival delay?**
   Top 5 stops per mode (train, bus, tram…), considering only stops with at least 50 arrivals, to exclude isolated cases.
   Columns: PRODUKT_ID, HALTESTELLEN_NAME, ANKUNFTSZEIT, AN_PROGNOSE.

2. **Which operator runs the most journeys, and are larger operators also more punctual?**
   For each operator: number of distinct journeys, average arrival delay and share of cancelled journeys.
   Columns: BETREIBER_ABK, FAHRT_BEZEICHNER, delay, FAELLT_AUS_TF.

3. **Which canton has the best punctuality score?**
   Punctuality per canton, with average delay and number of arrivals reported alongside. Requires a join with the official service points list (BPUIC -> municipality, canton). Rail services only; cantons below a minimum number of arrivals are excluded.

4. **How does punctuality change during the day?**
   Punctuality per hour of scheduled arrival, to compare peak hours (7-9, 17-19) with off-peak hours. Rail services only.
   Columns: ANKUNFTSZEIT (hour), delay.

5. **Does delay accumulate along a journey?**
   For each train journey, compares the delay at the first and at the last stop (stops ordered by scheduled time), and aggregates the difference by service category (IC, IR, RE, S…).
   Columns: FAHRT_BEZEICHNER, VERKEHRSMITTEL_TEXT, ANKUNFTSZEIT, ABFAHRTSZEIT, delay.

Scope decisions: see "Data Exploration" below.

## Data Exploration

Script: `src/explore.py` (PySpark, local mode). Full output: `docs/exploration_output.txt`.
Execution time on one daily file (522 MB): ~17 s.

### Volumes (one day, 2026-10-31)

| Metric | Value |
|---|---|
| Rows | 2,139,969 |
| Distinct journeys | 124,850 |
| Distinct stops | 40,808 |
| Operators | 137 |

One day already contains over 2 million rows: one year would be roughly 780 million rows, which justifies a distributed processing engine.

### Findings

- **Transport modes:** buses 80.4%, trams 10.8%, trains 8.0% (171,018 rows), plus metro, rack railway and boats.
- **Inconsistent values:** the same mode appears as `Bus` and `BUS` (12,352 rows), so PRODUKT_ID must be normalized before grouping.
- **Time status (train arrivals):** REAL 79.3%, NULL 8.2%, UNBEKANNT (unknown) 6.7%, PROGNOSE 5.7%. NULL status matches rows with no scheduled arrival (first stop of a journey, 14,847 rows), so it is expected. Among rows with an arrival time, about 87% are measured (REAL).
- **Country of the stop (trains):** Switzerland (UIC code 85) 91.8%; the rest are stops in Germany (80), Austria (81), France (87) and Italy (83), served by cross-border trains (ICE, TGV, TER, RB…).
- **Service categories (trains):** S 60.8%, R 20.0%, RE 6.2%, IR 5.3%, IC 2.0%, followed by foreign categories.
- **Flags (train rows):** 5,611 cancelled, 1,352 extra journeys, 118 pass-through. These are rows, not journeys: cancellation rates must be computed on distinct journeys.
- **Missing values (trains):** AN_PROGNOSE is empty in 26,293 rows vs 14,847 for ANKUNFTSZEIT: the difference corresponds to cancelled stops and stops without a reliable actual time.

### Scope decisions

1. **Delays are computed only on measured times** (status REAL); PROGNOSE and UNBEKANNT are excluded, losing about 13% of train arrivals in exchange for reliable values.
2. **Only Swiss stops** (BPUIC starting with 85) are analysed; foreign stops are kept in the raw zone.
3. **Cancelled journeys are excluded from delay statistics** and analysed separately as a cancellation rate.
4. **PRODUKT_ID is normalized to upper case** before any aggregation.

### REAL coverage by transport mode (2026-10-31, arrivals only)

| Mode | Arrivals | % REAL |
|---|---|---|
| BUS | 1,634,439 | 94.7 |
| TRAM | 219,425 | 95.9 |
| ZUG | 156,171 | 86.9 |
| METRO | 3,788 | 99.5 |
| ZAHNRADBAHN | 1,060 | 56.2 |
| SCHIFF | 256 | 72.3 |

Decision: REAL filter applied to all modes; ZAHNRADBAHN and SCHIFF excluded from Q1 (low volume and coverage).

### Benchmark on 7 days (2026-10-28 -> 2026-11-03)

Full output: `docs/parquet_benchmark_7days.txt`.

| Metric | CSV | Parquet | Gain |
|---|---|---|---|
| Size on disk | 4,063.7 MB (7 files) | 278.5 MB (35 files) | -93.1% |
| Count all rows | 5.34 s | 0.23 s | 22.9x |
| Trains per category (2 of 22 columns) | 14.98 s | 0.47 s | 31.7x |

Conversion time: 90.7 s.

Compared with one day: the size reduction is stable (93%), CSV query time grows roughly linearly with data volume, while Parquet time stays almost constant (metadata for counts, column pruning for the category query). The speed-up grows from 3-4x to 23-32x, confirming that the one-day result was dominated by Spark's fixed overhead.

Weekend files are smaller (Sat 522 MB, Sun 406 MB vs ~620-650 MB on weekdays): fewer journeys are operated.

## Ingestion

Script: `src/ingest.py`. Sources: `config/sources.txt` (one download URL per line, versioned).

- The CKAN API of the portal returned HTTP 403 to automated requests, so the list of daily files is maintained explicitly in `sources.txt`. This is also better for reproducibility: anyone running the script downloads exactly the same files.
- Behaviour: derives the day from the file name; skips files already in the landing area (idempotent); downloads in 1 MB chunks to a `.part` file, renamed only when complete; appends one line per download to `data/raw/ingestion_log.csv` (data lineage).
- Downloaded 7 days, 2026-10-28 -> 2026-11-03, about 4.0 GB. Weekend files are smaller (Sat 522 MB, Sun 406 MB) than weekdays (~620-650 MB).
- 2026-10-31 was downloaded manually before the script existed, so it is not in the ingestion log.

## Conversion and benchmark split

- `src/convert_parquet.py` now only converts `data/raw/*_istdaten.csv` to `data/parquet/istdaten/` (partitioned by operating_day). About 90-100 s for 7 days.
- `src/benchmark_formats.py` contains the CSV vs Parquet experiment, run separately.
- Reason: the conversion is a pipeline step, run whenever new data arrives; the benchmark is a one-off experiment.

## Processing

Script: `src/process.py`. Input `data/parquet/istdaten/`, output `data/processed/istdaten/` (Parquet, partitioned by day).

Steps: 1 read · 2 normalize transport mode (upper case) · 3 keep Swiss stops (BPUIC starts with 85) · 4 times text -> timestamp (two formats) · 5 flags text -> boolean · 6 delay in minutes (REAL only, midnight fix, plausibility) · 7 support columns (`arr_hour`, `is_punctual` = delay < 3 min) · 8 select, rename, write.

Rules applied in processing: upper-case transport mode, Swiss stops only, delay only on REAL times, midnight fix and plausibility check.
Rules left to the queries (they depend on the question): trains only, no rack railways and boats in Q1, at least 50 arrivals per stop, exclusion of cancelled stops and pass-through. Rows are flagged, not deleted.

| Step | Check | Result |
|---|---|---|
| 1 Read | rows | 16,697,144 |
| 2 Transport mode | `BUS` rows merged | 97,926, no rows lost |
| 3 Swiss filter | excluded / kept | 245,994 / 16,451,150 |
| 4 Times | failed conversions | 0 |
| 5 Flags | values; true rows | only true/false · cancelled 118,082 · extra 98,386 · pass-through 791 |
| 6 Delay | rows with delay; distribution | 14,683,448 (89.3%) · median 1.15 · mean 1.57 · p99 9.72 · max 284.42 min |
| 7 Support | punctuality by mode | train 94.6 · metro 94.6 · tram 87.1 · bus 83.8 % |
| 8 Write | read back from disk | 16,451,150 rows · 22 columns · 246 MB · ~77 s |

Findings:
- Codes 11-14 in BPUIC (~138,000 rows) are foreign stops of cross-border bus/tram lines (e.g. French stops near Geneva served by TPG): excluded by the Swiss filter.
- Midnight error (111 rows, mostly one operator): actual time recorded with the date of the previous day (about -24 h). Fixed by adding 24 h, only if the result is <= 60 min.
- Invalid actual time (58 rows): same actual time (03:46:46) for all stops of a journey. A first version of the midnight fix turned them into ~7 h delays; detected by comparing the distribution before and after the fix. Delay left empty.
- Early arrivals beyond 30 min (2,692 rows): treated as measurement errors, delay left empty.
- Possible bias: cancelled stops have no delay, so disrupted services may be under-represented in delay statistics; cancellations are analysed separately (Q2).

For the presentation: the midnight error story (problem found -> first fix -> side effect found by verification -> correct rule).

## Analytics

Script: `src/queries.py`. Input `data/processed/istdaten/`, output `data/results/<query>/` (one small Parquet file per query).

Common base (`arrivals`): measured delay, stop not cancelled, not a pass-through, cached in memory; `train_arrivals` = trains only.
- Valid arrivals: 14,676,576 (89.2% of processed rows), 6,872 fewer than rows with a delay.
- Valid train arrivals: 968,242; train punctuality 94.6% (unchanged).

### Q1 - Top stops by average arrival delay, per transport mode

Filters: common base, no ZAHNRADBAHN/SCHIFF, stops with >= 50 arrivals. Top 5 per mode with a window function (partitionBy mode, orderBy avg delay desc, row_number).
- Stops: 41,488 in total, 36,607 with >= 50 arrivals (mostly low-service bus stops are excluded).
- Result: 20 rows in `data/results/q1_top_stops_by_mode/`. Worst bus stops up to 8.9 min (mountain/peripheral areas), trams in the Basel area, trains around 4 min on regional lines, metro only Lausanne (1.5-2 min).
- Limitation: Malesco and Re (Italy, Centovalli line) have codes starting with 85, so the Swiss filter does not exclude every foreign stop. To be fixed with the service points list (Q3).
- Bus/tram stop_id can identify a single platform/direction: the same stop name (e.g. Bruderholz) can appear twice.

### Q2 - Train operators: journeys, punctuality, cancellations

A journey = (operating_day, journey_id): the same journey_id runs every day. Punctuality on valid train arrivals; cancellations on all train rows (cancelled stops included).
- Check: 103,648 distinct train journeys = sum over the 39 operators.
- SBB 40,749 journeys (39%), punctuality 93.9%; several regional operators above 97% (SZU 99.3, RBS 99.0, ZB 97.3); lowest among large ones AB 88.9%.
- Cancellations are mostly partial (SBB: 9.85% of journeys with any cancelled stop, 1.57% fully cancelled).
- SZU anomaly: 58% of journeys with a cancelled stop, 14.6% fully cancelled, but 99.3% punctual -> probably planned works in the week (to verify per line/day).
- SBB GmbH (cross-border): 1,602 journeys but only 791 valid arrivals, most stops are abroad.

### Q3 feasibility check (service points list)

Reference dataset: Service Points v2 (atlas), file `actual-date-swiss-service-point.csv`, https://data.opentransportdata.swiss/dataset/service-point-v2 (61,496 service points, `;` separator, 56 columns). Useful columns: number, isoCountryCode, cantonAbbreviation, cantonName, municipalityName, designationOfficial (also WGS84 coordinates).
- `number` is unique (61,496 distinct) -> the join does not duplicate rows.
- Train stops: 1,591 of 1,591 matched (stop_id = number), 100% of train arrivals covered.
- Matched train stops: CH 1,573 (all with canton), IT 16, DE 2 (no canton). Malesco and Re confirmed in Italy, Camedo in Ticino.
- The prefix-85 filter keeps 18 foreign train stations (1,860 arrivals): isoCountryCode will be used to exclude them (Q1 fix).

### Ingestion of the reference dataset (Q3, step 3)

- `ingest.py` extended: second source list `config/reference_sources.txt` ("name  URL"), files saved unchanged in `data/raw/reference/`, same safe download (.part), skip-if-exists and log (`operating_day` = "reference").
- Daily files were skipped on re-run: the change did not alter the existing behaviour.
- First attempt failed with 404: the portal regenerates the file daily and the resource URL changed (resource id d79268f3... -> d36226b6...). Fixed by updating the config only, not the code.
- Limitation: unlike daily files, the service points list is a snapshot that changes over time (also its URL). The version used is documented by the log (download date + exact URL).

### Reference preparation (Q3, step 4)

`src/prepare_reference.py`: raw CSV -> `data/processed/service_points/` (Parquet, 1 file, not partitioned). Skips the parquet zone: small file, read once, no exploration needed. No row filter: lookup table, the join keeps only the stops we use.
- 61,496 rows, stop_id unique (safety check: the script stops if not unique). 8 columns: stop_id, official_name, country, canton, canton_name, municipality, lon, lat.
- 2.2 MB Parquet vs ~24 MB CSV.
- About half the points are foreign (CH 30,952; DE 15,595; AT 9,554; FR 2,729; NULL 1,966).
- "27 distinct cantons" = 26 + NULL: 3 CH points have no canton (none of them is a train station, see step 2).
- Runtime 52.5 s, mostly Spark start-up and check counts.
- Run order: ingest -> convert_parquet -> process -> prepare_reference -> queries.

### Q3 - Train punctuality by canton (step 5)

Base: valid train arrivals (968,242). Broadcast left join with `processed/service_points` on stop_id, then groupBy(country, canton).
Checks: rows before/after join 968,242 = 968,242 (no duplicates), unmatched 0, join strategy read from the plan = BroadcastHashJoin, arrivals summed over the 28 rows = 968,242. Runtime 48.8 s.
Result (26 cantons + DE + IT), saved in `data/results/q3_cantons`:
- Range 98.3% (GL) -> 88.8% (TI). Top cantons are small (GL, OW ~5,000 arrivals): read with caution on 7 days.
- Largest cantons BE (158,207 arr.) and ZH (157,702) both at 96%, above the national 94.6%.
- Mean vs punctuality: UR lowest average delay (0.14 min) but 94.2% punctual; early arrivals lower the mean without making late trains punctual -> punctuality is the main measure.
- Consistency with Q2: AR 89.1% vs Appenzeller Bahnen 88.9%.
- Bottom: TI 88.8, JU 90.1, BS 90.2 (border cantons). IT row 60.9% (16 stations, 974 arrivals, e.g. Malesco, Re). Hypothesis only: part of the delay may come from cross-border lines (would need a per-line analysis).

### Reference dataset: snapshot in the repository + permalink

- `data/raw/reference/service_points.csv` (downloaded 30/12/2026) is committed with `git add -f` (the rest of `data/` stays ignored). After a clone, ingest skips it -> same version, identical results.
- `config/reference_sources.txt` uses the dataset permalink (https://data.opentransportdata.swiss/dataset/service-point-v2/permalink), which redirects to the latest actual-date-swiss-service-point.csv -> no 404 when the resource id changes.
- Update: delete the file, re-run `ingest.py` and `prepare_reference.py`.

### Data moved to a GitHub release (supersedes the git snapshot above)

- 30/12/2026: all 7 original daily links returned 404. The portal publishes daily files in a rolling window, then archives them in monthly ZIPs.
- Fix: the 7 daily CSVs + service_points.csv (unchanged, not compressed) published as release `data-v1`; `config/sources.txt` and `config/reference_sources.txt` point to the release URLs. No code change.
- `service_points.csv` removed from git (`git rm --cached`): no data is tracked in git.
- `config/checksums.sha256`: SHA-256 of the 8 original files, to verify any re-download (`sha256sum -c config/checksums.sha256`).

### Q4 - Train punctuality by hour of the day

Base: valid train arrivals (968,242), split weekday/weekend (by operating day). Peak = scheduled hours 7, 8, 17, 18. Results in `data/results/q4_hours` (48 rows) and `q4_peak` (4 rows).
Checks: arrivals summed over hours = 968,242; none without hour. Runtime 44.6 s.
- Weekday: peak 90.1% vs off-peak 95.0% (late arrivals 9.9% vs 5.0%, doubled). Lowest hours 17 (89.4) and 18 (89.6); morning 7 (90.2), 8 (91.3).
- Weekend, same hours: 97.2% vs 96.4%, no peak effect -> it is not the hour itself.
- Peak hours have only ~8% more arrivals than 9-15. Hypothesis only: crowding (no passenger data).
- Night hours (2-3): few arrivals, read with caution.

### Q5 - Delay gained or recovered along train journeys

change = arrival delay at the last stop - departure delay at the first stop (Swiss section only), stops ordered by scheduled time (window functions). Results in `data/results/q5_categories` and `q5_start_vs_end`.
- 101,007 journeys with >= 2 stops; 87,507 (86.6%) measured at both ends.
- On average delay is recovered: start 0.82 -> end 0.20, change -0.62 (median -0.66). IC -0.83, 50.4% recover >= 1 min. SN (night) +0.03, only category with no average recovery.
- Late starts (>= 3 min): 3,104 journeys, 64.2% punctual at the last stop (6.12 -> 3.67 min). On-time starts: 96.9%.
- About 70% of the journeys late at the last stop had started on time: final delays mostly arise along the route.
- EC start at +3.37: the first Swiss stop is often after the border.
- Limits: only the two ends are compared (not where the delay arises); early arrivals are possible, early departures normally not -> small bias towards recovery. Timetable margins = hypothesis.

### Generality test on another day (29/12/2026)

The whole pipeline, from ingestion to Q3, was run on a day outside the period (Tuesday, holiday season), changing only `config/sources.txt`. All steps completed and all checks passed: the code is not tied to the seven days.
- Small cantons are unstable on a single day (UR: 94.2% in the seven days, 81.8% on 29/12).

### Q1 fix: foreign stops excluded (supersedes the Q1 numbers above)

Foreign stops with a code starting with 85 (Malesco, Re, ...) are now excluded: the country comes from `processed/service_points`, joined on the first 7 digits of stop_id (bus/tram codes can have 2 more digits).
- Join coverage: 100% for trains, trams and metro, 99.97% for buses. Stops not found are kept.
- Foreign arrivals excluded: 96,481 (0.7%), almost all buses.
- Stops: 41,137 in total, 36,283 with >= 50 arrivals. Camedo is 2nd among the train stations; Malesco and Re are no longer in the ranking.

### Serving layer: MongoDB

`docker-compose.yml` starts MongoDB 8.0 (port open only on this computer, data kept in a volume). `src/load_mongodb.py` loads the 7 result tables: 7 collections, 151 documents, same number as the source rows. `src/demo_mongodb.py [CANTON]` runs four example queries without Spark.
- Why a document model: independent results, different fields per question, search by field, no joins. With these volumes a relational database would also work.
- Empty fields are left out; `_id` is built from the key fields (e.g. CH-TI), so a second run cannot create duplicates.
- Check: punctuality over the Swiss cantons recomputed in MongoDB = 94.6%, same as Spark.

### Results chapter: side checks

`src/checks.py` computes the figures quoted in the report that are not in `data/results/` (output in `docs/checks_output.txt`).
- Estimate for one year: 871 million rows (average of the seven days; 31/10 alone is a Saturday).
- Identical duplicated rows: 2,165 of 16,697,144 (0.01%), kept.
- Measured train arrivals in Switzerland: 96.9% (cancelled stops excluded), but 51.2% in SH and 66.2% in BS: 11 stations, mostly served by SBB GmbH, have no measured time.
- Least punctual operators (>= 1,000 arrivals): FART 73.0%, CJ 74.0%. They serve 4 of the 5 worst train stations of Q1.
