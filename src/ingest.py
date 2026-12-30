"""Ingestion: download the source files into the landing area.

Input:   config/sources.txt            daily Ist-Daten files (one URL per line)
         config/reference_sources.txt  reference datasets ("name  URL" per line)
Output:  data/raw/YYYY-MM-DD_istdaten.csv   daily files, stored unchanged
         data/raw/reference/<name>.csv      reference files, stored unchanged
         data/raw/ingestion_log.csv         what was downloaded, when, from where
Usage:   python src/ingest.py
"""
import csv
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

SOURCES = Path("config/sources.txt")
REFERENCE_SOURCES = Path("config/reference_sources.txt")
LANDING = Path("data/raw")
REFERENCE_LANDING = LANDING / "reference"
LOG = LANDING / "ingestion_log.csv"
DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})_istdaten\.csv", re.IGNORECASE)
HEADERS = {"User-Agent": "bigdata-project-ingestion/1.0"}


def read_lines(path):
    """Non-empty, non-comment lines of a sources file."""
    return [l.strip() for l in path.read_text(encoding="utf-8").splitlines()
            if l.strip() and not l.strip().startswith("#")]


def read_sources():
    """Return (operating_day, url) pairs for the daily files."""
    pairs = []
    for line in read_lines(SOURCES):
        m = DATE_RE.search(line)
        if not m:
            print(f"WARNING: no date found in URL, skipped: {line}")
            continue
        pairs.append((m.group(1), line))
    return sorted(pairs)


def read_reference_sources():
    """Return (name, url) pairs for the reference datasets."""
    if not REFERENCE_SOURCES.exists():
        return []
    pairs = []
    for line in read_lines(REFERENCE_SOURCES):
        parts = line.split(None, 1)          # "name  URL"
        if len(parts) != 2:
            print(f"WARNING: expected 'name URL', skipped: {line}")
            continue
        pairs.append((parts[0], parts[1]))
    return pairs


def download(url, target):
    """Stream to a .part file and rename only at the end: an interrupted download never looks complete."""
    tmp = target.with_name(target.name + ".part")
    with requests.get(url, headers=HEADERS, stream=True, timeout=60) as r:
        r.raise_for_status()
        with open(tmp, "wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
    tmp.rename(target)


def write_log(day, target, url, seconds):
    """Append one line per downloaded file (data lineage)."""
    new_file = not LOG.exists()
    with open(LOG, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(["operating_day", "file", "size_mb", "download_s", "ingested_at_utc", "source_url"])
        w.writerow([day, target.name, f"{target.stat().st_size / 1024**2:.1f}", f"{seconds:.1f}",
                    datetime.now(timezone.utc).isoformat(timespec="seconds"), url])


def ingest(items, label):
    """Download each (key, url, target) item unless the target already exists."""
    downloaded = skipped = failed = 0
    for key, url, target in items:
        if target.exists():  # idempotent: re-running the script does not download twice
            print(f"{key}: already in landing area, skipped")
            skipped += 1
            continue
        try:
            t0 = time.time()
            download(url, target)
            elapsed = time.time() - t0
            write_log(label or key, target, url, elapsed)
            print(f"{key}: downloaded {target.stat().st_size / 1024**2:.0f} MB in {elapsed:.0f} s")
            downloaded += 1
        except requests.RequestException as e:
            print(f"{key}: FAILED ({e})")
            failed += 1
    return downloaded, skipped, failed


def main():
    LANDING.mkdir(parents=True, exist_ok=True)
    REFERENCE_LANDING.mkdir(parents=True, exist_ok=True)

    daily = [(day, url, LANDING / f"{day}_istdaten.csv") for day, url in read_sources()]
    print(f"Daily files listed: {len(daily)}")
    d = ingest(daily, label=None)

    reference = [(name, url, REFERENCE_LANDING / f"{name}.csv") for name, url in read_reference_sources()]
    print(f"\nReference files listed: {len(reference)}")
    r = ingest(reference, label="reference")

    print(f"\nDone: {d[0] + r[0]} downloaded, {d[1] + r[1]} skipped, {d[2] + r[2]} failed")


if __name__ == "__main__":
    main()
