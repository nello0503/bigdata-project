"""Ingestion: download the daily Ist-Daten files listed in config/sources.txt into the landing area.

Input:   config/sources.txt          (one download URL per line, '#' = comment)
Output:  data/raw/YYYY-MM-DD_istdaten.csv   (files stored unchanged)
         data/raw/ingestion_log.csv         (what was downloaded, when, from where)
Usage:   python src/ingest.py
"""
import csv
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

SOURCES = Path("config/sources.txt")
LANDING = Path("data/raw")
LOG = LANDING / "ingestion_log.csv"
DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})_istdaten\.csv", re.IGNORECASE)
HEADERS = {"User-Agent": "bigdata-project-ingestion/1.0"}


def read_sources():
    """Return (operating_day, url) pairs from the sources file, ignoring comments and blank lines."""
    pairs = []
    for line in SOURCES.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        m = DATE_RE.search(line)
        if not m:
            print(f"WARNING: no date found in URL, skipped: {line}")
            continue
        pairs.append((m.group(1), line))
    return sorted(pairs)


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


def main():
    LANDING.mkdir(parents=True, exist_ok=True)
    sources = read_sources()
    print(f"Sources listed: {len(sources)}")

    downloaded = skipped = failed = 0
    for day, url in sources:
        target = LANDING / f"{day}_istdaten.csv"
        if target.exists():  # idempotent: re-running the script does not download twice
            print(f"{day}: already in landing area, skipped")
            skipped += 1
            continue
        try:
            t0 = time.time()
            download(url, target)
            elapsed = time.time() - t0
            write_log(day, target, url, elapsed)
            print(f"{day}: downloaded {target.stat().st_size / 1024**2:.0f} MB in {elapsed:.0f} s")
            downloaded += 1
        except requests.RequestException as e:
            print(f"{day}: FAILED ({e})")
            failed += 1

    print(f"\nDone: {downloaded} downloaded, {skipped} skipped, {failed} failed")


if __name__ == "__main__":
    main()
