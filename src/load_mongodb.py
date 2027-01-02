"""Serving layer: load the query results into MongoDB.

Input:   data/results/<query>/   (small Parquet tables written by queries.py)
Output:  MongoDB database "swiss_transport", one collection per result table
Usage:   docker compose up -d && python src/load_mongodb.py
"""
from pathlib import Path

import pandas as pd
from pymongo import MongoClient

RESULTS = Path("data/results")
MONGO_URI = "mongodb://127.0.0.1:27017"
DATABASE = "swiss_transport"

# collection -> fields that identify a document: joined together they become its _id
COLLECTIONS = {
    "q1_top_stops_by_mode": ["transport_mode", "rank"],
    "q2_operators": ["operator"],
    "q3_cantons": ["country", "canton"],
    "q4_hours": ["day_type", "arr_hour"],
    "q4_peak": ["day_type", "period"],
    "q5_categories": ["service_category"],
    "q5_start_vs_end": ["start"],
}


def to_documents(df, key_fields):
    """One document per row. Empty values are left out: a document has only the fields it needs."""
    documents = []
    for row in df.to_dict("records"):
        fields = {name: value for name, value in row.items() if pd.notna(value)}
        doc_id = "-".join(str(fields[k]) for k in key_fields if k in fields)
        documents.append({"_id": doc_id, **fields})
    return documents


def main():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    db = client[DATABASE]

    for name, key_fields in COLLECTIONS.items():
        df = pd.read_parquet(RESULTS / name)
        documents = to_documents(df, key_fields)
        db[name].drop()                       # reload from scratch: the script can be run again
        db[name].insert_many(documents)
        stored = db[name].count_documents({})
        check = "OK" if stored == len(df) else "MISMATCH"
        print(f"{name:<22} {len(df):>3} rows -> {stored:>3} documents  {check}")

    print("\nExamples (a Swiss canton and a foreign row):")
    print(db["q3_cantons"].find_one({"canton": "TI"}))
    print(db["q3_cantons"].find_one({"country": "IT"}))
    client.close()


if __name__ == "__main__":
    main()
