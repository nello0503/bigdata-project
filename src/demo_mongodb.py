"""Demo: query the results stored in MongoDB (Spark is not needed here).

Usage:   python src/demo_mongodb.py          (default canton: TI)
         python src/demo_mongodb.py ZH       (any canton abbreviation)
"""
import sys

from pymongo import ASCENDING, MongoClient

MONGO_URI = "mongodb://127.0.0.1:27017"
DATABASE = "swiss_transport"


def main():
    canton = sys.argv[1].upper() if len(sys.argv) > 1 else "TI"
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    db = client[DATABASE]

    # 1. Lookup: one document, found by a field
    print(f"1. Train punctuality in canton {canton}")
    doc = db["q3_cantons"].find_one({"canton": canton})
    if doc:
        print(f"   {doc['canton_name']}: {doc['punctual_pct']}% punctual, "
              f"{doc['stations']} stations, {doc['arrivals']:,} arrivals")
    else:
        print("   canton not found")

    # 2. Filter on two fields and sort
    print("\n2. Large operators (at least 1,000 journeys) with punctuality below 95%")
    query = {"journeys": {"$gte": 1000}, "punctual_pct": {"$lt": 95}}
    for d in db["q2_operators"].find(query).sort("punctual_pct", ASCENDING):
        print(f"   {d['punctual_pct']:>5}%  {d['operator_name']} ({d['journeys']:,} journeys)")

    # 3. Sort and limit
    print("\n3. The 3 least punctual hours on weekdays")
    for d in db["q4_hours"].find({"day_type": "weekday"}).sort("punctual_pct", ASCENDING).limit(3):
        print(f"   {d['arr_hour']:>2}:00  {d['punctual_pct']}%")

    # 4. Aggregation pipeline: punctuality of all Swiss cantons, weighted by their arrivals
    print("\n4. Punctuality over all Swiss cantons (weighted by arrivals)")
    pipeline = [
        {"$match": {"country": "CH"}},
        {"$group": {"_id": "$country",
                    "cantons": {"$sum": 1},
                    "arrivals": {"$sum": "$arrivals"},
                    "weighted": {"$sum": {"$multiply": ["$arrivals", "$punctual_pct"]}}}},
    ]
    for d in db["q3_cantons"].aggregate(pipeline):
        print(f"   {d['cantons']} cantons, {d['arrivals']:,} arrivals: {d['weighted'] / d['arrivals']:.1f}%")

    client.close()


if __name__ == "__main__":
    main()
