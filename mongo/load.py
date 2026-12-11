"""Load denormalised crime documents into MongoDB Atlas and create indexes.

Usage:  python mongo/load.py data/crime_docs.json
Needs:  MONGO_URI in .env (never committed)
"""
import json
import os
import sys

from dotenv import load_dotenv
from pymongo import ASCENDING, GEOSPHERE, MongoClient, ReplaceOne

BATCH_SIZE = 5000


def read_docs(path):
    """Yield one document per line (Spark writes JSON Lines)."""
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def main(path):
    load_dotenv()
    crimes = MongoClient(os.environ["MONGO_URI"])["uk_crime"]["crimes"]

    # Upsert by _id (crime_id): re-running replaces documents instead of duplicating them (idempotent)
    ops, total = [], 0
    for doc in read_docs(path):
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(ops) == BATCH_SIZE:
            crimes.bulk_write(ops, ordered=False)
            total += len(ops)
            ops = []
    if ops:
        crimes.bulk_write(ops, ordered=False)
        total += len(ops)

    # Indexes: 2dsphere for geo queries, compound index for the usual city/month/category filters
    crimes.create_index([("location", GEOSPHERE)])
    crimes.create_index([("city", ASCENDING), ("month", ASCENDING), ("category", ASCENDING)])

    print(f"Upserted {total} documents; collection now holds {crimes.count_documents({})}")
    print("Indexes:", list(crimes.index_information()))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "data/crime_docs.json")
