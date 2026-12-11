"""Example MongoDB queries over the crimes collection.

Usage:  python mongo/queries.py
"""
import os
from pprint import pprint

from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()
crimes = MongoClient(os.environ["MONGO_URI"])["uk_crime"]["crimes"]

# Q1. Crimes per city (aggregation pipeline = GROUP BY)
print("Q1. Crimes per city")
pprint(list(crimes.aggregate([
    {"$group": {"_id": "$city", "crimes": {"$sum": 1}}},
    {"$sort": {"crimes": -1}},
])))

# Q2. Top 3 categories in each city ($group twice, then $slice the sorted list)
print("\nQ2. Top 3 categories per city")
pprint(list(crimes.aggregate([
    {"$group": {"_id": {"city": "$city", "category": "$category"}, "n": {"$sum": 1}}},
    {"$sort": {"n": -1}},
    {"$group": {"_id": "$_id.city", "top": {"$push": {"category": "$_id.category", "n": "$n"}}}},
    {"$project": {"top": {"$slice": ["$top", 3]}}},
    {"$sort": {"_id": 1}},
])))

# Q3. Geospatial: crimes within 250 m of Leeds Corn Exchange, by category (needs the 2dsphere index)
print("\nQ3. Within 250 m of Leeds Corn Exchange, by category")
pprint(list(crimes.aggregate([
    {"$geoNear": {
        "near": {"type": "Point", "coordinates": [-1.5418, 53.7962]},   # [lng, lat]
        "distanceField": "metres",
        "maxDistance": 250,
        "spherical": True,
    }},
    {"$group": {"_id": "$category", "n": {"$sum": 1}}},
    {"$sort": {"n": -1}},
])))

# Q4. Flexible schema: documents with no persistent_id (should all be anti-social behaviour)
print("\nQ4. Documents missing persistent_id, by category")
pprint(list(crimes.aggregate([
    {"$match": {"persistent_id": {"$exists": False}}},
    {"$group": {"_id": "$category", "n": {"$sum": 1}}},
])))

# Q5. Index check: does the city/month/category filter use the compound index?
plan = crimes.find({"city": "leeds", "month": "2026-10"}).explain()
stage = plan["queryPlanner"]["winningPlan"]
print("\nQ5. Leeds Oct 2026 query plan uses:", stage.get("inputStage", stage).get("stage"),
      stage.get("inputStage", stage).get("indexName", ""))
