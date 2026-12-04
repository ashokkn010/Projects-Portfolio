from pymongo import MongoClient

MONGO_URI = "mongodb://127.0.0.1:27017/"
DATABASE_NAME = "maritime_intelligence"

def get_database():
    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )
    client.admin.command("ping")
    return client, client[DATABASE_NAME]


def fetch_collection(db, collection_name):
    records = list(
        db[collection_name].find({}, {"_id": 0})
    )
    return records
