
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError

MONGO_URI = "mongodb://127.0.0.1:27017/"

DATABASE_NAME = "maritime_intelligence"

try:
    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )

    client.admin.command("ping")

    db = client[DATABASE_NAME]

    analytics_collection = db["analytics_results"]

    print("MongoDB connection successful!")
    print("Database:", db.name)
    print("Collection:", analytics_collection.name)
    print("MongoDB server:", client.server_info()["version"])

except (ConnectionFailure, ServerSelectionTimeoutError) as error:
    print("MongoDB connection failed!")
    print(error)

