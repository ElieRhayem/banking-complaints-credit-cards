
import os
from urllib.parse import quote_plus

from dotenv import load_dotenv
from pymongo import MongoClient


load_dotenv()


def get_database():
    username = (
        os.getenv("MONGO_INITDB_ROOT_USERNAME")
        or os.getenv("MONGO_ROOT_USERNAME")
        or os.getenv("MONGO_USERNAME")
    )

    password = (
        os.getenv("MONGO_INITDB_ROOT_PASSWORD")
        or os.getenv("MONGO_ROOT_PASSWORD")
        or os.getenv("MONGO_PASSWORD")
    )

    if not username or not password:
        raise RuntimeError(
            "MongoDB credentials missing from .env"
        )

    host = os.getenv("MONGO_HOST", "localhost")
    port = int(os.getenv("MONGO_PORT", "27017"))
    db_name = os.getenv(
        "MONGO_DATABASE", "credit_cards_complaints"
    )
    auth_db = os.getenv(
        "MONGO_AUTH_DATABASE", "admin"
    )

    uri = (
        f"mongodb://{quote_plus(username)}:"
        f"{quote_plus(password)}@{host}:{port}/"
        f"?authSource={quote_plus(auth_db)}"
    )

    client = MongoClient(
        uri,
        serverSelectionTimeoutMS=10000,
        connectTimeoutMS=10000,
    )

    client.admin.command("ping")

    return client, client[db_name]


if __name__ == "__main__":
    client, db = get_database()

    try:
        print("MongoDB connection successful")
        print("Database:", db.name)
        print("MONGODB_CONNECTION_SUCCESS")
    finally:
        client.close()
