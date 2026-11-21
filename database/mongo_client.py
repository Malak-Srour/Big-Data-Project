"""MongoDB connection helper shared by the loader, the queries and the dashboard.

Owner: Zahraa (database lead).

All settings come from environment variables (loaded from `.env` by docker-compose):

    MONGO_INITDB_ROOT_USERNAME   user (the root user created by the mongo image)
    MONGO_INITDB_ROOT_PASSWORD   password
    MONGO_HOST                   default "mongodb" (the compose service name)
    MONGO_PORT                   default 27017
    MONGO_DB                     default "cfpb"

Example:
    >>> from database.mongo_client import get_database, ping
    >>> ping()
    True
    >>> db = get_database()
    >>> db.list_collection_names()
"""

from __future__ import annotations

import os
from urllib.parse import quote_plus

from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError

DEFAULT_TIMEOUT_MS = 3000


def build_uri() -> str:
    """Build a MongoDB URI from environment variables (credentials URL-encoded)."""
    user = os.getenv("MONGO_INITDB_ROOT_USERNAME", "")
    password = os.getenv("MONGO_INITDB_ROOT_PASSWORD", "")
    host = os.getenv("MONGO_HOST", "mongodb")
    port = os.getenv("MONGO_PORT", "27017")
    auth = f"{quote_plus(user)}:{quote_plus(password)}@" if user else ""
    # The root user lives in the "admin" database.
    return f"mongodb://{auth}{host}:{port}/?authSource=admin"


def get_client(timeout_ms: int = DEFAULT_TIMEOUT_MS) -> MongoClient:
    """Return a MongoClient. Connection is lazy: nothing is contacted until first use."""
    return MongoClient(
        build_uri(),
        serverSelectionTimeoutMS=timeout_ms,
        connectTimeoutMS=timeout_ms,
        appname="cfpb-platform",
    )


def get_database(client: MongoClient | None = None) -> Database:
    """Return the project database (MONGO_DB, default "cfpb")."""
    client = client or get_client()
    return client[os.getenv("MONGO_DB", "cfpb")]


def ping(timeout_ms: int = DEFAULT_TIMEOUT_MS) -> bool:
    """True if the server answers a ping within the timeout. Never raises."""
    try:
        with get_client(timeout_ms) as client:
            return client.admin.command("ping").get("ok") == 1.0
    except PyMongoError:
        return False


def server_info(timeout_ms: int = DEFAULT_TIMEOUT_MS) -> dict:
    """Return basic server facts (version, collections). Raises PyMongoError if down."""
    with get_client(timeout_ms) as client:
        info = client.server_info()
        return {
            "version": info.get("version"),
            "database": os.getenv("MONGO_DB", "cfpb"),
            "collections": sorted(get_database(client).list_collection_names()),
        }


if __name__ == "__main__":
    # Quick manual check:  python -m database.mongo_client
    print("MongoDB reachable:", ping())
