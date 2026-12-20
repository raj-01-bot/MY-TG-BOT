from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import UpdateOne

from config import (
    MONGO_URI, MONGO_DB, DEFAULT_DEVICE_NAME, DEFAULT_SENDER,
    DEFAULT_MESSAGE, INJECT_INTERVAL,
)

_client = None
_db = None


def init_mongo():
    global _client, _db
    _client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=15000)
    _db = _client[MONGO_DB]
    return _db


def get_db():
    return _db


async def get_settings():
    col = _db["settings"]
    doc = await col.find_one({"_id": "main"})
    if not doc:
        doc = {
            "_id": "main",
            "device_name": DEFAULT_DEVICE_NAME,
            "sender": DEFAULT_SENDER,
            "message": DEFAULT_MESSAGE,
            "interval": INJECT_INTERVAL,
        }
        await col.insert_one(doc)
    return doc


async def update_settings(patch: dict):
    await _db["settings"].update_one({"_id": "main"}, {"$set": patch}, upsert=True)


async def bulk_add_databases(urls: list[str]) -> int:
    """Bulk upsert URLs in chunks. Returns newly added count. Safe for thousands."""
    if not urls:
        return 0
    col = _db["databases"]
    existing = set()
    # Fetch existing URLs in chunks to know what's new
    for i in range(0, len(urls), 500):
        chunk = urls[i:i + 500]
        cur = col.find({"url": {"$in": chunk}}, {"url": 1})
        async for d in cur:
            existing.add(d["url"])

    new_urls = [u for u in urls if u not in existing]
    if not new_urls:
        return 0

    ops = [
        UpdateOne(
            {"url": u},
            {"$setOnInsert": {"url": u, "auth": None, "working": True, "stats": {}}},
            upsert=True,
        )
        for u in new_urls
    ]
    for i in range(0, len(ops), 500):
        await col.bulk_write(ops[i:i + 500], ordered=False)
    return len(new_urls)


async def list_databases(working_only: bool = False):
    q = {"working": True} if working_only else {}
    return await _db["databases"].find(q).to_list(length=None)


async def update_db_stats(url: str, stats: dict, working: bool):
    await _db["databases"].update_one(
        {"url": url},
        {"$set": {"stats": stats, "working": working}},
        upsert=True,
    )


async def remove_dead_databases(urls: list[str]) -> int:
    if not urls:
        return 0
    res = await _db["databases"].delete_many({"url": {"$in": urls}})
    return res.deleted_count


async def clear_databases():
    await _db["databases"].delete_many({})


async def count_databases() -> int:
    return await _db["databases"].count_documents({})
