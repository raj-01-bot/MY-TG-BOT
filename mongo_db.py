from datetime import datetime, timezone
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import UpdateOne
from bson import ObjectId

from config import (
    MONGO_URI, MONGO_DB, DEFAULT_DEVICE_NAME, DEFAULT_SENDER,
    DEFAULT_MESSAGE, INJECT_INTERVAL, BULK_CHUNK,
)

_client = None
_db = None


def init_mongo():
    global _client, _db
    if not MONGO_URI:
        raise RuntimeError("MONGO_URI env variable is not set")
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


async def archive_setting(field: str, old_value):
    if old_value is None or str(old_value).strip() == "":
        return
    await _db["preset_history"].insert_one({
        "field": field,
        "value": old_value,
        "archived_at": datetime.now(timezone.utc),
    })


async def update_settings_with_history(patch: dict):
    current = await get_settings()
    for field, new_val in patch.items():
        old_val = current.get(field)
        if old_val != new_val:
            await archive_setting(field, old_val)
    await _db["settings"].update_one({"_id": "main"}, {"$set": patch}, upsert=True)
    return await get_settings()


async def list_history(field: str | None = None, limit: int = 20):
    q = {"field": field} if field else {}
    cur = _db["preset_history"].find(q).sort("archived_at", -1).limit(limit)
    return await cur.to_list(length=limit)


async def restore_history(history_id: str):
    try:
        oid = ObjectId(history_id)
    except Exception:
        return None
    doc = await _db["preset_history"].find_one({"_id": oid})
    if not doc:
        return None
    await update_settings_with_history({doc["field"]: doc["value"]})
    return doc


async def bulk_add_databases(urls: list[str]) -> int:
    if not urls:
        return 0
    col = _db["databases"]
    existing = set()
    for i in range(0, len(urls), BULK_CHUNK):
        chunk = urls[i:i + BULK_CHUNK]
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
    for i in range(0, len(ops), BULK_CHUNK):
        await col.bulk_write(ops[i:i + BULK_CHUNK], ordered=False)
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
