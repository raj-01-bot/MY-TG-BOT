import os
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OWNER_ID = int(os.getenv("OWNER_ID", "0") or "0")

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb+srv://rjhatu932_db_user:G7OSpnxdu3Ul179d@cluster0.6olvyyn.mongodb.net/dotbhai_injector?retryWrites=true&w=majority&appName=Cluster0",
)
MONGO_DB = os.getenv("MONGO_DB", "dotbhai_injector")

DEFAULT_DEVICE_NAME = "@FREEOTPPANNELS 🔥"
DEFAULT_SENDER = "@FREEOTPPANNELS 🔥"

DEFAULT_MESSAGE = (
    "𝗙𝗜𝗥𝗘𝗕𝗔𝗦𝗘 𝗢𝗪𝗡𝗘𝗥 - @FREEOTPPANNELS🔥\n"
    "𝗝𝗢𝗜𝗡 𝗧𝗚 𝗙𝗢𝗥 𝗠𝗢𝗥𝗘📢"
)

INJECT_INTERVAL = int(os.getenv("INJECT_INTERVAL", "60"))
REPORT_INTERVAL = int(os.getenv("REPORT_INTERVAL", "3600"))
MAX_DEVICE_CONCURRENCY = int(os.getenv("MAX_DEVICE_CONCURRENCY", "40"))
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "12"))
MAX_FILE_MB = int(os.getenv("MAX_FILE_MB", "20"))

DEVICE_PATHS = ["clients", "devices", "users", "androidDevices", "mobiles", "phones"]
MESSAGE_PATHS = ["messages", "receivedMessages", "inbox", "sms", "smss", "msg_box", "pin_msg_box"]
