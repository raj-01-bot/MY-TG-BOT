import os
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "")

# Owner Telegram numeric ID (get it from @userinfobot). Empty = first /start user becomes owner.
OWNER_ID = int(os.getenv("OWNER_ID", "0") or "0")

DEFAULT_DEVICE_NAME = "@FREEOTPPANNELS 🔥"
DEFAULT_SENDER = "@FREEOTPPANNELS JOIN NOW😎"

DEFAULT_MESSAGE = (
    "𝗙𝗜𝗥𝗘𝗕𝗔𝗦𝗘 𝗢𝗪𝗡𝗘𝗥 - @FREEOTPPANNELS🔥\n"
    "𝗝𝗢𝗜𝗡 𝗧𝗚 𝗙𝗢𝗥 𝗠𝗢𝗥𝗘📢"
)

INJECT_INTERVAL = int(os.getenv("INJECT_INTERVAL", "60"))
MAX_DEVICE_CONCURRENCY = int(os.getenv("MAX_DEVICE_CONCURRENCY", "40"))
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "12"))

DEVICE_PATHS = ["clients", "devices", "users", "androidDevices", "mobiles", "phones"]
MESSAGE_PATHS = ["messages", "receivedMessages", "inbox", "sms"]

# Max upload size accepted for files (.txt / .zip), in MB
MAX_FILE_MB = int(os.getenv("MAX_FILE_MB", "20"))
