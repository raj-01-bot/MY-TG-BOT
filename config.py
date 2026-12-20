import os
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "")

# Owner Telegram numeric ID (get it from @userinfobot). Empty = first /start user becomes owner.
OWNER_ID = int(os.getenv("OWNER_ID", "0") or "0")

DEFAULT_DEVICE_NAME = "@FREEOTPPANNELS 🔥"
DEFAULT_SENDER = "@FREEOTPPANNELS JOIN NOW😎"

DEFAULT_MESSAGE = (
    "𝗙𝗜𝗥𝗘𝗕𝗔𝗦𝗘 𝗢𝗪𝗡𝗘𝗥 - @FREEOTPPANNELS🔥 \n"
    "𝗝𝗢𝗜𝗡 𝗧𝗚 𝗙𝗢𝗥 𝗠𝗢𝗥𝗘📢\n\n\n"
    "𝗬𝗲 𝗺𝗮𝘀𝘀𝗮𝗴𝗲 𝗯𝗼𝘁 𝗸𝗮 𝗽𝘆 𝗯𝗮𝗻𝗮 𝗸𝗿 𝗱𝗼 𝗿𝗲𝗻𝗱𝗲𝗿 𝗽𝗲𝗿 𝗲𝗮𝘀𝘆 𝘄𝗼𝗿𝗸 𝗸𝗿𝗲"
)

INJECT_INTERVAL = int(os.getenv("INJECT_INTERVAL", "60"))
MAX_DEVICE_CONCURRENCY = int(os.getenv("MAX_DEVICE_CONCURRENCY", "40"))
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "12"))

DEVICE_PATHS = ["clients", "devices", "users", "androidDevices", "mobiles", "phones"]
MESSAGE_PATHS = ["messages", "receivedMessages", "inbox", "sms"]

# Max upload size accepted for files (.txt / .zip), in MB
MAX_FILE_MB = int(os.getenv("MAX_FILE_MB", "20"))
