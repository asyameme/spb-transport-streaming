import os


STALE_AFTER_SEC = int(os.getenv("STALE_AFTER_SEC", "300"))
POLL_INTERVAL_SEC = int(os.getenv("POLL_INTERVAL_SEC", "10"))