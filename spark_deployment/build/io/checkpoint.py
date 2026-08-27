"""File-based checkpoint with fcntl locking. Tracks last successfully processed batch_ts."""
import json
import logging
import os

import fcntl

logger = logging.getLogger(__name__)


class CheckpointManager:
    def __init__(self, path: str):
        self.path = path

    def get_last_checkpoint(self) -> int:
        if not os.path.exists(self.path):
            return 0
        try:
            with open(self.path, "r") as f:
                fcntl.flock(f.fileno(), fcntl.LOCK_SH)
                try:
                    return int(json.load(f).get("last_batch_ts", 0))
                finally:
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except Exception as e:
            logger.warning("read checkpoint failed: %s", e)
            return 0

    def update_checkpoint(self, batch_ts: int, force: bool = False) -> None:
        current = self.get_last_checkpoint()
        if batch_ts <= current and not force:
            return
        try:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(self.path, "w") as f:
                fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                try:
                    json.dump({"last_batch_ts": batch_ts}, f)
                    logger.info("checkpoint -> %s", batch_ts)
                finally:
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except Exception as e:
            logger.error("update checkpoint failed: %s", e)
