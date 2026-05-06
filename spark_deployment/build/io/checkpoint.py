import json
import os
import logging

logger = logging.getLogger(__name__)

# Cross-platform file locking
try:
    import fcntl

    def _lock_shared(file):
        fcntl.flock(file.fileno(), fcntl.LOCK_SH)

    def _lock_exclusive(file):
        fcntl.flock(file.fileno(), fcntl.LOCK_EX)

    def _unlock(file):
        fcntl.flock(file.fileno(), fcntl.LOCK_UN)

except ImportError:
    # Windows: fcntl not available — fall back to thread-level locking only.
    # This is safe for single-process multi-threaded use (ThreadPoolExecutor).
    # For multi-process safety on Windows, use a named mutex or filelock package.
    import threading

    _lock = threading.Lock()

    def _lock_shared(file):
        _lock.acquire()

    def _lock_exclusive(file):
        _lock.acquire()

    def _unlock(file):
        try:
            _lock.release()
        except RuntimeError:
            pass


class CheckpointManager:
    """
    Manages a file-based checkpoint to track the last successfully processed batch timestamp.
    Uses file locking for thread/process safety.
    """

    def __init__(self, path: str):
        self.path = path

    def get_last_checkpoint(self) -> int:
        if not os.path.exists(self.path):
            return 0
        try:
            with open(self.path, "r") as f:
                _lock_shared(f)
                try:
                    data = json.load(f)
                    return int(data.get("last_batch_ts", 0))
                finally:
                    _unlock(f)
        except Exception as e:
            logger.warning(f"Could not read checkpoint file: {e}")
            return 0

    def update_checkpoint(self, batch_ts: int, force: bool = False):
        """
        Updates the checkpoint with the given batch_ts.
        Only updates if batch_ts > current_checkpoint to ensure monotonicity,
        unless 'force' is True (e.g., during explicit backfills).
        """
        current = self.get_last_checkpoint()
        if batch_ts > current or force:
            try:
                os.makedirs(os.path.dirname(self.path), exist_ok=True)
                with open(self.path, "w") as f:
                    _lock_exclusive(f)
                    try:
                        json.dump({"last_batch_ts": batch_ts}, f)
                        logger.info(f"Checkpoint updated to {batch_ts}")
                    finally:
                        _unlock(f)
            except Exception as e:
                logger.error(f"Error updating checkpoint: {e}")
