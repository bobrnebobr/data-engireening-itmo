import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path


class Journal:
    def __init__(self, path, identity):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.identity = identity

    def write(self, event, **values):
        row = {
            "timestamp": datetime.now(UTC).isoformat(),
            "monotonic": time.monotonic(),
            "pid": os.getpid(),
            "identity": self.identity,
            "event": event,
            **values,
        }
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
            f.flush()
        print(json.dumps(row, ensure_ascii=False), flush=True)
        return row
