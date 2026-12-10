"""Small atomic status snapshots shared by the Compose services."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time


class Heartbeat:
    def __init__(self, directory, service):
        self.path = Path(directory) / f"{service}-status.json"
        self.last_write = 0
        self.previous = None

    def report(self, **state):
        if state == self.previous and time.monotonic() - self.last_write < 2:
            return
        record = {**state, "observed_at": datetime.now(timezone.utc).isoformat()}
        temporary = self.path.with_suffix(f".{os.getpid()}.tmp")
        try:
            temporary.write_text(json.dumps(record), encoding="utf-8")
            temporary.replace(self.path)
            self.previous = state
        except OSError:
            # An unavailable telemetry volume must not prevent inference or jobs.
            pass
        self.last_write = time.monotonic()
