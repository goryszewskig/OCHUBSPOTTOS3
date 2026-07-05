import json
import os
from datetime import datetime
from typing import Optional
from pathlib import Path


class StateManager:
    def __init__(self, state_file: str = "state/last_run.json"):
        self.state_file = state_file
        self._ensure_state_dir()

    def _ensure_state_dir(self):
        Path(self.state_file).parent.mkdir(parents=True, exist_ok=True)

    def get_last_run(self) -> Optional[str]:
        """Get last run timestamp from state file."""
        if not os.path.exists(self.state_file):
            return None

        try:
            with open(self.state_file, "r") as f:
                data = json.load(f)
                return data.get("last_run")
        except (json.JSONDecodeError, IOError):
            return None

    def set_last_run(self, timestamp: Optional[str] = None):
        """Set last run timestamp to current UTC time or provided value."""
        if timestamp is None:
            timestamp = datetime.utcnow().isoformat() + "Z"

        with open(self.state_file, "w") as f:
            json.dump({"last_run": timestamp}, f)

    def get_since(self, days_back: int = 1) -> str:
        """Calculate 'since' timestamp based on days_back from last run or now."""
        last_run = self.get_last_run()

        if last_run:
            return last_run

        since = datetime.utcnow() - timedelta(days=days_back)
        return since.isoformat() + "Z"

    def clear_state(self):
        """Clear the state file (for full refresh)."""
        if os.path.exists(self.state_file):
            os.remove(self.state_file)


from datetime import timedelta
