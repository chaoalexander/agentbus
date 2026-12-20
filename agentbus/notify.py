from __future__ import annotations

import os
import subprocess
import sys


def _applescript_escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ").replace("\r", " ")


def notify(title: str, message: str) -> bool:
    """Send a best-effort macOS notification. Never raises."""
    if os.environ.get("AGENTBUS_NO_NOTIFY") == "1":
        return False
    if sys.platform != "darwin":
        return False
    script = f'display notification "{_applescript_escape(message)}" with title "{_applescript_escape(title)}"'
    try:
        subprocess.run(
            ["osascript", "-e", script],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return True
    except Exception:
        return False
