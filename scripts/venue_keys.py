"""The extension's own normalizeVenueName (src/common/quality.js), for the Python scripts that build its lists."""
import json
import subprocess
from functools import lru_cache
from pathlib import Path

_process = None


@lru_cache(maxsize=None)
def normalize_venue_name(name) -> str:
    global _process
    if _process is None:
        _process = subprocess.Popen(
            ["node", str(Path(__file__).with_name("venue-keys.mjs"))],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8",
        )
    _process.stdin.write(json.dumps(str(name or "")) + "\n")
    _process.stdin.flush()
    line = _process.stdout.readline()
    if not line:
        raise RuntimeError("scripts/venue-keys.mjs stopped; is node 20 or newer installed?")
    return json.loads(line)
