from datetime import datetime, timedelta, timezone
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
LOG_DIR = ROOT / "logs" / "scheduled"
LOG_DIR.mkdir(parents=True, exist_ok=True)

through = (
    datetime.now(timezone.utc).date()
    - timedelta(days=1)
).isoformat()

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
log_file = LOG_DIR / f"scheduled_{timestamp}.log"

command = [
    sys.executable,
    str(ROOT / "scripts" / "run_incremental_window.py"),
    "--through", through,
    "--max-days", "7",
    "--apply"
]

with log_file.open("w", encoding="utf-8") as log:
    result = subprocess.run(
        command,
        cwd=ROOT,
        stdout=log,
        stderr=subprocess.STDOUT,
        check=False
    )

print(f"Scheduled date: {through}")
print(f"Exit code: {result.returncode}")
print(f"Log file: {log_file}")

sys.exit(result.returncode)
