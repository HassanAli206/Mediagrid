"""Generate local Compose credentials once, without printing them."""
import secrets
from pathlib import Path

path = Path(__file__).resolve().parents[1] / ".env"
try:
    with path.open("x", encoding="ascii") as target:
        for name in ("TOKEN", "DB_PASSWORD", "STORAGE_PASSWORD", "WORKER_TOKEN"):
            target.write(f"MEDIAGRID_{name}={secrets.token_urlsafe(32)}\n")
except FileExistsError:
    print("Using existing .env")
    existing = path.read_text(encoding="utf-8")
    if not any(line.startswith("MEDIAGRID_WORKER_TOKEN=") for line in existing.splitlines()):
        with path.open("a", encoding="ascii") as target:
            if existing and not existing.endswith(("\n", "\r")):
                target.write("\n")
            target.write(f"MEDIAGRID_WORKER_TOKEN={secrets.token_urlsafe(32)}\n")
