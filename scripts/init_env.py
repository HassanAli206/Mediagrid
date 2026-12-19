"""Generate local Compose credentials once, without printing them."""
import secrets
from pathlib import Path

path = Path(__file__).resolve().parents[1] / ".env"
try:
    with path.open("x", encoding="ascii") as target:
        for name in ("TOKEN", "DB_PASSWORD", "STORAGE_PASSWORD"):
            target.write(f"MEDIAGRID_{name}={secrets.token_urlsafe(32)}\n")
except FileExistsError:
    print("Using existing .env")
