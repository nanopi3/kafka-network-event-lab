import json
import random
import uuid
from datetime import datetime, timezone

def event(number: int) -> dict:
    rng = random.Random(number)
    return {"event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"example.net/event/{number}")),
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "node": f"node-{number % 4 + 1}", "latency_ms": round(rng.uniform(1, 100), 2),
            "state": rng.choice(("ok", "ok", "timeout"))}

def encode(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()

def decode(raw: bytes) -> dict:
    value = json.loads(raw)
    if not isinstance(value, dict) or not all(k in value for k in ("event_id", "observed_at", "node", "latency_ms", "state")):
        raise ValueError("invalid event")
    uuid.UUID(value["event_id"])
    datetime.fromisoformat(value["observed_at"])
    return value
