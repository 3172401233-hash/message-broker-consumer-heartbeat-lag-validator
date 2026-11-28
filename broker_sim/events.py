"""Event parsing for the simulated coordinator.

Events are plain dicts, usually decoded from JSON lines. Supported
event types:

- ``{"type": "join", "ts": T, "consumer": C, "partitions": [P, ...]}``
- ``{"type": "heartbeat", "ts": T, "consumer": C}``
- ``{"type": "poll", "ts": T, "consumer": C}``
- ``{"type": "batch_start", "ts": T, "consumer": C, "partition": P,
  "offset": N, "size": K}``
- ``{"type": "batch_end", "ts": T, "consumer": C, "partition": P}``
- ``{"type": "commit", "ts": T, "consumer": C, "partition": P,
  "offset": N, "generation": G}`` (``generation`` optional)
- ``{"type": "produce", "ts": T, "partition": P, "offset": N}``
  advances the simulated log-end offset used for lag computation
- ``{"type": "rebalance", "ts": T, "assignments": {C: [P, ...]}}``
- ``{"type": "tick", "ts": T}`` advances simulated time and evaluates
  session / poll timeouts
"""

import json

_KNOWN_TYPES = {
    "join",
    "heartbeat",
    "poll",
    "batch_start",
    "batch_end",
    "commit",
    "produce",
    "rebalance",
    "tick",
}


def parse_event(raw):
    """Validate and normalize a single event dict."""
    if not isinstance(raw, dict):
        raise ValueError("event must be a dict, got %r" % (raw,))
    etype = raw.get("type")
    if etype not in _KNOWN_TYPES:
        raise ValueError("unknown event type: %r" % (etype,))
    if "ts" not in raw:
        raise ValueError("event %r missing 'ts'" % (etype,))
    return raw


def parse_events(text):
    """Parse JSON-lines text into a list of validated events."""
    events = []
    for lineno, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            events.append(parse_event(json.loads(line)))
        except (ValueError, KeyError) as exc:
            raise ValueError("line %d: %s" % (lineno, exc))
    return events
