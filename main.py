#!/usr/bin/env python3
"""CLI: feed JSON-lines events to the simulated coordinator, print a report.

Usage:
    python main.py events.jsonl
    cat events.jsonl | python main.py
    python main.py --session-timeout 10000 --max-poll-interval 30000 events.jsonl

All broker state is simulated in memory; no real broker is contacted.
"""

import argparse
import json
import sys

from broker_sim import Config, GroupCoordinator
from broker_sim.events import parse_events


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", nargs="?",
                        help="JSON-lines event file (default: stdin)")
    parser.add_argument("--session-timeout", type=int, default=10000,
                        help="session.timeout.ms (default 10000)")
    parser.add_argument("--max-poll-interval", type=int, default=30000,
                        help="max.poll.interval.ms (default 30000)")
    args = parser.parse_args(argv)

    if args.events:
        with open(args.events, "r", encoding="utf-8") as fh:
            text = fh.read()
    else:
        text = sys.stdin.read()

    coordinator = GroupCoordinator(Config(
        session_timeout_ms=args.session_timeout,
        max_poll_interval_ms=args.max_poll_interval,
    ))
    coordinator.apply_all(parse_events(text))
    json.dump(coordinator.report(), sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
