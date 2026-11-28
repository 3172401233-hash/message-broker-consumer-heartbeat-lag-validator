import unittest

from broker_sim import Config, GroupCoordinator
from broker_sim.events import parse_events


def make_coordinator():
    return GroupCoordinator(Config(session_timeout_ms=10000,
                                   max_poll_interval_ms=30000))


def findings_of(coordinator, kind):
    return [f for f in coordinator.findings if f["type"] == kind]


class LongBatchTest(unittest.TestCase):
    """Long batch: heartbeat thread healthy, consume loop stalled."""

    def test_heartbeat_ok_but_no_progress(self):
        c = make_coordinator()
        c.apply_all([
            {"type": "join", "ts": 0, "consumer": "c1", "partitions": ["p0"]},
            {"type": "poll", "ts": 1000, "consumer": "c1"},
            {"type": "batch_start", "ts": 1000, "consumer": "c1",
             "partition": "p0", "offset": 0, "size": 500},
            # Heartbeats keep flowing while the batch runs long.
            {"type": "heartbeat", "ts": 9000, "consumer": "c1"},
            {"type": "heartbeat", "ts": 18000, "consumer": "c1"},
            {"type": "heartbeat", "ts": 27000, "consumer": "c1"},
            {"type": "heartbeat", "ts": 36000, "consumer": "c1"},
            {"type": "tick", "ts": 40000},
        ])
        status = c.consumer_status("c1")
        # Heartbeat-only broker still sees the member as alive...
        self.assertTrue(status["network_alive"])
        self.assertTrue(status["broker_considers_active"])
        # ...but the validator says it should not be considered active.
        self.assertFalse(status["progressing"])
        self.assertFalse(status["should_be_active"])

        no_progress = findings_of(c, "no_progress")
        self.assertEqual(1, len(no_progress))
        self.assertEqual("c1", no_progress[0]["consumer"])
        self.assertTrue(no_progress[0]["heartbeat_ok"])
        self.assertEqual(40000 - 1000, no_progress[0]["stalled_ms"])

        expel = [a for a in c.recovery_actions if a["type"] == "expel_member"]
        self.assertEqual(1, len(expel))
        self.assertIn("max.poll.interval", expel[0]["message"])

    def test_batch_end_counts_as_progress(self):
        c = make_coordinator()
        c.apply_all([
            {"type": "join", "ts": 0, "consumer": "c1", "partitions": ["p0"]},
            {"type": "poll", "ts": 1000, "consumer": "c1"},
            {"type": "batch_start", "ts": 1000, "consumer": "c1",
             "partition": "p0", "offset": 0, "size": 10},
            {"type": "heartbeat", "ts": 9000, "consumer": "c1"},
            {"type": "heartbeat", "ts": 18000, "consumer": "c1"},
            {"type": "batch_end", "ts": 20000, "consumer": "c1",
             "partition": "p0"},
            {"type": "heartbeat", "ts": 27000, "consumer": "c1"},
            {"type": "heartbeat", "ts": 36000, "consumer": "c1"},
            {"type": "tick", "ts": 40000},
        ])
        status = c.consumer_status("c1")
        self.assertTrue(status["should_be_active"])
        self.assertEqual([], findings_of(c, "no_progress"))


class RebalanceTest(unittest.TestCase):
    """Rebalance while the old owner is still heartbeat-alive."""

    def test_duplicate_assignment_and_erroneous_takeover(self):
        c = make_coordinator()
        c.apply_all([
            {"type": "join", "ts": 0, "consumer": "c1", "partitions": ["p0"]},
            {"type": "heartbeat", "ts": 5000, "consumer": "c1"},
            {"type": "poll", "ts": 5000, "consumer": "c1"},
            # c1 is still heartbeat-alive when p0 is handed to c2.
            {"type": "rebalance", "ts": 8000,
             "assignments": {"c2": ["p0"]}},
        ])
        dup = findings_of(c, "duplicate_assignment")
        self.assertEqual(1, len(dup))
        self.assertEqual("p0", dup[0]["partition"])
        self.assertEqual("c2", dup[0]["new_owner"])

        takeovers = findings_of(c, "erroneous_takeover")
        self.assertEqual(1, len(takeovers))
        self.assertEqual("c2", takeovers[0]["consumer"])
        self.assertEqual("c1", takeovers[0]["previous_owner"])

        fence = [a for a in c.recovery_actions if a["type"] == "fence_member"]
        self.assertEqual(1, len(fence))
        self.assertEqual("c1", fence[0]["consumer"])

        # c1 was fenced by the new generation; c2 owns p0 now.
        self.assertEqual(["p0"], c.consumer_status("c2")["partitions"])
        self.assertFalse(c.consumer_status("c1")["broker_considers_active"])

    def test_stale_member_late_commit_rejected(self):
        c = make_coordinator()
        c.apply_all([
            {"type": "join", "ts": 0, "consumer": "c1", "partitions": ["p0"]},
            {"type": "commit", "ts": 1000, "consumer": "c1",
             "partition": "p0", "offset": 100},
            {"type": "rebalance", "ts": 2000,
             "assignments": {"c2": ["p0"]}},
            # Fenced c1 commits late with its old generation.
            {"type": "commit", "ts": 3000, "consumer": "c1",
             "partition": "p0", "offset": 500, "generation": 1},
        ])
        stale = findings_of(c, "stale_commit")
        self.assertEqual(1, len(stale))
        self.assertEqual(1, stale[0]["commit_generation"])
        self.assertEqual(2, stale[0]["current_generation"])
        # The late commit must not move the committed offset.
        self.assertEqual(100, c.committed["p0"])
        rejected = [a for a in c.recovery_actions
                    if a["type"] == "reject_commit"]
        self.assertEqual(1, len(rejected))


class TimeoutTest(unittest.TestCase):

    def test_session_timeout_when_heartbeat_stops(self):
        c = make_coordinator()
        c.apply_all([
            {"type": "join", "ts": 0, "consumer": "c1", "partitions": ["p0"]},
            {"type": "heartbeat", "ts": 5000, "consumer": "c1"},
            {"type": "poll", "ts": 5000, "consumer": "c1"},
            {"type": "tick", "ts": 20000},
        ])
        status = c.consumer_status("c1")
        self.assertFalse(status["network_alive"])
        self.assertFalse(status["should_be_active"])
        self.assertEqual(1, len(findings_of(c, "session_timeout")))
        self.assertEqual([], status["partitions"])


class LagTest(unittest.TestCase):

    def test_actual_lag_from_log_end_minus_committed(self):
        c = make_coordinator()
        c.apply_all([
            {"type": "join", "ts": 0, "consumer": "c1", "partitions": ["p0"]},
            {"type": "produce", "ts": 100, "partition": "p0", "offset": 1000},
            {"type": "commit", "ts": 200, "consumer": "c1",
             "partition": "p0", "offset": 350},
            {"type": "produce", "ts": 300, "partition": "p0", "offset": 1200},
        ])
        self.assertEqual({"p0": 850}, c.lag())


class HealthyConsumerTest(unittest.TestCase):

    def test_active_consumer_no_findings(self):
        c = make_coordinator()
        c.apply_all([
            {"type": "join", "ts": 0, "consumer": "c1", "partitions": ["p0"]},
            {"type": "poll", "ts": 5000, "consumer": "c1"},
            {"type": "heartbeat", "ts": 9000, "consumer": "c1"},
            {"type": "commit", "ts": 10000, "consumer": "c1",
             "partition": "p0", "offset": 42},
            {"type": "tick", "ts": 15000},
        ])
        status = c.consumer_status("c1")
        self.assertTrue(status["should_be_active"])
        self.assertEqual([], c.findings)
        self.assertEqual([], c.recovery_actions)


class EventParsingTest(unittest.TestCase):

    def test_parse_json_lines(self):
        events = parse_events(
            '{"type": "tick", "ts": 1}\n'
            "\n"
            "# comment\n"
            '{"type": "tick", "ts": 2}\n'
        )
        self.assertEqual(2, len(events))

    def test_reject_unknown_type(self):
        self.assertRaises(ValueError, parse_events,
                          '{"type": "bogus", "ts": 1}\n')

    def test_reject_missing_ts(self):
        self.assertRaises(ValueError, parse_events, '{"type": "tick"}\n')


if __name__ == "__main__":
    unittest.main()
