"""Simulated group coordinator with a heartbeat/progress liveness validator.

The simulated broker judges members ONLY by heartbeat (session
timeout), mirroring the classic failure mode where a background
heartbeat thread keeps a stalled consumer "alive". The validator
layer additionally tracks task progress (poll / commit activity,
max.poll.interval) and computes whether a consumer *should* be
considered active, plus the findings a correct broker would act on:

- ``no_progress``: heartbeat healthy but no poll progress in time
- ``stale_commit``: a fenced/old-generation member commits late
- ``duplicate_assignment``: a partition owned by two members at once
- ``erroneous_takeover``: a partition reassigned while the previous
  owner was still alive according to the heartbeat-only broker

All state is simulated; no real broker is involved.
"""

from dataclasses import dataclass, field


@dataclass
class Config:
    session_timeout_ms: int = 10000
    max_poll_interval_ms: int = 30000


@dataclass
class MemberState:
    name: str
    generation: int = 0
    partitions: set = field(default_factory=set)
    last_heartbeat: int = 0
    last_poll: int = 0
    last_commit: int = 0
    processing: dict = field(default_factory=dict)  # partition -> batch info
    expelled: bool = False


class GroupCoordinator(object):
    """Event-driven simulated coordinator. Feed events via :meth:`apply`."""

    def __init__(self, config=None):
        self.config = config or Config()
        self.now = 0
        self.members = {}          # name -> MemberState
        self.generation = 0        # group generation, bumped on each rebalance
        self.log_end = {}          # partition -> log end offset (simulated)
        self.committed = {}        # partition -> committed offset
        self.findings = []         # list of finding dicts
        self.recovery_actions = [] # list of action dicts

    # ------------------------------------------------------------------ API

    def apply(self, event):
        etype = event["type"]
        self.now = max(self.now, event["ts"])
        handler = getattr(self, "_on_" + etype, None)
        if handler is None:
            raise ValueError("unsupported event type: %r" % (etype,))
        handler(event)

    def apply_all(self, events):
        for event in events:
            self.apply(event)

    # ------------------------------------------------------------- handlers

    def _on_join(self, event):
        name = event["consumer"]
        member = self.members.get(name)
        if member is None:
            member = MemberState(name=name)
            self.members[name] = member
        member.expelled = False
        member.last_heartbeat = event["ts"]
        member.last_poll = event["ts"]
        partitions = set(event.get("partitions", []))
        if partitions:
            self._rebalance({name: partitions}, event["ts"], partial=True)

    def _on_heartbeat(self, event):
        member = self._require_member(event["consumer"])
        if member is not None:
            member.last_heartbeat = event["ts"]

    def _on_poll(self, event):
        member = self._require_member(event["consumer"])
        if member is not None:
            member.last_poll = event["ts"]

    def _on_batch_start(self, event):
        member = self._require_member(event["consumer"])
        if member is None:
            return
        member.processing[event["partition"]] = {
            "offset": event.get("offset"),
            "size": event.get("size"),
            "started": event["ts"],
        }

    def _on_batch_end(self, event):
        member = self._require_member(event["consumer"])
        if member is None:
            return
        member.processing.pop(event["partition"], None)
        member.last_poll = event["ts"]  # finishing a batch implies poll progress

    def _on_commit(self, event):
        name = event["consumer"]
        member = self.members.get(name)
        if member is None:
            return
        gen = event.get("generation", member.generation)
        if gen < self.generation or member.expelled:
            # Old member committing late after a rebalance: fence it.
            self._finding(
                "stale_commit", event["ts"], name,
                partition=event["partition"],
                offset=event.get("offset"),
                commit_generation=gen,
                current_generation=self.generation,
            )
            self._action(
                "reject_commit", event["ts"],
                "reject commit from fenced member %s (generation %s < %s)"
                % (name, gen, self.generation),
                consumer=name, partition=event["partition"],
            )
            return
        self.committed[event["partition"]] = event["offset"]
        member.last_commit = event["ts"]
        member.last_poll = event["ts"]

    def _on_produce(self, event):
        partition = event["partition"]
        self.log_end[partition] = max(
            self.log_end.get(partition, 0), event["offset"]
        )

    def _on_rebalance(self, event):
        assignments = {
            name: set(parts) for name, parts in event["assignments"].items()
        }
        self._rebalance(assignments, event["ts"])

    def _on_tick(self, event):
        ts = event["ts"]
        for member in list(self.members.values()):
            if member.expelled:
                continue
            network_alive = self._network_alive(member, ts)
            if not network_alive:
                member.expelled = True
                self._finding(
                    "session_timeout", ts, member.name,
                    last_heartbeat=member.last_heartbeat,
                )
                self._action(
                    "expel_member", ts,
                    "expel %s: heartbeat session timed out" % member.name,
                    consumer=member.name,
                )
                if member.partitions:
                    self._action(
                        "revoke_partitions", ts,
                        "revoke partitions %s from expired member %s"
                        % (sorted(member.partitions), member.name),
                        consumer=member.name,
                    )
                    member.partitions = set()
                    self.generation += 1
                continue
            if self._poll_stale(member, ts):
                # Heartbeat thread is fine but the consume loop made no
                # progress: the heartbeat-only broker keeps the member,
                # the validator flags it.
                self._finding(
                    "no_progress", ts, member.name,
                    last_poll=member.last_poll,
                    stalled_ms=ts - member.last_poll,
                    heartbeat_ok=True,
                )
                self._action(
                    "expel_member", ts,
                    "expel %s: max.poll.interval exceeded despite healthy "
                    "heartbeat; revoke partitions %s"
                    % (member.name, sorted(member.partitions)),
                    consumer=member.name,
                )

    # -------------------------------------------------------------- helpers

    def _require_member(self, name):
        member = self.members.get(name)
        if member is None or member.expelled:
            return None
        return member

    def _network_alive(self, member, ts):
        return ts - member.last_heartbeat <= self.config.session_timeout_ms

    def _poll_stale(self, member, ts):
        return ts - member.last_poll > self.config.max_poll_interval_ms

    def _finding(self, kind, ts, consumer, **details):
        finding = {"type": kind, "ts": ts, "consumer": consumer}
        finding.update(details)
        self.findings.append(finding)

    def _action(self, kind, ts, message, **details):
        action = {"type": kind, "ts": ts, "message": message}
        action.update(details)
        self.recovery_actions.append(action)

    def _rebalance(self, assignments, ts, partial=False):
        """Apply a new assignment, detecting duplicate/erroneous handover."""
        self.generation += 1
        new_owner = {}
        for name, parts in assignments.items():
            for partition in parts:
                new_owner[partition] = name

        # Detect handover of partitions whose previous owner is still
        # alive according to the heartbeat-only broker.
        for member in self.members.values():
            if member.expelled:
                continue
            still_owned = set()
            for partition in list(member.partitions):
                owner = new_owner.get(partition)
                if owner is None:
                    if partial:
                        still_owned.add(partition)
                    continue
                if owner == member.name:
                    still_owned.add(partition)
                    continue
                if self._network_alive(member, ts):
                    self._finding(
                        "duplicate_assignment", ts, member.name,
                        partition=partition, new_owner=owner,
                    )
                    self._finding(
                        "erroneous_takeover", ts, owner,
                        partition=partition, previous_owner=member.name,
                        reason="previous owner still alive per heartbeat",
                    )
                    self._action(
                        "fence_member", ts,
                        "fence %s and revoke %s before %s takes over"
                        % (member.name, partition, owner),
                        consumer=member.name, partition=partition,
                    )
                member.expelled = True  # fenced by the new generation
            member.partitions = still_owned

        for name, parts in assignments.items():
            member = self.members.get(name)
            if member is None:
                member = MemberState(name=name)
                self.members[name] = member
            member.generation = self.generation
            member.expelled = False
            member.partitions = set(parts)
            member.last_heartbeat = ts
            if member.last_poll == 0:
                member.last_poll = ts

    # -------------------------------------------------------------- queries

    def consumer_status(self, name, ts=None):
        """Liveness view for one consumer at time ``ts`` (default: now)."""
        ts = self.now if ts is None else ts
        member = self.members.get(name)
        if member is None:
            raise KeyError("unknown consumer: %r" % (name,))
        network_alive = (not member.expelled) and self._network_alive(member, ts)
        progressing = (not member.expelled) and not self._poll_stale(member, ts)
        return {
            "consumer": name,
            "network_alive": network_alive,
            "progressing": progressing,
            "broker_considers_active": network_alive,
            "should_be_active": network_alive and progressing,
            "generation": member.generation,
            "partitions": sorted(member.partitions),
            "last_heartbeat": member.last_heartbeat,
            "last_poll": member.last_poll,
        }

    def lag(self):
        """Actual lag per partition: simulated log end minus committed."""
        partitions = set(self.log_end) | set(self.committed)
        return {
            p: self.log_end.get(p, 0) - self.committed.get(p, 0)
            for p in sorted(partitions)
        }

    def report(self):
        return {
            "simulated": True,
            "now": self.now,
            "generation": self.generation,
            "consumers": {
                name: self.consumer_status(name) for name in sorted(self.members)
            },
            "lag": self.lag(),
            "findings": list(self.findings),
            "erroneous_takeovers": [
                f for f in self.findings if f["type"] == "erroneous_takeover"
            ],
            "duplicate_assignments": [
                f for f in self.findings if f["type"] == "duplicate_assignment"
            ],
            "recovery_actions": list(self.recovery_actions),
        }
