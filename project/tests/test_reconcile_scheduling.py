"""A dispatcher tick delivers pending mail first and admits reconciliation only within a budget."""

from uuid import uuid4

from folded import service as service_module
from folded.client import Client
from folded.machine import Machine
from folded.model import Thread
from folded.service import Service


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class Backlog:
    """A store stand-in holding uncertain attempts for one recipient each."""

    def __init__(self, nexus_id):
        self.nexus_id = nexus_id
        self.attempts: dict[Thread, list[str]] = {}

    def unresolved(self, thread):
        return [{"attempt": a, "message_id": "m-" + a} for a in self.attempts.get(thread, [])]


def scheduler(tmp_path, monkeypatch, *, budget, cost):
    """A Service whose reconciliations are recorded and advance a fake clock by `cost`."""
    monkeypatch.setattr(service_module, "RECONCILE_BUDGET", budget)
    service = Service(Machine.create(tmp_path / "machine"))
    clock, calls = Clock(), []
    service._clock = clock

    def node(nexus_id, thread, operation, arguments, **_):
        assert operation == "native.reconcile", operation
        calls[-1].append(arguments["attempt"])
        clock.now += cost
        return {"outcome": "uncertain", "detail": "still unresolved"}

    service._node = node
    service._report = lambda *args: None
    return service, clock, calls


def run(service, calls, work, held=()):
    """One reconciliation pass; real-clock backoff is cleared except for keys deliberately held."""
    calls.append([])
    service._waiting = {k: v for k, v in service._waiting.items() if k in held}
    service._reconcile_due(work)
    return calls[-1]


def keyed(backlog, thread):
    return [
        ((backlog.nexus_id, thread.machine_id + "/claude/" + thread.session_id), backlog, thread)
    ]


def test_reconciliation_admits_only_within_the_budget_and_resumes_next_tick(tmp_path, monkeypatch):
    service, clock, calls = scheduler(tmp_path, monkeypatch, budget=5.0, cost=2.0)
    backlog = Backlog("n")
    thread = Thread(str(uuid4()), "claude", str(uuid4()))
    backlog.attempts[thread] = ["a1", "a2", "a3", "a4", "a5"]
    work = keyed(backlog, thread)
    first = run(service, calls, work)
    assert first == ["a1", "a2", "a3"], ("BUDGET_ADMISSION_WRONG", first)
    assert clock.now == 6.0, "AN ADMITTED RECONCILIATION WAS NOT ALLOWED TO FINISH"
    clock.now = 100.0
    second = run(service, calls, work)
    assert second == ["a4", "a5", "a1"], ("ROTATION_DID_NOT_RESUME_AFTER_THE_CURSOR", second)


def test_rotation_reaches_every_due_attempt_as_the_backlog_changes(tmp_path, monkeypatch):
    service, clock, calls = scheduler(tmp_path, monkeypatch, budget=3.0, cost=2.0)
    backlog = Backlog("n")
    thread = Thread(str(uuid4()), "claude", str(uuid4()))
    backlog.attempts[thread] = ["a1", "a2", "a3", "a4"]
    work = keyed(backlog, thread)
    address = work[0][0][1]
    held = {("n", address, "a2")}
    service._waiting[("n", address, "a2")] = (float("inf"), 60.0)
    ticks = [run(service, calls, work, held)]
    # a3 resolves (the cursor vanishes), a0 and a5 arrive on both sides of it, a2 becomes due.
    backlog.attempts[thread] = ["a0", "a1", "a2", "a4", "a5"]
    service._waiting.pop(("n", address, "a2"))
    for _ in range(3):
        clock.now += 10.0
        ticks.append(run(service, calls, work))
    assert ticks[0] == ["a1", "a3"], ("NOT_DUE_ATTEMPT_WAS_RECONCILED", ticks[0])
    assert ticks[1:] == [["a4", "a5"], ["a0", "a1"], ["a2", "a4"]], (
        "ROTATION_DID_NOT_RESUME_AT_THE_SUCCESSOR",
        ticks,
    )
    assert all(len(t) == len(set(t)) for t in ticks), "AN ATTEMPT WAS RECONCILED TWICE IN ONE TICK"
    reached = {a for t in ticks[1:] for a in t}
    assert reached == {"a0", "a1", "a2", "a4", "a5"}, ("A_DUE_ATTEMPT_WAS_STARVED", reached)


def test_rotation_resumes_at_the_successor_of_a_vanished_cursor():
    keys = [("n", "r", "a"), ("n", "r", "c"), ("n", "r", "d")]
    assert Service._rotation(keys, ("n", "r", "b")) == [keys[1], keys[2], keys[0]], (
        "VANISHED_CURSOR_RESTARTED_ROTATION"
    )
    assert Service._rotation(keys, None) == keys


def delivery(client, nexus_id, message_id, recipient):
    return next(
        r
        for r in client.call("status", {"message_id": message_id}, nexus_id)["deliveries"]
        if r["recipient"] == recipient
    )


def test_pending_delivery_precedes_backlog_reconciliation_and_nothing_is_replayed(
    tmp_path, fake_claude, running_service
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "backlog"})["nexus_id"]
        sender = client.call("coordinator.create", {"handle": "lead"}, nexus)["address"]
        held = Thread(machine.machine_id, "claude", str(uuid4()))
        ready = Thread(machine.machine_id, "claude", str(uuid4()))
        fake.live(held.session_id, hold=True)
        fake.live(ready.session_id)
        # "a-held" sorts before "b-ready", so its backlog is met first in the participant walk.
        for thread, handle in ((held, "a-held"), (ready, "b-ready")):
            client.call(
                "register",
                {"address": thread.as_dict(), "handle": handle, "route": fake.route()},
                nexus,
            )
        service, native, sent = server.service, server.service.native, []
        for text in ("first held input", "second held input"):
            envelope = client.prepare(nexus, sender, "a-held", text)
            client.submit(envelope)
            service._waiting.clear()
            service.tick()
            sent.append(envelope.id)
        before = [
            (c["state"], c["attempt"])
            for c in (delivery(client, nexus, m, held.as_dict()) for m in sent)
        ]
        assert [s for s, _ in before] == ["uncertain", "uncertain"], before
        frames = len(fake.frames)
        order, deliver, reconcile = [], native.deliver, native.reconcile

        def recorded_deliver(nexus_id, thread, *args, **kwargs):
            order.append(("deliver", thread.session_id))
            return deliver(nexus_id, thread, *args, **kwargs)

        def recorded_reconcile(nexus_id, thread, *args, **kwargs):
            order.append(("reconcile", thread.session_id))
            return reconcile(nexus_id, thread, *args, **kwargs)

        native.deliver, native.reconcile = recorded_deliver, recorded_reconcile
        envelope = client.prepare(nexus, sender, "b-ready", "ready recipient input")
        client.submit(envelope)
        service._waiting.clear()
        service.tick()
        assert order and order[0] == ("deliver", ready.session_id), (
            "RECONCILIATION RAN BEFORE A PENDING DELIVERY",
            order,
        )
        assert ("reconcile", held.session_id) in order, ("BACKLOG WAS NOT RECONCILED", order)
        assert delivery(client, nexus, envelope.id, ready.as_dict())["state"] == "delivered"
        after = [
            (c["state"], c["attempt"])
            for c in (delivery(client, nexus, m, held.as_dict()) for m in sent)
        ]
        assert after == before, ("SCHEDULING RECLASSIFIED AN UNCERTAIN DELIVERY", before, after)
        assert len(fake.frames) == frames + 1, "RECONCILIATION REPLAYED NATIVE INPUT"


class SlowRefresh(Backlog):
    """The admission refresh of an attempt's copies runs `during_refresh` first."""

    def __init__(self, nexus_id, during_refresh):
        super().__init__(nexus_id)
        self.reads, self.during_refresh = 0, during_refresh

    def unresolved(self, thread):
        self.reads += 1
        if self.reads > 1:
            self.during_refresh()
        return super().unresolved(thread)


def test_admission_is_rechecked_after_the_copies_refresh(tmp_path, monkeypatch):
    for limit in ("stop", "budget"):
        service, clock, calls = scheduler(tmp_path / limit, monkeypatch, budget=5.0, cost=2.0)

        def during_refresh(service=service, clock=clock, limit=limit):
            if limit == "stop":
                service.stopping.set()
            else:
                clock.now += 10.0

        thread = Thread(str(uuid4()), "claude", str(uuid4()))
        backlog = SlowRefresh("n", during_refresh)
        backlog.attempts[thread] = ["a1", "a2"]
        started = run(service, calls, keyed(backlog, thread))
        assert (started, service._reconcile_cursor) == ([], None), (
            "RECONCILIATION_STARTED_AFTER_THE_REFRESH_CROSSED_A_LIMIT",
            limit,
            started,
        )


def test_a_just_sent_attempt_is_reconciled_once_first_without_moving_the_rotation(
    tmp_path, monkeypatch
):
    service, clock, calls = scheduler(tmp_path, monkeypatch, budget=5.0, cost=2.0)
    backlog = Backlog("n")
    thread = Thread(str(uuid4()), "claude", str(uuid4()))
    backlog.attempts[thread] = ["a1", "a2", "a3", "a4", "a5"]
    work = keyed(backlog, thread)
    address = work[0][0][1]
    late = ("n", address, "a5")
    service._fresh[late] = clock.now + 100.0
    service._fresh_leads = False
    early = run(service, calls, work)
    assert early == ["a1", "a2", "a3"] and late in service._fresh, (
        "A_FRESH_ATTEMPT_WAS_PRIORITIZED_BEFORE_ITS_RECEIPT_COULD_LAND",
        early,
    )
    clock.now += 100.0
    service._fresh[("n", address, "resolved")] = clock.now
    service._fresh_leads = False
    first = run(service, calls, work)
    assert first == ["a5", "a4", "a1"], ("FRESH_ATTEMPT_DID_NOT_PRECEDE_THE_BACKLOG", first)
    assert service._fresh == {}, ("FRESH_ATTEMPT_RETAINED_AFTER_ONE_TRY", service._fresh)
    assert service._reconcile_cursor == ("n", address, "a1"), service._reconcile_cursor
    second = run(service, calls, work)
    assert second == ["a2", "a3", "a4"], ("FRESH_PRIORITY_MOVED_OR_REPEATED", second)
    service._fresh[("n", address, "a3")] = clock.now
    service._fresh_leads = True
    led = run(service, calls, work)
    assert led == ["a5", "a3", "a1"], ("FRESH_ATTEMPT_WAITED_A_WHOLE_ROTATION_LED_TICK", led)


def test_a_fresh_attempt_whose_backoff_expires_mid_tick_is_not_tried_again(tmp_path, monkeypatch):
    service, clock, calls = scheduler(tmp_path, monkeypatch, budget=5.0, cost=0.0)
    costs = {"z-fresh": 0.5, "a-old": 2.0}
    node = service._node

    def priced(nexus_id, thread, operation, arguments, **kwargs):
        result = node(nexus_id, thread, operation, arguments, **kwargs)
        clock.now += costs[arguments["attempt"]]
        return result

    service._node = priced
    backlog = Backlog("n")
    thread = Thread(str(uuid4()), "claude", str(uuid4()))
    backlog.attempts[thread] = ["a-old", "z-fresh"]
    work = keyed(backlog, thread)
    service._fresh[("n", work[0][0][1], "z-fresh")] = clock.now
    service._fresh_leads = False
    tick = run(service, calls, work)
    # z-fresh's 2 s backoff expires during a-old's call while budget remains.
    assert tick == ["z-fresh", "a-old"], ("AN_ATTEMPT_WAS_RECONCILED_TWICE_IN_ONE_TICK", tick)


def test_continuous_fresh_traffic_cannot_starve_the_backlog(tmp_path, monkeypatch):
    for fresh_cost in (2.0, 6.0):
        service, clock, calls = scheduler(
            tmp_path / str(fresh_cost), monkeypatch, budget=5.0, cost=0.0
        )
        node = service._node

        def priced(nexus_id, thread, operation, arguments, fresh_cost=fresh_cost, **kwargs):
            result = node(nexus_id, thread, operation, arguments, **kwargs)
            clock.now += fresh_cost if arguments["attempt"].startswith("f") else 2.0
            return result

        service._node = priced
        backlog = Backlog("n")
        thread = Thread(str(uuid4()), "claude", str(uuid4()))
        backlog.attempts[thread] = ["a-old", "b-old"]
        work = keyed(backlog, thread)
        address = work[0][0][1]
        ticks, cursors = [], []
        for n in range(8):
            arrivals = [f"f{n}-{i}" for i in range(3)]
            backlog.attempts[thread] = ["a-old", "b-old"] + arrivals
            service._fresh.update({("n", address, a): clock.now for a in arrivals})
            ticks.append(run(service, calls, work))
            cursors.append(service._reconcile_cursor)
        old = {a for t in ticks for a in t if a.endswith("-old")}
        assert old == {"a-old", "b-old"}, ("FRESH_TRAFFIC_STARVED_THE_BACKLOG", fresh_cost, ticks)
        # Every other tick the rotation is admitted first, so its cursor always advances.
        assert all(cursors[i] != cursors[i - 1] for i in range(1, 8, 2)), (
            "THE_ROTATION_STALLED_UNDER_FRESH_TRAFFIC",
            fresh_cost,
            cursors,
        )


def test_a_late_native_receipt_is_confirmed_ahead_of_the_backlog_without_replay(
    tmp_path, fake_claude, running_service
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "late"})["nexus_id"]
        sender = client.call("coordinator.create", {"handle": "lead"}, nexus)["address"]
        old, new = sorted(
            (Thread(machine.machine_id, "claude", str(uuid4())) for _ in range(2)),
            key=lambda t: t.session_id,
        )
        for thread, handle in ((old, "old"), (new, "new")):
            fake.live(thread.session_id, hold=True)
            client.call(
                "register",
                {"address": thread.as_dict(), "handle": handle, "route": fake.route()},
                nexus,
            )
        service, native = server.service, server.service.native
        backlog = client.prepare(nexus, sender, "old", "older unconfirmed input")
        client.submit(backlog)
        service._waiting.clear()
        service.tick()
        envelope = client.prepare(nexus, sender, "new", "just sent input")
        client.submit(envelope)
        service._waiting.clear()
        service.tick()
        sent = delivery(client, nexus, envelope.id, new.as_dict())
        assert sent["state"] == "uncertain", sent
        # The native receipt lands after the send; nothing else changes.
        fake.record(new.session_id, fake.frames[-1]["message"]["content"])
        frames, order, reconcile = len(fake.frames), [], native.reconcile

        def recorded_reconcile(nexus_id, thread, *args, **kwargs):
            order.append(thread.session_id)
            return reconcile(nexus_id, thread, *args, **kwargs)

        native.reconcile = recorded_reconcile
        service._waiting.clear()
        service._reconcile_cursor = None
        # Both sends were fresh; only the newer one's priority try is now due.
        assert len(service._fresh) == 2, service._fresh
        service._fresh = {k: 0.0 for k in service._fresh if k[1].endswith(new.session_id)}
        service.tick()
        assert order[:1] == [new.session_id], ("FRESH_RECEIPT_WAITED_BEHIND_THE_BACKLOG", order)
        assert delivery(client, nexus, envelope.id, new.as_dict())["state"] == "delivered"
        assert delivery(client, nexus, backlog.id, old.as_dict())["state"] == "uncertain"
        assert service._reconcile_cursor[1].endswith(old.session_id), service._reconcile_cursor
        assert len(fake.frames) == frames, "RECONCILIATION REPLAYED NATIVE INPUT"


def test_reconcile_evicts_withdrawn_attempts_from_waiting_backoff_map(
    tmp_path, fake_claude, running_service
):
    from folded.service import canonical_address

    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    fake.live(thread.session_id, hold=True)
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "evict"})["nexus_id"]
        sender = client.call("coordinator.create", {"handle": "lead"}, nexus)["address"]
        client.call(
            "register",
            {"address": thread.as_dict(), "handle": "evict", "route": fake.route()},
            nexus,
        )
        service = server.service
        envelope = client.prepare(nexus, sender, "evict", "back off then withdraw")
        client.submit(envelope)
        service._waiting.clear()
        service.tick()
        attempt = delivery(client, nexus, envelope.id, thread.as_dict())["attempt"]
        key = (nexus, canonical_address(thread), attempt)
        service._waiting[key] = (1, 1e12)
        client.call("acknowledge", {"message_id": envelope.id, "address": thread.as_dict()}, nexus)
        service.tick()
        assert key not in service._waiting, "STALE_WAITING_BACKOFF_LEAKED"
