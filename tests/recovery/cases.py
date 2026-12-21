"""Fault paths that require actual Compose processes and connections."""

import datetime as dt
import http.client
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
import queue
import threading
import uuid

from harness import ADVISORY_KEY, API, business, pg_time, response_view, slots, task, until, utc


def rec01(stack):
    keep = stack.submit("Keep", 2)[0]["task"]
    stack.stop()
    before = stack.state("before acceptance")
    accepted, _ = stack.submit("Offline", 4, pending=True)
    opid = accepted["id"]
    stack.get("/readyz")
    view = stack.snapshot()
    assert view["oldestPendingAt"] and [t["id"] for t in view["tasks"]] == [keep["id"]], view
    slots(view, keep, "node-b", 0, 1)
    stack.pending_state(before, opid, "S2 API ready with both workers offline")
    assert not stack.events(opid)

    stack.start()
    result = stack.resolved(opid, 201)
    view = stack.snapshot()
    slots(view, keep, "node-b", 0, 1)
    slots(view, result["task"], "node-a", 0, 1, 2, 3)
    after = stack.committed_state(before, view, opid, 201, tasks=2, allocations=6)
    assert after["tasks"][0] == before["tasks"][0]
    stack.check_event(opid, 201, placed=1)


def install_trigger(stack, table, event, condition, fail):
    failure = "RAISE EXCEPTION 'recovery fixture at %', TG_TABLE_NAME;" if fail else ""
    stack.sql(f"""CREATE FUNCTION recovery_fault() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM set_config('lock_timeout', '0', true);
            PERFORM pg_advisory_xact_lock({ADVISORY_KEY});
            {failure}
            RETURN NEW;
        END $$;
        CREATE TRIGGER recovery_fault BEFORE {event} ON {table}
        FOR EACH ROW WHEN ({condition}) EXECUTE FUNCTION recovery_fault();""")


def remove_trigger(stack, table):
    stack.sql(f"DROP TRIGGER recovery_fault ON {table}; DROP FUNCTION recovery_fault();")


def submit_rollback(stack, table, event, condition, query, name, gpus, node):
    # A4 covers rollback of a completion/placement. These cases additionally
    # verify that a new task insert and revision do not leak from submission.
    original, replacement = stack.workers
    stack.stop()
    before = stack.state("before acceptance")
    install_trigger(stack, table, event, condition, fail=True)
    accepted, _ = stack.submit(name, gpus, pending=True)
    opid = accepted["id"]
    with stack.control(f"SELECT pg_advisory_xact_lock({ADVISORY_KEY});") as blocker:
        stack.start(original)
        stack.wait_lock(query, blocker)
        during = stack.pending_state(before, opid, "S2 worker in mutation, uncommitted")
    stack.wait_exit(original, 1)
    after = stack.pending_state(before, opid, "S2 after failed cycle")
    assert business(during) == business(after) and not stack.events(opid)
    lines = stack.logs(original).splitlines()
    assert any(opid in line and "recovery fixture" in line and "P0001" in line for line in lines), lines

    remove_trigger(stack, table)
    stack.start(replacement)
    result = stack.resolved(opid, 201)
    view = stack.snapshot()
    slots(view, result["task"], node, *range(gpus))
    stack.committed_state(before, view, opid, 201, tasks=1, allocations=gpus)
    stack.check_event(opid, 201, placed=1, worker=replacement)


def rec03(stack):
    submit_rollback(stack, "allocations", "INSERT", "NEW.slot=1", "INSERT INTO allocations", "Split", 4, "node-a")


def rec04(stack):
    submit_rollback(stack, "operations", "UPDATE", "OLD.state='PENDING' AND NEW.state='APPLIED'",
                    "UPDATE operations", "Receipt", 2, "node-b")


def rec05(stack):
    original, replacement = stack.workers
    stack.stop()
    before = stack.state("before acceptance")
    install_trigger(stack, "operations", "UPDATE", "OLD.state='PENDING'", fail=False)
    accepted, _ = stack.submit("Takeover", 4, pending=True)
    opid = accepted["id"]
    with stack.control(f"SELECT pg_advisory_xact_lock({ADVISORY_KEY});") as blocker:
        stack.start(original)
        primary = stack.wait_lock("UPDATE operations", blocker)
        during = stack.pending_state(before, opid, "S2 primary uncommitted")
        stack.start(replacement)
        secondary = stack.wait_lock("FOR NO KEY UPDATE", primary)
        assert primary != secondary
        # Even a killed client can leave a PostgreSQL backend blocked in a query.
        # Terminate only the observed worker backend, while still behind our lock.
        stack.command(["docker", "kill", "--signal", "KILL", original])
        stopped = stack.sql(f"""SELECT pg_terminate_backend(pid, 1000) FROM pg_stat_activity
            WHERE pid={primary} AND usename='worker_login' AND wait_event_type='Lock'
              AND query LIKE '%UPDATE operations%' AND {blocker}=ANY(pg_blocking_pids(pid))""")
        assert stopped in ("", "t"), stopped
        stack.wait_exit(original, 137)
        assert stack.wait_lock("UPDATE operations", blocker) != primary
        after = stack.pending_state(before, opid, "S2 successor holds rolled-back transaction's lock")
        assert business(during) == business(after) and not stack.events(opid)

    result = stack.resolved(opid, 201)
    remove_trigger(stack, "operations")
    view = stack.snapshot()
    slots(view, result["task"], "node-a", 0, 1, 2, 3)
    stack.committed_state(before, view, opid, 201, tasks=1, allocations=4)
    stack.check_event(opid, 201, placed=1, worker=replacement)


def rec06(stack):
    original, replacement = stack.workers
    stack.stop(replacement)
    payload = {"name": "Committed", "gpus": 1}
    key = str(uuid.uuid4())
    forwarded = queue.Queue()

    class DropResponse(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                path = f"{API}/tasks"
                assert self.path == path and self.headers["Idempotency-Key"] == key
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                headers = {name: self.headers[name] for name in (
                    "Content-Type", "Idempotency-Key", "X-Cluster-Generation")}
                upstream = http.client.HTTPConnection("127.0.0.1", stack.port, timeout=8)
                try:
                    upstream.request("POST", path, raw, headers)
                    response = upstream.getresponse()
                    body = json.loads(response.read())
                finally:
                    upstream.close()
                assert response.status in (201, 202), (response.status, body)
                opid = stack.operation_for_key(key)
                result = stack.resolved(opid, 201)
                if response.status == 201:
                    assert body == result
                else:
                    assert body["id"] == opid
                stack.evidence.json("proxy.jsonl", dict(time=utc(), upstreamStatus=response.status,
                    upstreamResponse=body, downstreamResponseBytes=0, key=key, operation=opid))
                forwarded.put((opid, result))
                # Return without sending any status line, headers, or body.
            except Exception as exc:
                forwarded.put(exc)

    with HTTPServer(("127.0.0.1", 0), DropResponse) as proxy:
        proxy.timeout = 8
        forwarder = threading.Thread(target=proxy.handle_request)
        forwarder.start()
        try:
            response = stack.request(f"{API}/tasks", payload, key, proxy.server_port)
        finally:
            forwarder.join(timeout=36)
        assert not forwarder.is_alive(), "response-loss forwarder did not stop"
    observed = forwarded.get_nowait()
    if isinstance(observed, Exception):
        raise observed
    assert response.status is None and (response.error or "").startswith("RemoteDisconnected"), response
    opid, original_result = observed
    before = stack.state("S3 operation committed before response was dropped")
    assert len(before["tasks"]) == len(before["ops"]) == len(before["alloc"]) == 1, before
    stack.check_event(opid, 201, placed=1, worker=original)

    stack.kill(original)
    stack.start(replacement)
    until(lambda: stack.healthy(replacement), "replacement ready after losing original responder")
    result, _ = stack.submit("Committed", 1, key=key)
    assert result == original_result
    slots(stack.snapshot(), result["task"], "node-b", 0)
    assert business(stack.state("S4 same key and request replayed")) == business(before)
    stack.check_event(opid, 201, placed=1, worker=original)


def rec07(stack):
    original, _ = stack.workers
    stack.stop()
    stack.sql("ALTER ROLE worker_login SET application_name='recovery_listener_probe';")
    stack.start(original)
    until(lambda: stack.healthy(original), "worker ready before interrupting LISTEN")
    listen = "usename='worker_login' AND application_name='recovery_listener_probe' AND query='LISTEN platform_operations'"
    try:
        listener = int(until(lambda: stack.sql(f"SELECT pid FROM pg_stat_activity WHERE {listen}"), "LISTEN session"))
        assert int(stack.sql(f"""SELECT count(*) FROM pg_stat_activity
            WHERE application_name='recovery_listener_probe' AND pid<>{listener}""")) >= 1
        stack.sql(f"ALTER ROLE worker_login CONNECTION LIMIT 1; SELECT pg_terminate_backend({listener});")
        until(lambda: "worker notification listener disconnected" in stack.logs(original), "listener disconnection log")
        until(lambda: "too many connections for role" in stack.logs(original), "listener reconnection prevented")
        assert stack.snapshot()["tasks"] == []
        result, key = stack.submit("NoNotify", 1)
        opid = stack.operation_for_key(key)
        assert stack.sql(f"SELECT count(*) FROM pg_stat_activity WHERE {listen}") == "0"
        slots(stack.snapshot(), result["task"], "node-b", 0)
        stack.check_event(opid, 201, placed=1, worker=original)
        stack.state("S3 normal scan committed while LISTEN was disconnected")
    finally:
        stack.sql("ALTER ROLE worker_login CONNECTION LIMIT -1;")

    until(lambda: stack.sql(f"SELECT count(*) FROM pg_stat_activity WHERE {listen}") == "1", "listener restored")
    result, key = stack.submit("Next", 1)
    slots(stack.snapshot(), result["task"], "node-b", 1)
    stack.check_event(stack.operation_for_key(key), 201, placed=1, worker=original)
    after = stack.state("S4 listener restored")
    assert len(after["ops"]) == len(after["tasks"]) == len(after["alloc"]) == after["cluster"][0]["revision"] == 2, after


def rec08(stack):
    before = stack.state("before cluster lock acquisition")
    with stack.control("SELECT id FROM cluster WHERE id='local' FOR NO KEY UPDATE;") as blocker:
        accepted, _ = stack.submit("LockWait", 1, pending=True)
        opid = accepted["id"]
        stack.wait_lock("FOR NO KEY UPDATE", blocker)
        until(lambda: any("worker scan will retry" in line and "55P03" in line for line in stack.logs().splitlines()),
              "worker lock timeout log", timeout=8)
        stack.pending_state(before, opid, "S2 pending receipt retained after lock timeout")
        assert not stack.events(opid)

    result = stack.resolved(opid, 201)
    view = stack.snapshot()
    slots(view, result["task"], "node-b", 0)
    stack.committed_state(before, view, opid, 201, tasks=1, allocations=1)
    stack.check_event(opid, 201, placed=1)


def rec09(stack):
    before = stack.state("before outage")
    key = str(uuid.uuid4())
    with stack.disconnect_db():
        stack.get("/livez")
        stack.get("/readyz", 503)
        stack.get(f"{API}/snapshot", 503)
        reject, _ = stack.submit("StoreDown", 1, expected=503, key=key)
        assert reject["code"] == "STORE_UNAVAILABLE", reject
        cut = stack.state("S2 DB local socket available while service network is disconnected")
        assert business(cut) == business(before)

    until(lambda: stack.request("/readyz").status == 200, "API readiness after DB network restoration", timeout=25)
    assert business(stack.state("network restored before retry")) == business(before)
    assert stack.snapshot()["generation"] == stack.generation
    result, _ = stack.submit("StoreDown", 1, key=key)
    opid = stack.operation_for_key(key)
    view = stack.snapshot()
    slots(view, result["task"], "node-b", 0)
    stack.committed_state(before, view, opid, 201, tasks=1, allocations=1)
    stack.check_event(opid, 201, placed=1)


def rec10(stack):
    stack.stop()
    head = stack.sql("""INSERT INTO operations(cluster_id,tenant_id,key,kind,payload_version,payload)
        VALUES('local','local',gen_random_uuid(),'submit',999,'{"name":"future","gpus":1}') RETURNING id""")
    before = stack.state("S1 only poisoned head before worker startup")
    assert [op["id"] for op in before["ops"]] == [head], before
    stack.start()
    for worker in stack.workers:
        stack.wait_exit(worker, 1)
        assert not stack.healthy(worker)
        lines = stack.logs(worker).splitlines()
        assert sum(head in line and "unsupported payload version 999" in line for line in lines) == 1, lines

    # Acceptance is deliberately AFTER both workers have failed startup.
    stack.get("/readyz")
    accepted, _ = stack.submit("Behind", 1, pending=True)
    behind = accepted["id"]
    stack.pending(head)
    after = stack.pending_state(before, behind, "S2 behind accepted after the poisoned-head failures")
    assert [(op["id"], op["payload_version"], op["state"], op["result"], op["resolved_at"]) for op in after["ops"]] == [
        (head, 999, "PENDING", None, None), (behind, 1, "PENDING", None, None)], after
    assert after["ops"][0]["payload"] == {"name": "future", "gpus": 1}
    assert not stack.events(head) and not stack.events(behind)


def timed_queue(stack):
    a = stack.submit("A", 4, 30)[0]["task"]
    b = stack.submit("B", 2)[0]["task"]
    queued = stack.submit("Q", 1, 10)[0]["task"]
    view = stack.snapshot()
    q = task(view, queued)
    assert q["status"] == "QUEUED" and q["startedAt"] is None and q["deadlineAt"] is None, q
    return a, b, queued, view


def rebase(stack, target, seconds):
    count = stack.sql(f"""WITH stamp AS (SELECT clock_timestamp()+interval '{seconds} seconds' AS d),
        rebased AS (UPDATE tasks SET created_at=d-duration_seconds*interval '1 second',
            started_at=d-duration_seconds*interval '1 second', deadline_at=d FROM stamp
            WHERE cluster_id='local' AND id={int(target['id'])} AND status='RUNNING' RETURNING id)
        SELECT count(*) FROM rebased""")
    assert count == "1", count


def check_expiration(view, baseline, a, b, queued):
    expired, stable, placed = (task(view, row) for row in (a, b, queued))
    assert expired["status"] == "COMPLETED" and pg_time(expired["finishedAt"]) == pg_time(expired["deadlineAt"]), expired
    assert placed["status"] == "RUNNING" and placed["durationSeconds"] == 10, placed
    assert pg_time(placed["deadlineAt"]) - pg_time(placed["startedAt"]) == dt.timedelta(seconds=10), placed
    assert pg_time(placed["startedAt"]) >= pg_time(expired["deadlineAt"])
    assert stable == b, stable
    assert int(view["revision"]) == int(baseline["revision"]) + 1
    slots(view, a, "node-a")
    slots(view, b, "node-b", 0, 1)
    slots(view, queued, "node-a", 0)
    return placed


def wait_snapshot(stack, expected, status, timeout):
    def check():
        view = stack.snapshot()
        return view if task(view, expected)["status"] == status else None

    return until(check, f"snapshot task {expected['id']} to be {status}", timeout=timeout)


def clk01(stack):
    a, b, queued, baseline = timed_queue(stack)
    rebase(stack, a, seconds=2)
    before = stack.state("S1 before automatic expiration")
    assert pg_time(before["observed"]) < pg_time(before["tasks"][0]["deadline_at"])
    first = wait_snapshot(stack, a, "COMPLETED", timeout=12)
    running = check_expiration(first, baseline, a, b, queued)
    middle = stack.state("S3 first expiration and immediate placement")
    stack.check_version(first, middle)
    ar, br, qr = middle["tasks"]
    assert pg_time(ar["finished_at"]) == pg_time(ar["deadline_at"])
    assert br == before["tasks"][1] and pg_time(qr["started_at"]) == pg_time(running["startedAt"])

    final = wait_snapshot(stack, queued, "COMPLETED", timeout=18)
    completed = task(final, queued)
    assert pg_time(completed["finishedAt"]) == pg_time(running["deadlineAt"]), completed
    assert int(final["revision"]) == int(baseline["revision"]) + 2
    assert task(final, b) == b
    slots(final, queued, "node-a")
    slots(final, b, "node-b", 0, 1)
    after = stack.state("S4 second automatic expiration")
    assert before["ops"] == middle["ops"] == after["ops"] and len(after["ops"]) == 3, after
    assert after["tasks"][:2] == middle["tasks"][:2]
    assert pg_time(after["tasks"][2]["finished_at"]) == pg_time(qr["deadline_at"])
    assert len(after["alloc"]) == 2
    stack.check_version(final, after)

    def expirations():
        lines = [line for line in stack.events('""') if "expired=1" in line]
        return lines if len(lines) >= 2 else None

    lines = until(expirations, "two automatic expiration commit logs", timeout=6)
    assert len(lines) == 2, lines
    for view, count in [(first, 1), (final, 0)]:
        assert sum(f"revision={view['revision']} " in line and f"expired=1 placed={count}" in line for line in lines) == 1, lines


def clk02(stack):
    a = stack.submit("A", 1, 30)[0]["task"]
    before = stack.state("S1 running with deadline in the future")
    assert pg_time(before["observed"]) < pg_time(a["deadlineAt"])
    canceled = stack.action(a, "cancel")["task"]
    assert canceled["status"] == "CANCELED" and canceled["deadlineAt"] == a["deadlineAt"], canceled
    view = stack.snapshot()
    slots(view, a, "node-b")
    assert task(view, a) == canceled
    opid = stack.sql("SELECT id FROM operations WHERE kind='cancel'")
    after = stack.committed_state(before, view, opid, 200, tasks=1, allocations=0)
    row = after["tasks"][0]
    assert pg_time(row["finished_at"]) == pg_time(after["ops"][-1]["resolved_at"]) < pg_time(row["deadline_at"])
    assert task(stack.snapshot(), a) == canceled
    stack.check_event(opid, 200, placed=0)


def clk04(stack):
    a, b, queued, baseline = timed_queue(stack)
    stack.stop()
    rebase(stack, a, seconds=4)
    before = stack.state("S1 workers stopped before deadline")
    old = stack.snapshot()
    deadline = pg_time(task(old, a)["deadlineAt"])
    assert pg_time(before["observed"]) < deadline
    opid = stack.action(a, "cancel", pending=True)["id"]
    until(lambda: stack.sql(f"SELECT (clock_timestamp()>deadline_at)::int FROM tasks WHERE id={int(a['id'])}") == "1",
          "PostgreSQL deadline elapses while both workers are stopped", timeout=12)
    during = stack.pending_state(before, opid, "S2 elapsed deadline, workers still offline")
    assert pg_time(during["ops"][-1]["created_at"]) < deadline, during
    assert task(stack.snapshot(), a)["status"] == "RUNNING" and task(old, queued)["status"] == "QUEUED"
    assert not stack.events(opid)

    stack.start()
    conflict = stack.resolved(opid, 409)
    assert conflict["code"] == "INVALID_TRANSITION" and conflict["task"]["status"] == "COMPLETED", conflict
    view = stack.snapshot()
    placed = check_expiration(view, baseline, a, b, queued)
    assert pg_time(placed["startedAt"]) > deadline
    after = stack.committed_state(before, view, opid, 409, tasks=3, allocations=3)
    ar, br, qr = after["tasks"]
    assert pg_time(ar["finished_at"]) == pg_time(ar["deadline_at"]) == deadline
    assert br == before["tasks"][1]
    assert pg_time(placed["startedAt"]) == pg_time(qr["started_at"]) == pg_time(after["ops"][-1]["resolved_at"])
    stack.check_event(opid, 409, placed=1, expired=1)


def iso03(stack):
    key = str(uuid.uuid4())
    stack.command(stack.compose + ["run", "--rm", "--no-deps", "-e", "SCHEDULER_POLICY=strict-best",
                                   "-e", f"RELEASE_ID={key}", "configure"], timeout=40)
    before = stack.state("S1 legitimate system configuration")
    assert len(before["ops"]) == 1 and before["ops"][0]["tenant_id"] == "system"
    assert before["cluster"][0]["policy"] == "strict-best"
    opid = before["ops"][0]["id"]
    stack.receipt(opid, 404)
    for field, value in [("tenantId", "system"), ("clusterId", "other")]:
        stack.post("/tasks", {"name": "Bad", "gpus": 1, field: value}, 400)
    probes = [
        ("platform_api", "UPDATE tasks SET status='CANCELED'"),
        ("platform_api", "DELETE FROM allocations"),
        ("platform_api", """INSERT INTO operations(cluster_id,tenant_id,key,kind,payload)
            VALUES('local','system',gen_random_uuid(),'configure','{"policy":"skip-first"}')"""),
        ("platform_configure", """INSERT INTO operations(cluster_id,tenant_id,key,kind,payload)
            VALUES('local','local',gen_random_uuid(),'submit','{"name":"Bad","gpus":1}')"""),
    ]
    for role, query in probes:
        stack.sql(f"BEGIN; SET LOCAL ROLE {role}; {query}; ROLLBACK;", error="42501")
    view = stack.snapshot()
    assert view["policy"] == "strict-best" and not view["tasks"], view
    assert business(before) == business(stack.state("S3 rejected writes, same policy and data"))
    stack.check_event(opid, 200, placed=0)


def iso04(stack):
    a = stack.submit("A", 4)[0]["task"]
    b = stack.submit("B", 1)[0]["task"]
    queued = stack.submit("Q", 4)[0]["task"]
    view = stack.snapshot()
    before = stack.state("before constraint probes")
    assert task(view, queued)["status"] == "QUEUED"
    slots(view, queued, "node-a")
    slots(view, a, "node-a", 0, 1, 2, 3)
    slots(view, b, "node-b", 0)
    for target, node, index, status, code in [
        (a, "node-a", 0, "RUNNING", "23505"),
        (b, "node-b", 99, "RUNNING", "23503"),
        (a, "node-b", 1, "RUNNING", "23503"),
        (queued, "node-b", 1, "RUNNING", "23503"),
        (b, "node-b", 1, "COMPLETED", "23514"),
    ]:
        stack.sql(f"""BEGIN; SET LOCAL ROLE platform_worker;
            INSERT INTO allocations(cluster_id,node,slot,task_id,task_status)
            VALUES ('local','{node}',{index},{int(target['id'])},'{status}'); ROLLBACK;""", error=code)
    assert business(before) == business(stack.state("after rejected probes and rollbacks"))
    assert response_view(view) == response_view(stack.snapshot())


def iso05(stack):
    a = stack.submit("A", 2)[0]["task"]
    before = stack.state("before partial allocation")
    stack.stop()
    stack.sql(f"DELETE FROM allocations WHERE cluster_id='local' AND task_id={int(a['id'])} AND node='node-b' AND slot=1")
    stack.start()
    for worker in stack.workers:
        stack.wait_exit(worker, 1)
        assert not stack.healthy(worker)
        assert f"task {a['id']} has 1 assigned slots; requested 2" in stack.logs(worker)
    opid = stack.submit("Behind", 1, pending=True)[0]["id"]
    stack.pending(opid)
    during = stack.state("S2 partial allocation, both workers refused startup")
    view = stack.snapshot()
    slots(view, a, "node-b", 0)
    assert during["tasks"] == before["tasks"] and during["cluster"] == before["cluster"]
    assert during["alloc"] == before["alloc"][:1] and during["ops"][:-1] == before["ops"]
    pending = during["ops"][-1]
    assert (pending["id"], pending["state"], pending["result"], pending["resolved_at"]) == (opid, "PENDING", None, None)
    assert not stack.events(opid)

    stack.sql(f"INSERT INTO allocations(cluster_id,node,slot,task_id) VALUES('local','node-b',1,{int(a['id'])})")
    stack.start()
    stack.workers_ready()
    result = stack.resolved(opid, 201)
    view = stack.snapshot()
    slots(view, a, "node-b", 0, 1)
    slots(view, result["task"], "node-a", 0)
    after = stack.committed_state(before, view, opid, 201, tasks=2, allocations=3)
    assert after["tasks"][0] == before["tasks"][0]
    stack.check_event(opid, 201, placed=1)


def iso06(stack):
    a = stack.submit("A", 4)[0]["task"]
    b = stack.submit("B", 2)[0]["task"]
    queued = stack.submit("Q", 1)[0]["task"]
    before = stack.state("before restart with the same volume")
    view = stack.snapshot()
    stack.stop(stack.api, *stack.workers)
    stack.stop(stack.db)
    stack.start(stack.db)
    until(lambda: stack.healthy(stack.db), "PostgreSQL healthy after restart")
    stack.start(*stack.workers, stack.api)
    until(lambda: stack.request("/readyz").status == 200, "API ready after restart")
    stack.workers_ready()
    assert response_view(view) == response_view(stack.snapshot())
    after = stack.state("same volume restored")
    assert business(after) == business(before) and after["migration"] == before["migration"]
    for index, op in enumerate(after["ops"]):
        assert stack.receipt(op["id"])["result"] == op["result"]
        stack.check_event(op["id"], 201, placed=0 if index == 2 else 1)

    assert stack.action(a, "complete")["task"]["status"] == "COMPLETED"
    view = stack.snapshot()
    slots(view, queued, "node-a", 0)
    slots(view, b, "node-b", 0, 1)
    slots(view, a, "node-a")
    opid = stack.sql("SELECT id FROM operations WHERE kind='complete'")
    stack.committed_state(before, view, opid, 200, tasks=3, allocations=3)
    stack.check_event(opid, 200, placed=1)
