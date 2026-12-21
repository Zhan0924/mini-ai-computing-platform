"""Scoped Compose controls and HTTP / PostgreSQL / worker evidence."""

from contextlib import contextmanager
from dataclasses import dataclass
import datetime as dt
import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import select
import subprocess
import time
from typing import Optional
import uuid


API = "/api/v1"
ADVISORY_KEY = "hashtext(current_schema()::text), hashtext('recovery fixture')"


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def pg_time(value):
    # Python versions before 3.11 require exactly 3 or 6 fractional digits.
    return dt.datetime.fromisoformat(re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"),
                                            value.replace("Z", "+00:00")))


def redact(text):
    return re.sub(r"postgres(?:ql)?://[^\s\"']+", "[redacted PostgreSQL URL]", text)


def until(predicate, description, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.15)
    raise TimeoutError(description)


def response_view(snapshot):
    return {key: value for key, value in snapshot.items() if key != "serverTime"}


def task(snapshot, expected):
    return next(row for row in snapshot["tasks"] if row["id"] == expected["id"])


def slots(snapshot, expected, node, *indices):
    actual = [(n["name"], s["index"]) for n in snapshot["nodes"] for s in n["slots"]
              if s["taskId"] == expected["id"]]
    assert actual == [(node, index) for index in indices], (expected["id"], actual, node, indices)


def business(state):
    return tuple(state[name] for name in ("cluster", "ops", "tasks", "alloc"))


@dataclass
class Response:
    status: Optional[int]
    body: object
    headers: dict
    key: Optional[str]
    error: Optional[str]


class Evidence:
    def __init__(self, directory):
        self.directory = directory
        self.started = utc()

    def log(self, name, text):
        with (self.directory / name).open("a", encoding="utf-8") as f:
            f.write(redact(text) + "\n")

    def json(self, name, value):
        self.log(name, json.dumps(value, ensure_ascii=False))


class Stack:
    def __init__(self, project, port, evidence):
        self.port = port
        self.evidence = evidence
        self.compose = ["docker", "compose", "--project-name", project, "--file", "compose.yaml"]
        if os.environ.get("QA_SUBNET"):
            self.compose.extend(["--file", str(Path(os.environ["QA_OUT"]) / "networks.json")])
        self.api = self._container("api", project)
        self.db = self._container("db", project)
        self.workers = self._containers("worker", project, 2)
        if self._api_port() != port:
            raise RuntimeError("PORT does not match the selected project's API")
        self._verify_db_volume(project)
        self.network, self.db_aliases, self.worker_ips = self._verify_db_network(project)
        self.health_checks = {}
        for container in (self.db, *self.workers):
            check = self.inspect(container, "{{json .Config.Healthcheck.Test}}")
            if not check or check[0] != "CMD":
                raise RuntimeError("expected a Compose exec-form healthcheck")
            self.health_checks[container] = check[1:]
        # Only the validated, project-owned container receives admin/control SQL.
        self.psql = ["docker", "exec", "-i", self.db, "sh", "-c",
                     'exec psql -XqAt -U "${POSTGRES_USER:-postgres}" -d "$POSTGRES_DB" '
                     '-v ON_ERROR_STOP=1 -v VERBOSITY=verbose "$@"', "recovery-psql"]
        self.generation = ""
        self.evidence.json("targets.jsonl", {"project": project, "loopbackPort": port, "api": self.api,
                                             "db": self.db, "workers": self.workers, "network": self.network})

    def command(self, args, timeout=25, check=True):
        proc = subprocess.run(args, text=True, capture_output=True, timeout=timeout)
        self.evidence.log("commands.log", f"{utc()} {args!r} exit={proc.returncode}\n{proc.stdout}{proc.stderr}")
        if check and proc.returncode:
            raise RuntimeError(f"{args[0]} command exited {proc.returncode}; see commands.log")
        return proc

    def inspect(self, container, fmt):
        return json.loads(self.command(["docker", "inspect", "--type", "container", "--format", fmt,
                                        container]).stdout)

    def _containers(self, service, project, count):
        out = self.command(self.compose + ["ps", "--all", "--quiet", service]).stdout.splitlines()
        if len(out) != count or len(set(out)) != count:
            raise RuntimeError(f"expected {count} Compose {service} container(s), found {len(out)}")
        by_number = {}
        for container in out:
            labels = self.inspect(container, "{{json .Config.Labels}}")
            if (labels.get("com.docker.compose.project") != project or
                    labels.get("com.docker.compose.service") != service or
                    labels.get("com.docker.compose.oneoff", "").lower() != "false"):
                raise RuntimeError(f"refusing to target a container outside {project}/{service}")
            number = int(labels["com.docker.compose.container-number"])
            by_number[number] = container
        if len(by_number) != count:
            raise RuntimeError(f"duplicate Compose container number for {service}")
        return tuple(by_number[number] for number in sorted(by_number))

    def _container(self, service, project):
        return self._containers(service, project, 1)[0]

    def _api_port(self):
        ports = self.inspect(self.api, "{{json .NetworkSettings.Ports}}")
        published = {name: bindings for name, bindings in ports.items() if bindings}
        bindings = published.get("8080/tcp", [])
        if len(published) != 1 or len(bindings) != 1 or bindings[0]["HostIp"] != "127.0.0.1":
            raise RuntimeError("expected one loopback-only API binding on container port 8080")
        return int(bindings[0]["HostPort"])

    def _verify_db_volume(self, project):
        mounts = self.inspect(self.db, "{{json .Mounts}}")
        writable = [m for m in mounts if m["RW"]]
        if len(writable) != 1 or writable[0]["Type"] != "volume":
            raise RuntimeError("refusing to modify PostgreSQL without one project-owned writable volume")
        labels = json.loads(self.command(["docker", "volume", "inspect", "--format", "{{json .Labels}}",
                                          writable[0]["Name"]]).stdout)
        if not labels or labels.get("com.docker.compose.project") != project or labels.get("com.docker.compose.volume") != "pgdata":
            raise RuntimeError("PostgreSQL volume does not belong to this recovery project")

    def _verify_db_network(self, project):
        networks = self.inspect(self.db, "{{json .NetworkSettings.Networks}}")
        if len(networks) != 1:
            raise RuntimeError("expected the database to have exactly one private network")
        network, config = next(iter(networks.items()))
        metadata = json.loads(self.command(["docker", "network", "inspect", "--format",
                                            '{{json .Labels}}', network]).stdout)
        if (not metadata or metadata.get("com.docker.compose.project") != project or
                metadata.get("com.docker.compose.network") != "private" or "db" not in config["Aliases"]):
            raise RuntimeError("database must use the project's own private network and db alias")
        worker_ips = []
        for container in (self.api, *self.workers):
            attachments = self.inspect(container, "{{json .NetworkSettings.Networks}}")
            private = attachments.get(network, {})
            if private.get("NetworkID") != config["NetworkID"]:
                raise RuntimeError("API and workers must be attached to the project's database network")
            if container in self.workers:
                worker_ips.append(str(ipaddress.ip_address(private["IPAddress"])))
        return config["NetworkID"], config["Aliases"], worker_ips

    def stop(self, *containers):
        self.command(["docker", "stop", "--time", "1", *(containers or self.workers)])

    def start(self, *containers):
        self.command(["docker", "start", *(containers or self.workers)])
        if self.api in containers:
            # Docker may reassign the ephemeral host port when the same API container restarts.
            self.port = self._api_port()
            self.evidence.json("targets.jsonl", {"api": self.api, "loopbackPort": self.port})

    def healthy(self, container):
        return self.command(["docker", "exec", container, *self.health_checks[container]], timeout=4,
                            check=False).returncode == 0

    def workers_ready(self):
        until(lambda: all(self.healthy(worker) for worker in self.workers), "both workers to become ready")

    def wait_exit(self, container, expected):
        def exited():
            state = self.inspect(container, "{{json .State}}")
            return state if state["Status"] == "exited" else None

        state = until(exited, f"container {container} to exit", timeout=10)
        assert state["ExitCode"] == expected, state

    def kill(self, container):
        self.command(["docker", "kill", "--signal", "KILL", container])
        self.wait_exit(container, 137)

    def logs(self, container=None):
        args = (["docker", "logs", "--timestamps", "--since", self.evidence.started, container]
                if container else self.compose + ["logs", "--no-color", "--timestamps", "--since",
                                                   self.evidence.started, "api", "worker", "db"])
        proc = subprocess.run(args, text=True, capture_output=True, timeout=10)
        if proc.returncode:
            self.evidence.log("commands.log", proc.stderr)
            raise RuntimeError("could not retrieve service logs")
        return redact(proc.stdout + proc.stderr)

    def events(self, opid, container=None):
        return [line for line in self.logs(container).splitlines()
                if "worker cycle committed" in line and f"operation={opid} " in line]

    def check_event(self, opid, code, placed, expired=0, worker=None):
        events = until(lambda: self.events(opid), f"commit log for {opid}", timeout=6)
        assert len(events) == 1 and f"result={code} " in events[0] and f" expired={expired} placed={placed}" in events[0], events
        if worker:
            assert len(self.events(opid, worker)) == 1, f"wrong worker committed {opid}"

    @contextmanager
    def disconnect_db(self):
        self.command(["docker", "network", "disconnect", self.network, self.db])
        try:
            yield
        finally:
            aliases = [item for alias in self.db_aliases for item in ("--alias", alias)]
            self.command(["docker", "network", "connect", *aliases, self.network, self.db])

    def sql(self, statement, error=None):
        proc = subprocess.run(self.psql + ["-c", statement], text=True, capture_output=True, timeout=8)
        self.evidence.log("sql.log", f"{utc()} SQL: {statement}\nexit={proc.returncode}\n{proc.stdout}{proc.stderr}")
        if error:
            assert proc.returncode and f" {error}:" in proc.stderr, (error, proc.returncode, proc.stderr)
        else:
            assert proc.returncode == 0, proc.stderr
        return proc.stdout.strip()

    @contextmanager
    def control(self, statement):
        """Hold a live psql transaction and expose the exact blocker backend PID."""
        proc = subprocess.Popen(self.psql, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT)
        self.evidence.log("sql.log", f"{utc()} CONTROL SQL: BEGIN; {statement}")
        succeeded = False
        try:
            proc.stdin.write(f"BEGIN; {statement}\nSELECT 'RECOVERY_CONTROL:' || pg_backend_pid();\n")
            proc.stdin.flush()
            data = b""
            end = time.monotonic() + 6
            while time.monotonic() < end:
                if not select.select([proc.stdout], [], [], 0.25)[0]:
                    continue
                chunk = os.read(proc.stdout.fileno(), 4096)
                data += chunk
                ready = re.search(rb"(?m)^RECOVERY_CONTROL:(\d+)\r?\n", data)
                if ready:
                    break
                if not chunk:
                    raise RuntimeError("control SQL session exited before acquiring lock")
            else:
                raise TimeoutError("control SQL lock acquisition")
            self.evidence.log("sql.log", data.decode(errors="replace").strip())
            yield int(ready[1])
            succeeded = True
        finally:
            try:
                tail, _ = proc.communicate("ROLLBACK;\n", timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                tail, _ = proc.communicate()
            self.evidence.log("sql.log", f"{utc()} CONTROL END: exit={proc.returncode}\n{tail}")
            if succeeded and proc.returncode:
                raise RuntimeError("control SQL session did not release cleanly")

    def wait_lock(self, query, blocker):
        return int(until(lambda: self.sql(f"""
            SELECT pid FROM pg_stat_activity
            WHERE usename='worker_login' AND wait_event_type='Lock'
              AND query LIKE '%{query}%' AND {blocker}=ANY(pg_blocking_pids(pid))
            ORDER BY pid LIMIT 1"""), f"worker blocked by {blocker} on {query}", timeout=7))

    def bootstrap(self):
        until(lambda: self.healthy(self.db), "database to become healthy")
        self.workers_ready()
        until(lambda: self.request("/readyz").status == 200, "API to become ready")
        # Read and verify the seed before making any change, even in a miniqa project.
        identity = json.loads(self.sql("""SELECT json_build_object('database',current_database(),
            'clusters',ARRAY(SELECT id FROM cluster ORDER BY id),
            'empty',NOT EXISTS(SELECT FROM operations) AND NOT EXISTS(SELECT FROM tasks)
                AND NOT EXISTS(SELECT FROM allocations),
            'generation',(SELECT generation FROM cluster WHERE id='local'),
            'observer_exists',EXISTS(SELECT FROM pg_roles WHERE rolname='recovery_observer'))"""))
        generation = identity.pop("generation")
        if identity != {"database": "platform", "clusters": ["local"], "empty": True, "observer_exists": False}:
            raise RuntimeError("database is not a fresh single-cluster Compose fixture; refusing to mutate")
        view = self.snapshot()
        if view["revision"] != "0" or view["policy"] != "skip-best" or view["tasks"] or view["generation"] != generation:
            raise RuntimeError("expected an empty API snapshot from the verified database")
        worker_ips = ",".join(f"inet '{ip}'" for ip in self.worker_ips)
        until(lambda: self.sql(f"""SELECT count(DISTINCT client_addr) FROM pg_stat_activity
            WHERE datname=current_database() AND usename='worker_login'
              AND query='LISTEN platform_operations' AND client_addr IN ({worker_ips})""") == "2",
              "each selected worker listening on the verified database")
        self.sql("""CREATE ROLE recovery_observer NOLOGIN;
            GRANT USAGE ON SCHEMA public TO recovery_observer;
            GRANT SELECT ON cluster, operations, tasks, allocations, schema_migrations TO recovery_observer;
            CREATE POLICY recovery_observe ON operations FOR SELECT TO recovery_observer USING (true);""")

    def reset(self):
        self.stop()
        self.sql("""DROP TRIGGER IF EXISTS recovery_fault ON tasks;
            DROP TRIGGER IF EXISTS recovery_fault ON allocations;
            DROP TRIGGER IF EXISTS recovery_fault ON operations;
            DROP FUNCTION IF EXISTS recovery_fault();
            ALTER ROLE worker_login CONNECTION LIMIT -1;
            ALTER ROLE worker_login RESET application_name;
            TRUNCATE allocations,tasks,operations;
            UPDATE cluster SET generation=gen_random_uuid(), revision=0, policy='skip-best' WHERE id='local';""")
        self.start()
        self.workers_ready()
        view = self.snapshot()
        self.generation = view["generation"]
        assert view["revision"] == "0" and not view["tasks"] and not view["oldestPendingAt"], view
        self.state("S0 empty baseline")

    def state(self, label):
        value = json.loads(self.sql("""BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
            SET LOCAL ROLE recovery_observer;
            SELECT json_build_object('observed',clock_timestamp(),
                'cluster',(SELECT jsonb_agg(to_jsonb(c) ORDER BY id) FROM cluster c),
                'ops',(SELECT coalesce(jsonb_agg(to_jsonb(o) ORDER BY seq),'[]') FROM operations o),
                'tasks',(SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY id),'[]') FROM tasks t),
                'alloc',(SELECT coalesce(jsonb_agg(to_jsonb(a) ORDER BY cluster_id,node,slot),'[]') FROM allocations a),
                'migration',(SELECT jsonb_agg(to_jsonb(m)) FROM schema_migrations m));
            COMMIT;"""))
        self.evidence.json("states.jsonl", dict(label=label, **value))
        return value

    def request(self, path, body=None, key=None, port=None):
        started = utc()
        headers = {}
        method = "GET" if body is None else "POST"
        if body is not None:
            headers = {"Content-Type": "application/json", "Idempotency-Key": key or str(uuid.uuid4()),
                       "X-Cluster-Generation": self.generation}
        response = Response(None, "", {}, headers.get("Idempotency-Key"), None)
        conn = http.client.HTTPConnection("127.0.0.1", port or self.port, timeout=8)
        try:
            conn.request(method, path, json.dumps(body) if body is not None else None, headers)
            raw = conn.getresponse()
            response.status = raw.status
            response.headers = {name.lower(): value for name, value in raw.getheaders()}
            response.body = raw.read().decode()
            try:
                response.body = json.loads(response.body)
            except json.JSONDecodeError:
                pass
        except (OSError, http.client.HTTPException) as exc:
            response.error = f"{type(exc).__name__}: {exc}"
        finally:
            conn.close()
        self.evidence.json("http.jsonl", dict(start=started, end=utc(), method=method, path=path,
                                              port=port or self.port, request_headers=headers,
                                              request_fields=sorted(body) if body is not None else None,
                                              **vars(response)))
        return response

    def get(self, path, expected=200):
        response = self.request(path)
        assert response.status == expected and not response.error, (path, response)
        return response.body

    def snapshot(self):
        return self.get(f"{API}/snapshot")

    def receipt(self, opid, expected=200):
        return self.get(f"{API}/operations/{opid}", expected)

    def pending(self, opid):
        receipt = self.receipt(opid)
        assert receipt["id"] == opid and receipt["state"] == "PENDING" and receipt["result"] is None, receipt
        return receipt

    def resolved(self, opid, code):
        def poll():
            r = self.receipt(opid)
            if r["state"] == "PENDING":
                return None
            assert r["id"] == opid and r["state"] == ("APPLIED" if code < 400 else "REJECTED"), r
            assert r["result"]["statusCode"] == code, r
            return r["result"]["body"]

        return until(poll, f"{opid} final status {code}", timeout=25)

    def post(self, path, body, expected, key=None, require_pending=False):
        response = self.request(API + path, body, key)
        assert not response.error, (path, response)
        if response.status == 202:
            assert require_pending or expected in (200, 201), (path, response)
            receipt = response.body
            opid = receipt["id"]
            assert receipt["state"] == "PENDING" and receipt["result"] is None, receipt
            assert response.headers.get("location") == f"{API}/operations/{opid}", response.headers
            if require_pending:
                return receipt, response.key
            return self.resolved(opid, expected), response.key
        assert not require_pending and response.status == expected, (path, response)
        return response.body, response.key

    def submit(self, name, gpus, duration=None, *, pending=False, key=None, expected=201):
        body = {"name": name, "gpus": gpus}
        if duration is not None:
            body["durationSeconds"] = duration
        return self.post("/tasks", body, expected, key, require_pending=pending)

    def action(self, target, kind, *, pending=False):
        result, _ = self.post(f"/tasks/{target['id']}/{kind}", {}, 200, require_pending=pending)
        return result

    def operation_for_key(self, key):
        return self.sql(f"SELECT id FROM operations WHERE key='{uuid.UUID(key)}'")

    def pending_state(self, before, opid, label):
        view = self.snapshot()
        state = self.state(label)
        assert state["cluster"] == before["cluster"] and state["tasks"] == before["tasks"], state
        assert state["alloc"] == before["alloc"] and state["ops"][:-1] == before["ops"], state
        operation = state["ops"][-1]
        assert (operation["id"], operation["state"], operation["result"], operation["resolved_at"]) == (opid, "PENDING", None, None), operation
        self.check_version(view, state)
        self.pending(opid)
        return state

    def committed_state(self, before, view, opid, code, tasks, allocations):
        state = self.state("S3 committed")
        assert state["ops"][:-1] == before["ops"], state
        operation = state["ops"][-1]
        assert (operation["id"], operation["state"], operation["result"]["statusCode"]) == (
            opid, "APPLIED" if code < 400 else "REJECTED", code), operation
        assert operation["resolved_at"] is not None
        assert len(state["tasks"]) == tasks and len(state["alloc"]) == allocations, state
        assert state["cluster"][0]["revision"] == before["cluster"][0]["revision"] + 1
        self.check_version(view, state)
        return state

    @staticmethod
    def check_version(view, state):
        cluster = state["cluster"][0]
        assert (view["revision"], view["generation"], len(view["tasks"])) == (
            str(cluster["revision"]), cluster["generation"], len(state["tasks"])), (view, state)


def validated_inputs():
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"miniqa-[a-z0-9][a-z0-9_-]*", project):
        raise ValueError("COMPOSE_PROJECT_NAME must be a unique miniqa-* Compose project")
    port = int(os.environ.get("PORT", "0"))
    if not 1 <= port <= 65535:
        raise ValueError("PORT must be the loopback port of the isolated API")
    out = Path(os.environ.get("QA_OUT", ""))
    if not out.is_absolute():
        raise ValueError("QA_OUT must be an absolute evidence directory")
    dsn = os.environ.get("QA_DATABASE_URL", "")
    match = re.fullmatch(r"postgres://postgres@127\.0\.0\.1:([0-9]{1,5})/platform_test\?sslmode=disable", dsn)
    if not match or not 1 <= int(match[1]) <= 65535 or int(match[1]) == port:
        raise ValueError("QA_DATABASE_URL must be the separate loopback platform_test URL without credentials")
    if Path.cwd() != Path(__file__).resolve().parents[2]:
        raise ValueError("run tests/recovery/run.sh from the platform repository root")
    return project, port, out / "recovery", dsn
