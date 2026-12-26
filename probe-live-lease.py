"""Check takeover after the loss of a replica that still holds its lease."""
import sys
from pathlib import Path

if len(sys.argv) != 2:
    raise SystemExit("Usage: python3 probe-live-lease.py <path-to-durable-platform/run.py>")
fixture = Path(sys.argv[1]).resolve(strict=True)
source, boundary, _ = fixture.read_text(encoding="utf-8").partition("\ntry:\n print('RUN_DIRECTORY='")
if not boundary:
    raise SystemExit("Fixture setup changed; use the source commit pinned in the README.")
globals()["__file__"] = str(fixture)
exec(compile(source, str(fixture), "exec"))

original_post = Fixture.do_POST
in_model = {name: threading.Event() for name in ("replica-a", "replica-b")}
release_model = threading.Event()
primary_requests = []
committed_reply = "committed-a-" + uuid.uuid4().hex


def model_post(self):
    if not self.path.endswith("/chat/completions"):
        return original_post(self)
    body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
    is_primary = any(t.get("function", {}).get("name") == "execute"
                     for t in body.get("tools", []))
    replica = self.headers["Authorization"].removeprefix("Bearer fixture-key-")
    latest_user = next((str(m.get("content")) for m in reversed(body["messages"])
                        if m.get("role") == "user"), "")
    if is_primary and "hold live lease" in latest_user:
        assert any(m.get("role") == "assistant" and committed_reply in str(m.get("content"))
                   for m in body["messages"]), body["messages"]
        primary_requests.append(replica)
        in_model[replica].set()
        if not release_model.wait(100) or replica == "replica-a":
            return
        content = "recovered live lease"
    elif is_primary:
        assert replica == "replica-a" and "commit before failover" in latest_user
        content = committed_reply
    else:
        content = "NO_REPLY"
    self.send_response(200)
    self.send_header("Content-Type", "text/event-stream")
    self.end_headers()
    for delta, finish in [({"role": "assistant", "content": content}, None), ({}, "stop")]:
        chunk = {"id": "active-lease-fixture", "object": "chat.completion.chunk",
                 "created": int(time.time()), "model": "fixture",
                 "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        self.wfile.write(("data: " + json.dumps(chunk) + "\n\n").encode())
    self.wfile.write(b"data: [DONE]\n\n")


Fixture.do_POST = model_post


def active_lease(run):
    query = psycopg.sql.SQL("""
        select payload::jsonb#>'{{execution,head}}' from {}.durable_records
        where payload::jsonb#>>'{{execution,head,id}}' = %s
    """).format(psycopg.sql.Identifier(schema))
    with psycopg.connect(dsn) as db:
        rows = db.execute(query, (run,)).fetchall()
        assert len(rows) == 1, rows
        _, expires_ms = db.execute(
            "select clock_timestamp(), floor(extract(epoch from clock_timestamp()) * 1000)"
        ).fetchone()
    head = rows[0][0]
    assert head["status"] == "RUNNING" and head["owner"], head
    assert head["expiresAt"] > expires_ms, head
    return {key: head[key] for key in ("owner", "epoch", "expiresAt", "lastRunId")}


def terminal(run, timeout=55):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = command("run", {"runId": run})
        if result["status"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            assert result["runId"] == run and result["status"] == "SUCCEEDED", result
            return result
        time.sleep(.2)
    raise AssertionError("No terminal Run within the deadline: " + run)


try:
    print("RUN_DIRECTORY=" + str(RUN), "POSTGRES_SCHEMA=" + schema, flush=True)
    a = start("agent-service", service, replica="replica-a")
    route = public_route
    start("gateway", gateway, upstream=route.url)
    id = call("/v1/sessions", {"agent": "fixture"})["id"]
    seed = command("submit", {"input": "commit before failover", "maxModelCalls": 10})["runId"]
    assert committed_reply in json.dumps(terminal(seed)["output"]), seed
    submitted = command("submit", {"input": "hold live lease", "maxModelCalls": 10})
    run = submitted["runId"]
    assert in_model["replica-a"].wait(55), primary_requests
    b = start("agent-service", standby, replica="replica-b", internal_port=standby_internal)
    old = active_lease(run)
    assert not in_model["replica-b"].is_set(), primary_requests
    crash_started = time.monotonic()
    a.kill()
    a.wait(10)
    route.target = standby
    print(json.dumps({"phase": "crash", "runId": run, "a": a.pid, "b": b.pid, "aLease": old}),
          flush=True)
    assert in_model["replica-b"].wait(85), primary_requests
    takeover_seconds = round(time.monotonic() - crash_started, 3)
    new = active_lease(run)
    assert new["epoch"] > old["epoch"] and new["owner"] != old["owner"], (old, new)
    assert new["lastRunId"] != old["lastRunId"], (old, new)
    release_model.set()
    result = terminal(run)
    assert "recovered live lease" in json.dumps(result["output"]), result
    assert primary_requests == ["replica-a", "replica-b"], primary_requests
    events = call("/v1/sessions/" + id + "/events?limit=1000")["events"]
    assert sum(e["type"] == "run.succeeded" and e["runId"] == run for e in events) == 1
    print(json.dumps({"status": "passed", "runId": run, "seedRunId": seed, "bLease": new,
                      "calls": primary_requests, "terminal": result["status"],
                      "takeoverSeconds": takeover_seconds, "replayedCommittedHistory": True}), flush=True)
finally:
    release_model.set()
    for proc in reversed(processes):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(40)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    for route in routes:
        route.shutdown()
        route.server_close()
    server.shutdown()
