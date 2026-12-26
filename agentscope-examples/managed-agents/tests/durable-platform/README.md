# Durable platform process test

From the repository root, build the executable JARs:

```sh
mvn -B -ntp -T1C -Pmanaged-agents \
  -pl :managed-agents-agent-service,:managed-agents-tool-worker,:managed-agents-gateway -am package
```

Use an unprivileged account with no mount at `/workspace`. Install `psycopg[binary]` and the dependencies
from `agentscope-examples/managed-agents/control-plane/sdk/python/pyproject.toml`.
Use an isolated PostgreSQL instance and a RocketMQ 5 proxy with LiteTopic support. Run
`managed-agents/deploy/managed-mq-init.sh` with `MANAGED_DURABLE_MQ_NAMESPACE=managed-local`.
Use the same namespace for the fixture and broker. Run fixtures sequentially within a namespace
because the JVMs share that namespace's consumer groups. Run the following from `agentscope-examples`.

```sh
DURABLE_TEST_PG_DSN='host=localhost port=5432 dbname=postgres user=postgres password=test' \
DURABLE_TEST_MQ_ENDPOINT='localhost:8081' python3 managed-agents/tests/durable-platform/run.py
```

The fixture uses a unique PostgreSQL schema, two Agent Service JVMs with separate read-only
working directories, Gateway, Tool Worker, and a local model/resource server. Replica A
stores a marker in the Harness workspace and dispatches an approved tool. The tool records
one side effect and waits for the fixture to kill A. Replica B is already running at that
point; A is never restarted. The fixture switches the upstream routes with Gateway and
Hands still running. A client reconnects at the same Gateway address with an event ID it
received from A. Only then does the fixture release the tool. It checks that B reads the
marker, applies the tool result once, and streams the successful completion of the same
Run without a gap. It also checks that submitting or approving again returns the same
receipt and that another user cannot read the session. Set `DURABLE_TEST_RESTART_HANDS=1`
to verify that the replacement Hands recovers the tool result. The fixture only releases the
tool after the old Hands exits and checks that its result has not been accepted yet.
The crash occurs while the Run is waiting for the external tool, after it has released its lease.
It also verifies binary files, artifact publication/deletion, budgets, restore/fork,
Go/Python/DSH clients, archive/reactivate, and physical Sandbox cleanup after cancellation. The fixture holds any model response racing the Go cancellation until the client has requested cancellation. Build the DSH client with `npm run build` in
`control-plane/sdk/dsh` before running the fixture. The fixture reads the completed build jars directly; do not rebuild while it runs.
Logs and the isolated schema remain for inspection; all fixture JVMs are stopped in finally.
A failure before tool release cancels the waiting local tool and waits for it to exit.
No real model or cloud Sandbox credentials are used.

Invalid initial event cursors must return HTTP 400/INVALID. The SDK stream tests separately
verify explicit resynchronization when a cursor expires after streaming has started.
