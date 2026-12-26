# Durable platform process test

From the repository root, package the fixture services with
`mvn -B -T1C -Pmanaged-agents -pl :managed-agents-agent-service,:managed-agents-tool-worker -am package`.
Install `psycopg[binary]` and the Python SDK from `agentscope-examples/managed-agents/control-plane/sdk/python`.
Use an isolated PostgreSQL instance and a RocketMQ 5 proxy with LiteTopic support. Run
`agentscope-examples/managed-agents/deploy/managed-mq-init.sh` with `MANAGED_DURABLE_MQ_NAMESPACE=managed-local`.
Set `DURABLE_TEST_MQ_NAMESPACE` to the initialized namespace. Parallel fixtures need separate MQ namespaces as well as separate database schemas. From the repository root, run

```sh
export DURABLE_TEST_PG_DSN='host=localhost port=5432 dbname=postgres user=postgres password=test'
export DURABLE_TEST_MQ_ENDPOINT='localhost:8081'
python3 agentscope-examples/managed-agents/tests/durable-platform/run.py
```

The fixture creates a unique PostgreSQL schema, starts the packaged Agent Service and Tool Worker JVMs and a
local model/resource server, kills Agent Service after dispatch, restarts Hands after
execution, then restarts Agent Service. It asserts one shell side effect, two primary
model calls, a terminal successful Run and cursor replay.
It also verifies binary files, artifact publication/deletion, budgets, restore/fork,
Go/Python/DSH clients, archive/reactivate, and physical Sandbox cleanup after cancellation. The fixture holds any model response racing the Go cancellation until the client has requested cancellation. Build the DSH client with `npm run build` in
`agentscope-examples/managed-agents/control-plane/sdk/dsh` before running the fixture. The fixture reads the completed build jars directly; do not rebuild while it runs.
Logs and the isolated schema remain for inspection; all fixture JVMs are stopped in finally.
No real model or cloud Sandbox credentials are used.

Invalid initial event cursors must return HTTP 400/INVALID. The SDK stream tests separately
verify explicit resynchronization when a cursor expires after streaming has started.

## Cross-replica workspace files

From the repository root, use the same isolated PostgreSQL DSN and initialized RocketMQ namespace.
This scenario needs Python with `psycopg` and the packaged Agent Service and Tool Worker JARs.

```sh
python3 agentscope-examples/managed-agents/tests/durable-platform/run.py --workspace-files
```

The local model endpoint calls `workspace_write_file` on replica A. A second session pauses for write approval. After B is ready and A has exited,
B verifies the same pending interaction and approves it. In the first session,
B calls `workspace_read_file` on the same session and checks the content and opaque version of
`notes/a.md`. Each turn checks the tool response for its own call ID. The fixture checks session
isolation, read-only and write-only Agents, version conflicts, and the committed PostgreSQL file
history. It also round-trips binary data at the same sandbox path with the original Hands tools.
The final JSON includes both process IDs, the database schema, session IDs and run IDs.
