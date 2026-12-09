# Issue draft v2 — agentscope-java

**Title:** Store-backed workspace listing costs ~3 s per call on MySQL, and the per-node index cannot fix it

---

## What I measured

Windows 11, 24 GB RAM, everything on loopback: Redis 5.0.14.1 (Windows build) and MySQL 9.3.0-commercial (InnoDB, default settings). 5,000 files × 2 KB in one namespace, driven through the real `RedisStore` / `JdbcStore` and the real `RemoteFilesystem`. Times are the best of five runs after warm-up.

| operation | Redis | MySQL |
|---|---|---|
| `exists` (hit) | < 1 ms | 9 ms |
| `exists` (miss) | 247 ms | 2.80 s |
| `ls` of a 100-entry directory | 222 ms | 2.76 s |
| `ls` of a 20-entry directory in the same namespace | 391 ms | 2.98 s |
| `glob` (`*.md` under one directory) | 353 ms | 4.15 s |
| `grep` (no match) | 354 ms | 2.78 s |

Every number scales with the size of the **whole namespace**, not with the directory being listed, because `searchAllItems` pages the entire namespace and `store.search` returns full values.

Where the time goes:

- **Redis**: `search` is one `ZRANGEBYLEX` plus **one `HGETALL` per key**. 5,000 keys ≈ 5,000 round trips ≈ 300 ms of the 350. A page boundary does not help; only the LIMIT does.
- **MySQL**: 51 pages, each opening a new connection (16 ms measured for connect + `SELECT 1`) and deserializing 100 × 2 KB JSON values. Raw SQL for the same 51 pages without Jackson is 198 ms, so the majority of the 2.8 s is connection setup plus value deserialization, not the query planner.

And what the same directory costs when the read is scoped to the prefix:

| shape | Redis | MySQL |
|---|---|---|
| one prefix-scoped range query, 100 keys | 0.185 ms (`ZRANGEBYLEX`) | 1 ms (`item_key LIKE '/memory/%' LIMIT 1000`) |

That is the gap the current API cannot express: `BaseStore.search(namespace, limit, offset)` has no prefix parameter, so a directory listing must pay for the whole namespace.

Same shape on more back ends, against real servers rather than fakes (2 KB files, one namespace). Every row is the same call — one full `ls` of a single directory — before and after the change:

| back end | files listed | `ls` before | `ls` after |
|---|---|---|---|
| Redis 5.0.14.1 | 5,000 | 222 ms | 1 ms |
| MySQL 9.3 | 5,000 | 2,760 ms | 23 ms |
| PostgreSQL 16.4 | 3,351 | 2,032 ms | 448 ms |
| MongoDB 7.0.14 | 3,000 | 349 ms | 88 ms |
| OSS, real bucket (Beijing) | 1,000 | 361 s | 26 s |
| COS, real bucket (Guangzhou) | 1,000 | 705 s | 33 s |

The keys-only primitive is cheaper still, and it is what `exists`, the `glob` candidate set and the `grep` scan actually use: 64 ms on PostgreSQL, 11 ms on MongoDB, 0.56 s on OSS and 0.43 s on COS for the same prefixes.

A 3,000-entry `ls` over that prefix costs 448 ms on PostgreSQL and 88 ms on MongoDB. The PostgreSQL figure is dominated by `PostgresBaseStore` opening a fresh connection per operation — there is no pool — so even a 350-file directory costs ~175 ms per `ls`. That is a separate, pre-existing cost, not something the API change introduces.

Both object stores are measured against real buckets, with keys and a public endpoint, and there the cost is request count rather than bandwidth: every `getObject` is a full round trip (~400 ms to Beijing, ~190 ms to Guangzhou from here), and the old path issues three of them per file (an existence head, the value, and the version object). A 3,000-file scan on OSS ran to 22 minutes. `listKeys` needs one or two `ListObjectsV2` / `ListObjects` calls and no values at all.

`ls` still needs a value per file, because `FileInfo` carries `size` and `modifiedAt` and both live inside the stored JSON. A `listItems` fed from the LIST response would be wrong here: `ListObjectsV2` reports the byte size of the `.json` envelope (content plus encoding plus timestamps plus syntax) and the upload time of that envelope, not the content length and the recorded `modified_at` that `ls` prints today. Making those match means changing the object layout — body is the content, metadata moves to user metadata — which is a separate, breaking change.

What `getMany` can fix without touching the layout is the shape of the fetch. Neither object store has a batch read, so the inherited loop issued one `GetObject` after another: a 3,000-file `getMany` on OSS measured 1,152 s. Fetching sixteen at a time preserves order and the skip-missing contract, and a 1,000-file `ls` drops from 361 s to 26 s on OSS and from 705 s to 33 s on COS — 14× and 21×. That is the difference between unusable and merely slow, and it costs no API surface.

The same defect sat on the write path: `delete` and `move` paged the whole namespace and deserialized every value before matching a single key, so removing one file from the 5,000-file workspace paid the 2.8 s above and one `GetObject` per file on object storage. Both now list the keys at or under the path and touch only those — a prefix listing plus one delete per key, with no value read at all.

## Why the local index cannot fix this

`WorkspaceIndex` is a per-node SQLite record of files *this node* has materialized. Its javadoc says it "may lag remote changes". Two `RemoteFilesystem` instances over one shared store, index populated the way `HarnessAgent` does it:

```text
# node A materialized memory/a.md, node B wrote memory/b.md
A.ls("memory/")         -> memory/a.md                 # index only: b.md missing
A.ls("/memory")         -> /memory/a.md, /memory/b.md  # store: correct

# node B deletes a.md from the shared store
A.ls("memory/")         -> memory/a.md                 # ghost, still listed
A.exists("memory/a.md") -> false
A.read("memory/a.md")   -> not found

# store unreachable (get/search throw)
A.ls("memory/")         -> success, stale listing
A.ls("/memory")         -> error: remote unreachable
```

Three separate defects, all structural rather than tuning:

1. **A per-node materialization record cannot answer "what does the store hold".** There is no TTL and no cross-node invalidation, so a sibling's write is invisible and a sibling's delete leaves a ghost. The index-based listing also reports `size=0` and an empty `modifiedAt` for every file, because it stores neither.
2. **A store outage becomes a successful listing.** `list_files memory/` returns stale data while the same call with a leading `/` fails. Worse for anything that reacts to failure: `WorkspaceAsyncToolRegistry.findStale` lists a session directory by relative path, so a store outage makes it report "nothing stale" instead of an error.
3. **Three of the four fast paths are unreachable anyway.** `glob`, `grep` and `exists` normalize the path to a leading `/`, while index keys are workspace-relative: `index.exists("memory/a.md")` is `true`, `index.exists("/memory/a.md")` is `false`. Only `ls` — which does not normalize — reaches the index, and that is exactly the wrong one.

The cost is not zero even where it does nothing: `WorkspaceManager` upserts on every local write and `HarnessAgent.build` opens one SQLite database per agent workspace whenever a `RemoteFilesystemSpec` is present. Measured with the default `PRAGMA journal_mode=delete, synchronous=2`, `index.upsert` is **11.5 ms p50 / 12.7 ms p90** — an fsync per workspace write for rows no reachable read path can use.

Stubbing out the index creation in `HarnessAgent.build` leaves the harness suite green on that tree (2,454 tests, one failure in `LocalFilesystemWithShellTest#execute_giantSingleLinesHaveBoundedPreviewAndCompleteStreamingRecovery`, which fails the same way on unmodified main). Nothing in the module depends on the index for correctness.

## Prior art

| implementation | where enumeration comes from | local cache | invalidation |
|---|---|---|---|
| AgentScope Python (f5a5fb0) | the workspace backend on every call: the six builtin tools (`Bash`, `Edit`, `Glob`, `Grep`, `Read`, `Write`) are bound to a local / docker / e2b / k8s / daytona backend, i.e. an OS | only **file content** for Read/Edit, max 100 files / 25 KB, held in `AgentState.tool_context` | compares the backend's mtime on every hit and invalidates on change or removal; explicitly does not fall back to host mtime when reading through a backend |
| DeerFlow | shells out to `ls` / `find` / `grep` inside the sandbox | none | n/a |
| deepagents `StoreBackend` | pages the store, 100 keys per call, short page ends the scan | none | n/a |
| JuiceFS | metadata engine for `readdir` | kernel entry cache, 1 s TTL | TTL; docs say the entry cache cannot serve `readdir` because it may hold an incomplete listing |
| s3fs | object listing for `readdir` | stat cache, 900 s default | TTL, with an explicit warning that even the negative cache causes staleness |
| agentscope-java (main) | store scan, plus a per-node SQLite record for `ls` | per-node materialization record plus `exists` short-circuit | **none** |

The Python side is the closest sibling and the most explicit about the split: it caches *content*, keyed by file, and revalidates against the backend's mtime before every reuse — so the cache can never answer "what exists" on its own. Its only other local index is a skills-name index under `LocalWorkspace`, and that one reconciles itself against the partition directory's mtime before being trusted. Nothing in the Python SDK answers a listing from local state.

The structural difference is that Python's filesystems are OS-backed, so a directory listing is the OS's job. `RemoteFilesystem` is the only backend here that sits on a key-value store, and a KV store needs the prefix read that `BaseStore` does not offer.

## Proposal

Make enumeration a first-class, prefix-scoped, keys-only read, and delete the index.

1. **`BaseStore.listKeys(namespace, prefix, limit, offset)`** — returns keys under a prefix, no values. Default implementation filters the existing `search` for source compatibility; back ends override with the native form they already have (`ZRANGEBYLEX`, `item_key LIKE 'p%'`, Mongo `_id` range, object-store prefix listing).
2. **`BaseStore.getMany(namespace, keys)`** — batch fetch, so `grep` stops issuing one round trip per key (a pipeline on Redis, one `IN (...)` per statement on the SQL back ends).
3. `ls` and `glob` take their entry list from `listKeys`, then read values only for the entries they return — one prefix scan plus one value read per listed file instead of the whole namespace. `exists(dir)` becomes `listKeys(prefix, limit=1)`. `grep` uses `listKeys`, then `getMany` for the candidates that match the glob.
4. Delete `WorkspaceIndex`: the class, `RemoteFilesystem.withIndex`, `RemoteFilesystemSpec.workspaceIndex`, the `HarnessAgent` ownership, and the four `WorkspaceManager` upserts.

With that, the same 5,000-file directory listing goes from 2.76 s to 23 ms on MySQL and from 222 ms to 1 ms on Redis, with one authority and no cross-node staleness.

## If a cache is ever wanted again

The reference implementations all agree on the rule: a client-side cache may answer *point lookups* if it has a TTL, and must never answer *enumeration*. JuiceFS documents this explicitly for its entry cache — "may not contain a complete file list under directory, so `readdir` calls or `ls` command cannot utilize this cache". s3fs lists objects for `readdir` and gives its stat cache a 900 s expiry, with the man page warning even about the negative cache. AgentScope Python shows the compliant form of the same idea: content keyed by path, revalidated against the backend's mtime before every reuse. A per-node write-through record has no TTL, cannot see other nodes, and is not revalidated, so it fails all three.

## Compatibility

- `RemoteFilesystemSpec.workspaceIndex(...)` and `RemoteFilesystem.withIndex(...)` are public and would go away; `WorkspaceIndex` itself is public. This is why it should be its own change rather than a review comment.
- Existing `.index/workspace.db` files are inert and can be ignored; no migration needed.
- `docs/v1` and `docs/v2` are pinned to released versions and stay untouched; only `docs/dev` changes.
- `BaseStore` gains default methods, so existing external implementations keep compiling and get the filtered fallback until they override it.

## Reproduction

Redis: point `RedisStore` at a local instance, write 5,000 × 2 KB under `/agents/*/sessions/**` plus `/memory/`, then time `ls`, `glob`, `grep`, `exists` against `RemoteFilesystem`. MySQL: same through `JdbcStore` with `initializeSchema(true)`, table from `MysqlJdbcStoreDialect`.

Two-node listing probe (no database needed, `InMemoryStore`; the `.withIndex(...)` calls are today's API on `main`):

```java
InMemoryStore store = new InMemoryStore();
WorkspaceIndex indexA = WorkspaceIndex.open(dirA);
WorkspaceIndex indexB = WorkspaceIndex.open(dirB);
RemoteFilesystem nodeA = new RemoteFilesystem(store, List.of("shared")).withIndex(indexA);
RemoteFilesystem nodeB = new RemoteFilesystem(store, List.of("shared")).withIndex(indexB);
nodeA.write(CTX, "/memory/a.md", "from A"); indexA.upsert("memory/a.md", 6, null);
nodeB.write(CTX, "/memory/b.md", "from B");
nodeA.ls(CTX, "memory/");    // -> [memory/a.md]
nodeA.ls(CTX, "/memory");    // -> [a.md, b.md]
```

Happy to send a PR with the store API plus the removal; I can also split it into the API change and the index removal if you prefer to review them separately.
