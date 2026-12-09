# Issue draft (agentscope-java)

**Title:** `WorkspaceIndex` serves `ls` from a per-node partial listing, and after #4388 it has no reachable reader

---

## Summary

`WorkspaceIndex` is a best-effort SQLite record of the files *this node* has materialized locally. Its javadoc says it "may lag remote changes" and that remote writes stay authoritative. Measured on `0b3739c` with two `RemoteFilesystem` instances sharing one store, the behaviour is more specific than that:

1. **`ls()` with a workspace-relative path never reads the store.** When the index has any entry under the prefix, the whole listing is built from the index: files written by a sibling node are missing, files deleted by a sibling node stay listed, every file is reported with `size=0` and an empty `modifiedAt`, and a store outage is reported as a success. The same call with a leading `/` does read the store and returns the correct answer.
2. **`glob()`, `grep()` and `exists()` can never reach the index.** They normalize the path to a leading `/`, while the index stores workspace-relative keys. `index.exists("memory/a.md")` is `true`; `index.exists("/memory/a.md")` is `false`. So three of the four "fast paths" are unreachable, and `exists()` always pays a `store.get`.
3. **After #4388, the index has no reachable reader at all.** #4388 removes the `ls` fast path and normalizes store keys. What is left is `exists()`'s short-circuit, which — per (2) — can never be taken. The index then costs one SQLite file per agent workspace and ~11.5 ms per local write, and returns nothing.

This is the same class of problem as #3197, but the root cause is not the `hasPrefix` early return alone: it is that a **per-node, write-through materialization record is being used to answer directory listings**, which no filesystem with a similar cache does.

## What I ran

Probe test in `agentscope-harness`, two `RemoteFilesystem` instances over one `InMemoryStore` (the multi-node shape), index populated through `WorkspaceIndex.open()` exactly like `HarnessAgent` does:

```text
# node A materialized memory/a.md; node B wrote memory/b.md
A.ls("memory/")      = memory/a.md                       # index only: b.md missing
A.ls("/memory")      = /memory/a.md,/memory/b.md         # store: correct
A.glob("memory/")    = 2                                 # falls back (index unreachable)
A.exists("memory/a.md") = true                           # store.get

# node B deletes a.md from the shared store
A.ls("memory/")      = memory/a.md                       # ghost, index only
A.ls("/memory")      = /memory/b.md                      # correct
A.exists("memory/a.md") = false                          # correct
A.read("memory/a.md")   = not found                      # correct

# store unreachable (get/search throw)
A.ls("memory/")      = memory/a.md                       # success, stale
A.ls("/memory")      = error: remote unreachable
```

Index shape, same process:

```text
index.exists("memory/a.md")   = true
index.exists("/memory/a.md")  = false
index.hasPrefix("memory/")    = true
index.hasPrefix("/memory/")   = false
```

This is not an edge case in the tool path: `FilesystemTool.listFiles` runs paths through `WorkspacePathNormalizer`, which returns workspace-relative paths without a leading `/`, so `list_files` hits the index branch by default. The internal callers do the same — `WorkspaceMessageBus` and `WorkspaceAsyncToolRegistry` build `busRoot`/`sessionDir` themselves and pass them unnormalized. A stale index therefore makes `findStale` return "nothing stale" instead of failing, and hides a store outage behind a successful listing.

## Cost of the write side

`WorkspaceManager` upserts the index on every local write / materialization, and `HarnessAgent.build` opens one SQLite database per agent workspace whenever a `RemoteFilesystemSpec` is present (all store backends: Redis, JDBC/MySQL, Postgres, Mongo, OSS, COS, durable).

Measured on this machine, 200 upserts after warmup, default `PRAGMA journal_mode=delete`, `synchronous=2`:

```text
index.upsert        p50 = 11.5 ms   p90 = 12.7 ms
index.exists        p50 = 0.086 ms  (never called on a reachable path)
```

So each workspace file write pays a local fsync for a row that no read path can reach.

## Cost of the scan that replaces it

Store-authoritative enumeration is the right direction and matches other implementations, but it is O(namespace), not O(directory): `searchAllItems` pages with `pageSize=100` and `store.search` returns full values. With 1,000 files (2,000 keys, 2 KB each) in one namespace:

```text
exists(hit)     1 store.get                                      0 MB
exists(miss)    1 store.get + 21 store.search                   4.14 MB
ls(/memory)     21 store.search                                 4.14 MB
grep(/memory)   21 store.search                                 4.14 MB
```

Both the pages and the bytes grow with the whole namespace (all agents' session files), not with the directory being listed. That is the same trade-off `deepagents` makes, so I am not asking to fix it here — only noting that the index was not buying anything on these paths anyway.

## How comparable implementations handle it

- **JuiceFS** keeps a kernel entry cache with a 1 s TTL and states explicitly that it cannot be used for directory listings: "`entry` cache is gradually built upon file access and may not contain a complete file list under directory, so `readdir` calls or `ls` command cannot utilize this cache". Directory listings go to the metadata engine.
- **s3fs** answers `readdir` from the object listing API; only point lookups use the stat cache, with `stat_cache_expire` defaulting to 900 s, and the man page warns that even the *negative* cache "can cause staleness for applications".
- **deepagents `StoreBackend`** has no local index at all: `ls`/`glob`/`grep` page the store with the same 100-key loop (short page ends the scan).
- **DeerFlow** does not enumerate in Python; it runs `ls`/`find`/`grep` inside the sandbox, so the remote OS is authoritative.

Common rule: a local cache may answer *point lookups* if it has a TTL, and must never answer *enumeration*.

## Proposal

Remove `WorkspaceIndex` instead of giving it a TTL. After #4388 the removal is behaviour-preserving — no read path can reach it — and it deletes the whole class of "which node wrote this" bugs rather than bounding it.

Touch points (all mechanical):

- delete `harness/agent/workspace/WorkspaceIndex.java` (`rebuildFromDisk` has no caller either)
- `RemoteFilesystem`: drop the field, `withIndex`, and the `exists` short-circuit
- `RemoteFilesystemSpec`: drop `workspaceIndex(...)`, the field, and the `.withIndex(...)` in `build()`
- `HarnessAgent` / `HarnessAgentBuilderSupport`: drop the owned index, its `close()`, and the `WorkspaceIndex.open(...)` in `build()`
- `WorkspaceManager`: drop the field, constructor parameter, and the four `upsert` sites
- tests: `WorkspaceIndexLifecycleTest`, `WorkspaceIndexPrefixMatchTest`, `RemoteFilesystemGrepTest`, `RemoteFilesystemIndexFallbackTest`
- docs: `docs/dev/{en,zh}/docs/harness/filesystem.md` and `.../others/going-to-production.md` (the `docs/v1`/`docs/v2` pages should stay as they are — they describe released versions)

The only reason not to fold this into #4388 is surface: it removes a public class and a public builder method, so it reads better as its own PR linked from here.

## Relationship to #4388 and #3197

#4388 is the correctness half and should land on its own: it removes the `ls` fast path, normalizes store keys, and its partial-index test is the right shape. This issue tracks the cleanup that follows, so that the next person does not re-add a cache to make `ls` "fast" again.

#3197 confirmed the empty-result early return, which is one symptom of the same design; with the index gone the symptom cannot come back.

Happy to send the removal PR once #4388 is in.
