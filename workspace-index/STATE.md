# workspace-index 分支状态

最后更新：2026-12-10
分支：`wip/workspace-index`
基线：上游 `d5d5cea75`（2026-12-08，`feat(model): cover recent model families in context window table (#4687)`）
本机检出：`D:\tmp\asm-index`
提交：`45a5d2dfd` → `28ffe20d1` → `7597908b5` → `11b6f5edf`

## 1. 需求背景

`RemoteFilesystem` 建在 `BaseStore` 之上。原实现只有 `search(namespace, limit, offset)`，没有前缀参数，因此 `ls` / `glob` / `grep` / `exists` / `delete` / `move` 每次都要分页扫完整个 namespace，并把每个 value 反序列化出来再过滤。

实测（issue 草稿 v2，Windows 11，5000 个 2 KB 文件，单 namespace，真实 Redis 5.0.14.1 与 MySQL 9.3.0）：

| 操作 | Redis | MySQL |
|---|---|---|
| `exists` 未命中 | 247 ms | 2.80 s |
| `ls` 100 项目录 | 222 ms | 2.76 s |
| `glob` | 353 ms | 4.15 s |
| `grep` 无匹配 | 354 ms | 2.78 s |

成本随 namespace 总大小增长，而不是随目标目录大小增长。Redis 的耗时主要来自每个 key 一次 `HGETALL`；MySQL 的耗时主要来自 51 页分页、每页新建连接和 JSON 反序列化。

原实现还带一个 per-node SQLite `WorkspaceIndex`，只在本地写入时 upsert，存在四类结构性问题：

1. 看不到其他副本的写入，其他副本删除后本地仍留着幽灵条目。
2. 没有 TTL、没有跨节点失效；store 不可达时 `ls("memory/")` 仍返回成功但过期的列表。
3. 存的 key 是 workspace 相对路径，而 `glob` / `grep` / `exists` 会把路径归一化成带前导 `/` 的形式，四个快路径里有三个根本命中不了索引。
4. 写入侧仍要付出成本：`WorkspaceManager` 每次本地写都 upsert，默认 PRAGMA 下 `index.upsert` 实测 p50 11.5 ms / p90 12.7 ms，且没有任何可达读路径能使用这些行。

结论：列举必须由 store 的前缀读能力回答，不能用节点本地写穿记录回答。

## 2. 四个提交的分工

| 提交 | 标题 | 主要内容 |
|---|---|---|
| `45a5d2dfd` | perf(harness): list keys by prefix instead of walking the namespace | `BaseStore.listKeys` 默认实现、`RemoteFilesystem` 改为前缀列举 + 按需取值、`exists(dir)` 改成 `listKeys(limit=1)`、`delete` / `move` 只处理目标路径下的 key、文档更新 |
| `28ffe20d1` | perf(extensions): serve listings from a key prefix in every store backend | JDBC / PostgreSQL / MySQL / MongoDB / Redis / OSS / COS / InMemory 的 `listKeys`、`getMany` 原生实现；`KeyBatches` 分批；对象存储 `getMany` 并发读 |
| `7597908b5` | fix(codingagent): match listed key prefixes case-sensitively on SQLite | `SqliteBaseStore.init()` 执行 `PRAGMA case_sensitive_like = ON`，避免 `LIKE` 大小写不敏感导致 `ls` 能看到、`get` 取不到 |
| `11b6f5edf` | refactor(harness): remove the per-node workspace index | 删除 `WorkspaceIndex`、`RemoteFilesystem.withIndex`、`RemoteFilesystemSpec.workspaceIndex`、`HarnessAgent` 的索引所有权、`WorkspaceManager` 的四处 upsert、相关测试与文档 |

提交标题与代码现状一致；具体文件到提交的逐行归属未用 `git show` 核对，按标题和最终代码归纳。

## 3. 已实现

### 3.1 BaseStore 新原语

文件：`agentscope-harness/src/main/java/io/agentscope/harness/agent/filesystem/remote/store/BaseStore.java`

- `default List<String> listKeys(List<String> namespace, String prefix, int limit, int offset)`
  - 返回该 namespace 下以 `prefix` 开头的 key，升序。
  - `prefix == null` 视为空串，空串表示整个 namespace。
  - `limit <= 0` 返回空列表；`offset < 0` 视为 0。
  - 不返回子 namespace 的 key。
  - 默认实现按 100 条一页调用 `search` 再过滤，因此未覆写的第三方后端仍然正确，但仍有全量扫描成本。
- `default List<StoreItem> getMany(List<String> namespace, List<String> keys)`
  - 结果按传入 `keys` 顺序返回；store 中不存在的 key 跳过。
  - 默认实现逐个 `get`；有批量能力的后端必须覆写。
- `default boolean normalizesKeys()`
  - 默认 false。返回 true 表示 store 在写入时去掉前导 `/`，`"/memory/a"` 与 `"memory/a"` 是同一个条目。
  - 当前只有 OSS 与 COS 返回 true，其余后端保留原始 key 形状。

### 3.2 KeyBatches

文件：`.../remote/store/KeyBatches.java`

- `MAX_KEYS_PER_STATEMENT = 500`。
- `KeyBatches.of(keys)` 把 key 列表切成最多 500 条一批，供 JDBC 的 `IN (...)` 使用，避免一次绑定过多参数。

### 3.3 RemoteFilesystem

文件：`agentscope-harness/src/main/java/io/agentscope/harness/agent/filesystem/remote/RemoteFilesystem.java`

- `ls`：`listAllKeys` 按前缀分页 `listKeys`（`LIST_PAGE_SIZE = 1000`），合并两种 key 形状，排序后只对要返回的 key 调 `getMany`。
- `glob`：先用 `listAllKeys` 拿候选 key，再 `getMany` 匹配到的候选。
- `grep`：先用 `listAllKeys` 拿候选，再 `getMany` 匹配 glob 的候选。
- `exists`：先按两种形状做点查；目录形态用 `listKeys(prefix, limit=1)` 判断，最多一次前缀读。
- `delete`：`keysAtOrUnder` 收集路径自身与子树下的 key（两种形状），逐个 `delete`，不读 value。
- `move`：对 `keysAtOrUnder` 的结果调用一次 `getMany`，再按目标路径 `put` 并删除源 key。
- `normalizesKeys() == true` 时只扫描一种 key 形状，避免重复请求。
- 已无任何 `WorkspaceIndex` 引用；`withIndex` 与 `RemoteFilesystemSpec.workspaceIndex` 已删除。

### 3.4 各后端实现

| 后端 | listKeys | getMany | 约束 |
|---|---|---|---|
| `JdbcStore`（`agentscope-extensions-jdbc`） | `dialect.storeListKeys(namespace, prefix, limit, offset)`，一条 SQL | 每 500 条一批 `dialect.storeGetMany`，一条 `IN (...)` | 每次操作新建连接，无连接池；这是既有成本 |
| PostgreSQL（`agentscope-extensions-postgresql`） | `item_key LIKE ? ESCAPE '!'`，前缀中的 `!` / `%` / `_` 被转义 | 继承 JDBC 批量实现 | 连接建立成本仍占大头 |
| MySQL（`agentscope-extensions-mysql`） | 自有 `JdbcStore`，同形 LIKE 前缀查询 | 同左 | 同上 |
| MongoDB（`agentscope-extensions-mongodb`） | `_id` 范围 `gte(prefix) & lt(prefix + MAX_CODE_POINT)`，只投影 key | `$in` 一次取回，按请求顺序重排 | `_id` 顺序即 key 顺序 |
| Redis（`agentscope-extensions-redis`） | `ZRANGEBYLEX` 从 `[prefix` 开始翻页，遇到第一个不匹配前缀的 key 即停止 | pipeline 批量 `HGETALL` | 按 UTF-8 字节序，不能按 UTF-16 上界截断 |
| OSS（`agentscope-extensions-oss`） | `ListObjectsV2` 前缀列举 + continuation token，过滤 `.json` 后缀 | 16 路并发 `GetObject`，保持顺序并跳过缺失 key | 对象存储无批量读 |
| COS（`agentscope-extensions-cos`） | `ListObjects` 前缀列举 | 同 OSS 的并发读法 | 同上 |
| `InMemoryStore` | 遍历 map，按 namespace 与前缀过滤，排序后分页 | 直接查 map | 用于测试与单机 |
| `SqliteBaseStore`（codingagent 示例） | `key LIKE ? ESCAPE '!' ORDER BY key LIMIT/OFFSET` | `IN (...)` 批量 | 构造时设置 `PRAGMA case_sensitive_like = ON` |

### 3.5 SQLite 大小写修复

`agentscope-examples/agents/agentscope-codingagent/src/main/java/io/agentscope/harness/coding/store/SqliteBaseStore.java`

SQLite 的 `LIKE` 默认对 ASCII 大小写不敏感，而 `get` 用 `=`。如果不加 PRAGMA，`exists()` 可能看到目录、`ls` 却列不出精确 key。`init()` 现在执行：

```java
stmt.execute("PRAGMA case_sensitive_like = ON");
```

### 3.6 删除 WorkspaceIndex 的影响面

- 删除 public 类 `WorkspaceIndex`。
- 删除 `RemoteFilesystem.withIndex(...)`。
- 删除 `RemoteFilesystemSpec.workspaceIndex(...)`。
- 删除 `HarnessAgent.build` 中按 workspace 打开 SQLite 索引的所有权。
- 删除 `WorkspaceManager` 的四处本地写 upsert 调用。
- 删除索引相关的两个测试类（当前树中已不存在；本机未用 git 查旧文件名）。
- `docs/dev/zh/docs/others/going-to-production.md` 中索引相关段落已移除；当前 `docs/dev` 下 grep 不到 `WorkspaceIndex`。

## 4. 当前验证状态

2026-12-10 在本机跑过 `mvn -B -pl agentscope-harness -am -DskipTests -Dspotless.check.skip=true compile`，BUILD SUCCESS；未运行任何测试。以下测试类均存在但未在本机运行：

- harness：
  - `agentscope-harness/src/test/java/io/agentscope/harness/agent/filesystem/remote/store/BaseStoreContractTest.java`
  - `.../remote/store/KeyBatchesTest.java`
  - `.../remote/store/InMemoryStoreNamespaceTest.java`
  - `agentscope-harness/src/test/java/io/agentscope/harness/agent/filesystem/RemoteFilesystemKeyShapeTest.java`
  - `agentscope-harness/src/test/java/io/agentscope/harness/agent/filesystem/RemoteFilesystemGrepTest.java`
- 扩展：
  - `agentscope-extensions-redis/.../store/RedisStoreKeyListingIntegrationTest.java`，由 `AGENTSCOPE_TEST_REDIS_URL` 环境变量控制，未设置时整类跳过。
  - `agentscope-extensions-jdbc/.../store/JdbcStoreH2Test.java` 等 H2/SQLite 测试。
  - `agentscope-extensions-mongodb/.../store/MongoBaseStoreContractTest.java`、`MongoBaseStoreTest.java`。
  - `agentscope-extensions-postgresql/.../store/PostgresBaseStoreTest.java`。
  - `agentscope-extensions-oss/.../OssBaseStoreTest.java`、`agentscope-extensions-cos/.../CosBaseStoreTest.java`。
- codingagent：`agentscope-examples/agents/agentscope-codingagent/src/test/java/io/agentscope/harness/coding/store/SqliteBaseStoreTest.java`、`SqliteBaseStoreCASTest.java`。

建议接手后先执行：

```powershell
mvn -B -pl agentscope-harness -am "-DskipTests" "-Dspotless.check.skip=true" compile
mvn -B -pl agentscope-harness -am "-Dtest=BaseStoreContractTest,KeyBatchesTest,InMemoryStoreNamespaceTest,RemoteFilesystemKeyShapeTest,RemoteFilesystemGrepTest" "-Dsurefire.failIfNoSpecifiedTests=false" test
```

真实后端需要单独准备 Redis/MySQL/PostgreSQL/MongoDB 与 OSS/COS 凭据，属于未验证范围。

## 5. 剩余工作（对照 issue 草稿 v2）

| 草稿条目 | 状态 | 说明 |
|---|---|---|
| 1. `BaseStore.listKeys` 前缀只读原语 | 已实现 | 默认实现 + 各后端覆写 |
| 2. `BaseStore.getMany` 批量读 | 已实现 | JDBC 分批、Redis pipeline、Mongo `$in`、对象存储 16 并发 |
| 3. `ls` / `glob` 从前缀列表出发，只读返回项的值 | 已实现 | `listAllKeys` + `getMany` |
| 4. `exists(dir)` 改成 `listKeys(limit=1)` | 已实现 | 两种 key 形状各探一次 |
| 5. `grep` 用 `listKeys` + `getMany` | 已实现 | 不再逐 key 往返 |
| 6. `delete` / `move` 只处理目标路径下的 key | 已实现 | `keysAtOrUnder`，不读 value |
| 7. 删除 `WorkspaceIndex` 及 `withIndex` / spec 字段 / HarnessAgent / WorkspaceManager 四处 upsert | 已实现 | 破坏性 API 变更，见第 6 节 |
| 8. `BaseStore` 默认方法保证第三方实现可编译 | 已实现 | 未覆写时回退到 `search` / 逐 key `get` |
| 9. 真实后端实测与集成测试 | 部分 | 测试类存在，本机未跑；无 CI 证据 |
| 10. 文档收尾 | 未完成 | `docs/dev/zh/docs/harness/filesystem.md` 仍未描述 `listKeys` / `getMany` 与“列举不再走本地索引”；英文文档未同步 |
| 11. rebase 到最新 `upstream/main` | 未做 | 基线 `d5d5cea75` 之后的上游改动未合并 |
| 12. spotless 与全量测试 | 未做 | 编译时跳过了 spotless |

另外，草稿中“如果以后还想要缓存”的结论是约束而不是代码项：客户端缓存只能回答点查、必须有 TTL、不得回答列举；当前分支没有新增任何缓存。

## 6. 公共 API 变更

新增（二进制兼容）：

- `BaseStore.listKeys(List<String> namespace, String prefix, int limit, int offset)`
- `BaseStore.getMany(List<String> namespace, List<String> keys)`
- `BaseStore.normalizesKeys()`
- `KeyBatches`（public 工具类）

删除（不兼容）：

- `io.agentscope.harness.agent.filesystem.remote.store.WorkspaceIndex`
- `RemoteFilesystem.withIndex(WorkspaceIndex)`
- `RemoteFilesystemSpec.workspaceIndex(WorkspaceIndex)` 及其字段

受影响模块：agentscope-harness、agentscope-extensions-jdbc/postgresql/mysql/mongodb/redis/oss/cos、agentscope-codingagent 示例。外部第三方后端只要不引用被删类即可继续编译，未覆写新方法时走默认实现。

## 7. 关键文件清单

相对仓库根：

- `agentscope-harness/src/main/java/io/agentscope/harness/agent/filesystem/remote/store/BaseStore.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/filesystem/remote/store/KeyBatches.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/filesystem/remote/store/InMemoryStore.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/filesystem/remote/RemoteFilesystem.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/filesystem/remote/spec/RemoteFilesystemSpec.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/workspace/WorkspaceManager.java`
- `agentscope-extensions/agentscope-extensions-jdbc/src/main/java/io/agentscope/extensions/jdbc/store/JdbcStore.java`
- `agentscope-extensions/agentscope-extensions-jdbc/src/main/java/io/agentscope/extensions/jdbc/dialect/`（`storeListKeys` / `storeGetMany`）
- `agentscope-extensions/agentscope-extensions-postgresql/src/main/java/io/agentscope/extensions/postgresql/store/PostgresBaseStore.java`
- `agentscope-extensions/agentscope-extensions-mysql/src/main/java/io/agentscope/extensions/mysql/store/JdbcStore.java`
- `agentscope-extensions/agentscope-extensions-mongodb/src/main/java/io/agentscope/extensions/mongodb/store/MongoBaseStore.java`
- `agentscope-extensions/agentscope-extensions-redis/src/main/java/io/agentscope/extensions/redis/store/RedisStore.java`
- `agentscope-extensions/agentscope-extensions-oss/src/main/java/io/agentscope/extensions/oss/OssBaseStore.java`
- `agentscope-extensions/agentscope-extensions-cos/src/main/java/io/agentscope/extensions/cos/CosBaseStore.java`
- `agentscope-examples/agents/agentscope-codingagent/src/main/java/io/agentscope/harness/coding/store/SqliteBaseStore.java`
- `docs/dev/zh/docs/others/going-to-production.md`
- `docs/dev/zh/docs/harness/filesystem.md`

## 8. 下一步顺序

1. 编译 harness 与受影响扩展模块，确认当前分支在接手机器上可构建。
2. 跑第 4 节的定向测试；再准备 `AGENTSCOPE_TEST_REDIS_URL` 跑 Redis 集成测试。
3. rebase 到最新 `upstream/main`，重点检查 `BaseStore` 是否有上游新增的抽象方法、各 store 是否新增实现类。
4. 补 `filesystem.md`（中英）关于前缀列举、批量读、无本地索引的说明。
5. 跑 `spotless:apply` 与全量测试，把结果回填到本文第 4 节。
6. 重新核对 issue 草稿 v2 的实测数字是否仍与当前实现一致；不一致就更新草稿，不要把旧数字带进最终 issue。
