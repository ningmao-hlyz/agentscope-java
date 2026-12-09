# sandbox-lifecycle 分支状态

最后更新：2026-12-10
分支：`wip/sandbox-lifecycle`
基线：上游 `8b753d728`（2026-12-07，`docs(blog): publish AgentScope Durable Super-agent article (#4667)`）
本机检出：`D:\tmp\asm-handoff`
提交：`618f5451c`（`wip(sandbox): sandbox lifecycle redesign snapshot`，48 文件，+1841/−458，新增 `WorkspaceDurability.java` 与 `DaytonaSandboxRecoveryTest.java`）

## 1. 需求与核心问题

目标是给沙箱在 `stop` / `release` / `RETAIN` / 崩溃恢复下定义“保活”语义。原实现有三类失败形态：

1. 无法确认归属就执行破坏性动作：AgentRun 在 `409` 后默认 `NoopSnapshotSpec` + 非挂载工作区，删除实例等于丢工作区。
2. 归档没有成功却删除实例：`stop()` 失败或快照不可恢复时仍走 `shutdown()`。
3. 恢复后重复分配或泄漏：resume 404 后新建实例，但旧状态、旧快照、旧 claim 没有人回收；失败启动清理与 release policy 绑定，DELETE 路径不清理本次新分配。

相关背景：上游 #4641（Docker/K8s/AgentRun 支持 RETAIN）、#4646（失败清理与分配证据）、#4666（AgentRun RETAIN 改造）。本分支是设计验证快照，不是可直接提交的 PR。

## 2. 契约 5 条建议与代码落地情况

`refs/sandbox-lifecycle-contract.md` 第 I 节列了 5 条待拍板问题，逐条对照当前代码：

| # | 建议 | 代码现状 | 结论 |
|---|---|---|---|
| 1 | R2：`DELETE` 要求 `durability != INSTANCE_ONLY`，否则配置非法 | 没有策略矩阵校验。`SandboxManager.release` 只做保护性门控：`stopped && allocatedByThisStart() && hasRecoverableWorkspace(state) && shutdownStartAllocation()`；`INSTANCE_ONLY` 且本次分配时仍会删 | 未落地。当前是“尽量不误删”，不是 fail-fast |
| 2 | `durability` 由 client 计算、存进 state | 已落地。fresh create 时 `typedClient.durability(...)` 写入 state；resume 时若为 null 按快照能力回填；AgentRun resume 会按 NAS 重算 | 已落地 |
| 3 | `findExisting` 返回 `SandboxState`，用于 adopt | 未实现。没有 `findExisting`、`SandboxOwnership`、`creationId`、`resourceId`、marker 校验；复用仍靠 AgentRun 确定性 id、K8s claim、Docker 容器名等后端私有逻辑 | 未落地 |
| 4 | `RETAIN + noop guard` 允许但 warn | 已落地。`SandboxManager` 用 `warnedNoopRetention` 保证只 warn 一次：“RETAIN has no execution guard” | 已落地 |
| 5 | K8s 走 `agent-sandbox` 的 `Sandbox` + `SandboxClaim` | 部分落地。K8s client 确实基于 agent-sandbox，使用 `claimName`、`claimUid`、`createdClaimUid`、`terminateCreatedClaim`；但 `durability()` 仍返回 `forSnapshot(snapshot)`，没有把 PVC 识别为 `EXTERNAL_MOUNT` | 部分落地 |

默认值差异：契约把 `durability` 默认值定为 `INSTANCE_ONLY`，当前 `SandboxClient.durability(...)` 默认实现是 `WorkspaceDurability.forSnapshot(snapshot)`。本分支覆盖的 6 个后端都显式覆写，影响面是第三方后端：未覆写时只要传入非 `NoopSnapshotSpec` 就会被声明为 `ARCHIVED`，其 `stop()` 是否真的产出可恢复归档未经验证。

### 2.1 C1-C5 契约增量对照

- C1：新增 `WorkspaceDurability`（三值）。`SandboxOwnership`、`SandboxIdleStrategy` 未新增。
- C2：`SandboxClient.durability(...)` 已加；`findExisting`、`supportedReleasePolicies`、`idleStrategy` 未加；`supportsRetention()` 保留为独立默认方法。
- C3：state 新增 `durability`、`snapshotOnly`；`slotKey`、`creationId`、`resourceId`、`deletionRequested` 未加。
- C4：没有 public `resourceIdentity()`，而是在 `AbstractBaseSandbox` 加 protected `currentResourceId()`，由各后端覆写。
- C5：`SandboxAcquireResult.allocatedByThisStart()` 已加；`ownership()`、`slotKey()`、`creationId()` 未加。

结论：本分支实现的是契约的“保护侧”（durability + 本次分配证据 + 安全删除），没有实现“身份与 fencing 侧”（creationId/resourceId/marker/findExisting/策略矩阵）。文档必须按这个事实描述，不能声称已完成全部契约。

## 3. 已实现的核心机制

### 3.1 WorkspaceDurability

文件：`agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/WorkspaceDurability.java`

- `INSTANCE_ONLY`：实例销毁即工作区丢失。
- `ARCHIVED`：`stop()` 成功会留下可重建的归档。
- `EXTERNAL_MOUNT`：工作区在 NAS / PVC / bind mount 上，独立于实例。
- `forSnapshot(snapshot)`：`null` 或 `NoopSnapshotSpec` 返回 `INSTANCE_ONLY`，否则 `ARCHIVED`。

### 3.2 SandboxState 字段

文件：`.../sandbox/SandboxState.java`

- `WorkspaceDurability durability`：创建时解析一次，之后不随配置变化重解释。
- `Boolean snapshotOnly`：为 true 表示该状态记录只用于提供归档，不得再 resume 那个已退役实例。
- `workspaceProjectionHash` / `projectedWorkspacePaths`：投影缓存与清理账本，lifecycle 路径会在 probe 失败、分配回收、恢复时同步失效或保留。
- 旧 state 反序列化后 `durability == null`，走第 3.5 节的回填逻辑。

### 3.3 Sandbox 接口

文件：`.../sandbox/Sandbox.java`

- `default boolean allocatedByThisStart()`：当前实例是否由本次 `start()` 分配。
- `default boolean shutdownStartAllocation()`：只删除本次分配；默认实现先 `allocatedByThisStart()` 再 `shutdown()`。
- `default void cleanupAfterStartFailure()`：默认改为 no-op（原来是 `shutdown()`，属于“忘 override 就删掉上一次保留实例”的 footgun）。
- `default void abandon()`：只释放本地连接/句柄，不销毁底层资源。
- `default void onRetained()`：RETAIN 成功 stop 后的非破坏性维护，E2B 用它清理快照。

### 3.4 AbstractBaseSandbox 分配账本与 probe 失败

文件：`.../sandbox/AbstractBaseSandbox.java`

- `startAllocations` 记录 provider 确认创建的物理 id；`recordStartAllocation` 在创建成功后、就绪检查或工作区变更之前调用。
- `allocatedByThisStart()` 判断当前 `currentResourceId()` 是否仍在账本中。
- `shutdownStartAllocation()` 只在当前 id 属于本次分配时执行 `doShutdownStartAllocation`，成功后清 ready/projection 元数据；失败时把 id 放回账本并抛出。
- `cleanupAfterStartFailure()` 遍历账本逐个 `reclaimStartAllocation`，多个失败用 suppressed 聚合，不替换主异常。`stop()` 在 `startFailed` 为 true 时直接返回，不覆盖上一次快照。
- `probeWorkspaceRootForPreservedResume()` 只把 exit 0/1 当语义结果；超时、137、126/127、网络错误都会置 `workspaceProbeFailed = true` 并抛 `WORKSPACE_START_ERROR`。
- `start()` 失败时：如果 `workspaceProbeFailed && !allocatedByThisStart()`，恢复失败前的 `workspaceRootReady` 与 `projectionHash`（只读探测失败不能证明工作区丢了）；否则把两者失效，等待下次重试。

### 3.5 SandboxManager 编排

文件：`.../sandbox/SandboxManager.java`

- acquire 优先级不变：externalSandbox → externalSandboxState → 持久 state（非 snapshotOnly 才 resume）→ fresh create。
- `RETAIN` 在 acquire 前校验：client 必须 `supportsRetention()`，且必须有稳定 isolation key，否则抛 `SandboxConfigurationException`。
- fresh create 后写入 `durability`，调用 `carryOverRecoveryMetadata`，再 `carryOverPersistedSnapshotId`，保证 resume 404 回退到新建时仍指向旧快照。
- resume 时若 `durability == null`，按 `state.getSnapshot().isPersistenceEnabled()` 或 `forSnapshot(context.getSnapshotSpec())` 回填。
- `release` 的 RETAIN 分支：`stop()` → `saveState` → 若 stopped 且 saved 才 `onRetained()` → `abandon()`。
- `release` 的 DELETE 分支：先清 `snapshotOnly` 并保存；只有 `stopped && allocatedByThisStart() && hasRecoverableWorkspace(state)` 才 `shutdownStartAllocation()`；删除成功后把 `snapshotOnly` 置 true 并保存；未删除则 `abandon()`。
- `hasRecoverableWorkspace`：`durability == ARCHIVED` 时必须存在 `snapshot.isRestorable()`，否则不自动删除。
- `discard`：对失败启动调用 `cleanupAfterStartFailure()`，成功后 `abandon()`；失败则 abandon 的异常以 suppressed 附加后抛出。middleware 在启动失败时对每个 release policy 都调用 `discard`，不再只限 RETAIN。

### 3.6 middleware 顺序

文件：`.../agent/middleware/SandboxLifecycleMiddleware.java`

- acquire/start 失败时，`started == false` 走 `discard(result)`，不再走 `release(result)`，避免 DELETE 路径误伤上一次保留的实例。
- `started == true` 后才走 `release`。
- RETAIN 失败时额外 `persistState`，先把失效标记写回，防止下一次 acquire 复用旧的 ready/projection 元数据。
- `releaseForCall` 的 `lease.close()` 在 `finally` 中执行，release 抛异常也不会泄漏执行槽。

## 4. 逐后端改动

| 后端 | durability | 本次分配记录 | 回收/删除 | 备注 |
|---|---|---|---|---|
| AgentRun | 工作区被 NAS 配置（`serverAddr`、`mountDir` 均非空）或可写 OSS mount 覆盖 → `EXTERNAL_MOUNT`；否则 `forSnapshot(snapshot)` | `createSandbox` 成功后 `recordStartAllocation(id)` | `doReclaimStartAllocation` → `http.deleteSandbox(id)`；`doShutdownStartAllocation` 先关 MCP 再删 | resume 时按挂载状态重算 durability；旧 state 标 `EXTERNAL_MOUNT` 但当前无快照时降为 `ARCHIVED`/`INSTANCE_ONLY`；非自有实例 404 直接抛出，自有且需要持久挂载但配置缺失时抛配置异常 |
| Docker | `forSnapshot(snapshot)` | `docker run` 成功后记录 container id；启动异常时用 label `io.agentscope.sandbox.allocation=<uuid>` 反查可能已创建的容器并记账 | `shutdown()` 与 `shutdownStartAllocation()` 统一到 `doShutdownStartAllocation()`：stop → remove；`doReclaimStartAllocation` 删除容器并清相关 state | `containerOwned` 为 false 时 shutdown 只跳过；容器名仍为 `agentscope-sandbox-<sessionId>` |
| Kubernetes | `forSnapshot(snapshot)`，未识别 PVC 为 `EXTERNAL_MOUNT` | 新建 claim 时 `recordStartAllocation(sdkSandbox.createdClaimUid())` | `doReclaimStartAllocation` → `terminateCreatedClaim(uid)`；`shutdown()` 在 `claimOwned` 时终止 claim，否则只关连接；`delete()` 为空实现 | resume 不设置 `newClaim`，因此不记本次分配；claim ownership 来自 state，resume 后仍可能为 true |
| E2B | 工作区在 volume mount 下 → `EXTERNAL_MOUNT`；否则 `forSnapshot(snapshot)` | create 与 snapshot 替换路径都 `recordStartAllocation(newId)` | `doReclaimStartAllocation` kill + 清 state；`doShutdownStartAllocation` reclaim + `cleanupSnapshots()`；`cleanupAfterStartFailure` 继承账本清理，只回收本次 id | `supportsRetention()` 为 true；`onRetained` 做快照清理；`durability == ARCHIVED` 时缺少必需归档直接抛 `SNAPSHOT_RESTORE_ERROR` |
| Daytona | `forSnapshot(snapshot)` | `createSandbox` 后记录 id | `doReclaimStartAllocation` → `http.deleteSandbox(id)` | `ensureSandbox` 遇到 404：非自有实例重新抛出；自有实例清 ready/projection 后重建；`DaytonaSandboxRecoveryTest` 覆盖“确认 404 且自有才重建” |
| Local（durable-sandbox） | `INSTANCE_ONLY`（宿主目录本身就是被删资源） | 自己维护布尔 `allocatedByThisStart`，`Files.createDirectory` 成功才置 true | `cleanupAfterStartFailure` 只对 true 调 `shutdown()` 删目录 | 不继承 `AbstractBaseSandbox`；resume 校验 `.durable-sandbox-identity` marker 与 creation receipt 一致 |

## 5. 设计决策与理由

1. `ARCHIVED` 必须存在可恢复归档才允许自动删除。否则会出现“归档失败但实例已删”的数据丢失，`hasRecoverableWorkspace` 就是这条门控。
2. “本次分配”是删除的最低证据。`allocatedByThisStart()` 由后端在 provider 确认创建后记账，resume 出来的实例天然为 false，因此不会被 DELETE 分支误删。
3. 删除成功后保留 `snapshotOnly` 状态记录。它只提供归档指针，下次 acquire 不会 resume 已退役实例，而是按快照重建；这是“E2B 只发布快照”的落点。
4. resume 失败回退到 fresh create 时沿用旧 snapshot id。`carryOverPersistedSnapshotId` 避免把上一次归档变成孤儿，也避免新实例 `stop()` 覆盖不到旧归档。
5. probe 失败不重写 ready 元数据。只读探测失败只能证明后端不可达，不能证明工作区丢失；此时保留旧标记，防止下一次恢复覆盖活数据。
6. `cleanupAfterStartFailure` 默认 no-op、且对所有 policy 执行。失败启动只回收本次分配，和 RETAIN/DELETE 无关；这是对 #4646 的直接修正。
7. RETAIN 仍要求 `supportsRetention` 和稳定 isolation key。没有 guard 时只 warn 不 fail-fast，避免升级当天现有部署启动失败。

## 6. 已知风险与未完成项

### 6.1 review 结论

- Q1-Q3：`refs/sandbox-review-round2.md` 只说明“第一轮 Q1/Q2/Q3 仍需作者确认”，没有给出正文。当前无法从仓库材料还原这三条的具体内容，属于未决项，接手方需向用户确认。
- Q4（resume 出来的旧 state `durability == null`）：`SandboxManager.resume` 已补回填逻辑，风险大幅收窄；但 `AbstractBaseSandbox` 的 `hasRecoverableWorkspace` 对 null 仍按“不要求归档”处理，旧 state 的边界需要用测试锁定。
- Q5（AgentRun `serverAddr` guard）：方向正确，但没有直接单测；`nasMount()` 测试辅助总是设置 `serverAddr`，删掉 guard 现有测试不会失败。resume 时 state 权威与按当前 options 重算的取舍也还没有注释和测试。

### 6.2 功能缺口

- R2 未实现：`DELETE + INSTANCE_ONLY` 仍是合法配置，AgentRun 默认组合仍可能删掉不可恢复的工作区。
- RETAIN 覆盖不全：只有 E2B `supportsRetention() == true`；Docker、K8s、AgentRun、Daytona、Local 配置 RETAIN 会直接抛异常。这与 #4641 的目标不一致。
- K8s durability 把 PVC 场景报成 `forSnapshot`，`NoopSnapshotSpec` 下即 `INSTANCE_ONLY`；这会让 DELETE 分支因“无本次分配”而放弃删除，claim 只能等 provider 回收，存在泄漏。
- K8s residual claim：resume 后的 sandbox 不记本次分配，`delete()` 又是空实现；如果调用方期望显式 DELETE 清掉 claim，目前没有路径。
- E2B reclaim 边界：snapshot 替换时新实例已创建、旧实例 kill 失败会抛异常；`discard` 能回收新记录 id，但旧实例可能漏到 provider 到期。`cleanupSnapshots` 在 RETAIN 长期会话下只能尽力而为，快照数量不会收敛。
- Daytona 资源不存在：只在“已确认 404 且 state 标记自有”时重建；非自有实例直接失败。provider 侧并发删除或短暂 5xx 的语义没有测试。
- Docker 没有 provider 侧 idle timeout，RETAIN 需要调用方显式 delete 或自建清理策略；文档尚未写明。
- 与上游 #4666 的冲突：rebase 时 `AgentRunSandbox.java`、`AgentRunSandboxClient.java` 会冲突，重点是 `supportsRetention`、确定性 id 复用、404 重建、NAS 判定，需要人工合并。

### 6.3 验证缺口

- 未运行扩展模块测试（需要真实 K8s / E2B / Daytona / AgentRun 凭据）。
- 未运行全量测试与 `spotless:check`。
- 文档未更新：`docs/dev/zh/docs/harness/sandbox.md` 仍在描述旧的“每次 call 结束打包快照”模型，没有 durability、snapshotOnly、RETAIN 能力矩阵。

## 7. 关键文件与测试类

核心：

- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/WorkspaceDurability.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/SandboxState.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/Sandbox.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/SandboxClient.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/AbstractBaseSandbox.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/SandboxManager.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/SandboxAcquireResult.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/middleware/SandboxLifecycleMiddleware.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/impl/docker/DockerSandbox.java`
- `agentscope-harness/src/main/java/io/agentscope/harness/agent/sandbox/impl/docker/DockerSandboxClient.java`

扩展：

- `agentscope-extensions/agentscope-extensions-sandbox/agentscope-extensions-sandbox-agentrun/src/main/java/io/agentscope/extensions/sandbox/agentrun/AgentRunSandbox.java`
- `.../sandbox-agentrun/src/main/java/io/agentscope/extensions/sandbox/agentrun/AgentRunSandboxClient.java`
- `.../sandbox-kubernetes/src/main/java/io/agentscope/extensions/sandbox/kubernetes/KubernetesSandbox.java`
- `.../sandbox-kubernetes/src/main/java/io/agentscope/extensions/sandbox/kubernetes/KubernetesSandboxClient.java`
- `.../sandbox-e2b/src/main/java/io/agentscope/extensions/sandbox/e2b/E2bSandbox.java`
- `.../sandbox-e2b/src/main/java/io/agentscope/extensions/sandbox/e2b/E2bSandboxClient.java`
- `.../sandbox-daytona/src/main/java/io/agentscope/extensions/sandbox/daytona/DaytonaSandbox.java`
- `.../sandbox-daytona/src/main/java/io/agentscope/extensions/sandbox/daytona/DaytonaSandboxClient.java`
- `agentscope-extensions/agentscope-extensions-durable-sandbox/src/main/java/io/agentscope/extensions/durable/sandbox/LocalSandboxClient.java`

测试类：

- `agentscope-harness/src/test/java/io/agentscope/harness/agent/sandbox/SandboxRetentionTest.java`（23）
- `.../sandbox/SandboxManagerIsolationTest.java`（19）
- `.../sandbox/AbstractBaseSandboxSnapshotCleanupTest.java`（21）
- `.../middleware/SandboxLifecycleMiddlewareReleaseOrderTest.java`（12）
- `.../sandbox-kubernetes/src/test/java/.../KubernetesClaimLifetimeTest.java`
- `.../sandbox-agentrun/src/test/java/.../AgentRunSandboxWorkspaceRootTest.java`
- `.../sandbox-e2b/src/test/java/.../E2bSandboxRetentionTest.java`、`E2bSandboxStartFailureTest.java`、`E2bSandboxRecoveryTest.java`
- `.../sandbox-daytona/src/test/java/.../DaytonaSandboxRecoveryTest.java`
- `.../durable-sandbox/src/test/java/.../LocalSandboxClientTest.java`

## 8. 下一步（按优先级）

1. 决定是否实现 R2。若要实现，先在 `SandboxManager.acquire` 加策略矩阵校验，并接受 AgentRun 默认组合被拒；这需要用户拍板，不能默默改。
2. 补 Docker / K8s / AgentRun 的 `supportsRetention()` 与 RETAIN 路径，或在文档中明确本期只交 E2B，避免“看起来支持实则抛异常”。
3. 修 K8s durability：识别 PVC/`EXTERNAL_MOUNT`，并决定 resume 后 claim ownership 与显式 DELETE 的语义，补 claim 泄漏测试。
4. 补 Q5 的 `serverAddr` guard 单测；补旧 state（durability null）DELETE 边界的单测。
5. 处理 #4666 rebase 冲突，人工对齐 AgentRun 的 404 重建、确定性 id、NAS sync。
6. 跑扩展模块测试（有凭据的环境）、全量测试、`spotless:apply`，把结果回填到本文第 6.3 节。
7. 更新 `docs/dev/zh/docs/harness/sandbox.md`（中英）说明 durability、snapshotOnly、RETAIN 能力矩阵与未支持后端。
