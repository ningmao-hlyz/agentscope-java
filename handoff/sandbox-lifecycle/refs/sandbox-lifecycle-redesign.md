# 沙箱生命周期重设计：定位、方案谱系与多框架对照

调研时间 2026-12-06。代码基线 `main@fd60611`（含 `#4647`）。所有"代码依据"都标注了文件与行号，所有"框架事实"都来自官方文档或仓库源码，没有推断。

---

## 0. 结论先行

**不用发明新模型——正确的模型已经在这个仓库里了，只是它只存在于 durable 层（`agentscope-extensions-durable-sandbox`），harness 的 `SandboxManager` 那条路径还是旧的一套。**

具体三句话：

1. 现在的缺陷不是"RETAIN 做错了"，而是 harness 契约把**归属判断留给了后端自己的本地变量**，同时又允许后端对不确定归属的实例做破坏性动作。三个后端因此长出三种失败形态（漏 / 删 / 抢）。
2. 这个缺陷只在一种前提下才致命：**销毁实例会连带销毁工作区**。一旦工作区独立持久，销毁就是无条件安全的，归属从"必须证明"降级为"只为效率服务"。
3. durable 层已经把这个前提和归属都实现了：`creationId`（fencing）+ `resourceId`（物理身份）+ marker 文件（工作区证据）+ `canDelete` 屏障（默认拒绝删除，等所有共享执行收尾）+ `reconcileCreation`（用独立证据收敛"创建结果未知"）。所以重设计的正确表述是：**把 durable 的三件套上提到 harness 契约，让两条路径共用一套原语**，而不是再造一个生命周期。

---

## 1. 项目定位：这是"分布式、无状态、长程"框架，不是"单机 agent CLI"

README 自述（`README_zh.md`）：

- 面向**企业级、分布式、生产环境**；
- `v2.0.0-RC2` 起 **Agent 完全无状态改造**，session / memory 走 Redis / MySQL / PostgreSQL / OSS / COS，**跨副本 session 恢复**；
- `2.1 Durable`（开发中）：持久 Turn、有序排队、执行中补充输入、**暂停与恢复、故障恢复、沙箱异步执行**。

这四件事叠加，对生命周期只有一种合理解：

> **沙箱实例必须被视为"可以被任意进程、任意时刻回收的计算资源"；工作区则必须能在没有该实例的情况下恢复。**

因为只要 agent 无状态、且沙箱可能跨 worker 存活，"这个实例是不是我的"就永远无法由本地内存回答。

### 代码里的实际模型：主语是 slot，不是容器

`IsolationScope`（`agentscope-harness/.../agent/IsolationScope.java`）的 javadoc 写得很清楚：

- scope 决定持久化 `_sandbox.json` 用的 key；**同一 scope key 的调用会"顺序复用"同一个沙箱**（每次从上次持久化的状态 resume）；
- 并发说明：**同一 scope 的并发调用各自拿到自己的容器**，结束时收敛到最后写入的快照（last-write-wins）。

`SandboxManager#acquire` 的实际顺序（`:110` 起）：

```
externalSandbox → externalSandboxState → 读 stateStore(scopeKey) 命中则 resume
                → 否则 client.create(...)
```

所以真实语义是：**一个 scope slot，一个工作区，一个可被替换的实例**。RETAIN 想省的其实是"下次调用时重建这个 slot 的实例"，不是"保住某个容器"。

这个区分很重要，因为现在 API 的粒度是 call，而语义的粒度是 slot；`#4646` 那三个 bug 全部长在这个错位上。

---

## 2. 缺陷的结构（不是三个 bug，是一个洞）

### 2.1 一句话

契约没有"所有权"原语：后端只有 `state.sandboxId` 和一个 per-handle 布尔值 `sandboxCreatedDuringStart`，两者都是本 JVM 的意见；而 `delete` / `shutdown` 允许对不确定归属的实例执行。

### 2.2 三个已发生的形态 + 一个将发生的形态

| 后端 | 判定方式 | 失败形态 |
|---|---|---|
| E2B（`#3413`） | 替换时新建实例并记账新 id，旧实例杀掉；失败清理原本只接在 RETAIN 分支 | **漏**（新实例无人回收，计费到 provider 到期）；已在 `#4647` 修掉 |
| AgentRun（`#4666`） | 确定性 id + `POST` 之前先写 state；`409` 时无法证明是自己建的 → `DELETE` | **删**（默认 `NoopSnapshotSpec` 下工作区不可恢复） |
| Docker / K8s（`#4641` 待做） | 复用 container / claim | **抢**（同隔离键两个副本都认为自己持有，双写同一工作区） |

### 2.3 为什么在分布式下必然

`IsolationScope` 的并发说明已经承认了"同 scope 并发会各自建容器、最后写赢"。这在 DELETE 策略下只表现为"上次的快照被覆盖"；一旦开了 RETAIN，同一个窗口就变成"删掉对方正在用的容器"。而框架并没有强制同一个键上的串行化——`SandboxLease.noop()` 是默认值（`SandboxManager:150` 附近），文档只是"要求配 guard"，代码不拦。

### 2.4 关键洞察：销毁的危险来自工作区，不来自实例

如果工作区能在没有实例的情况下恢复（archive / NAS / PVC / bind mount），那么"删错实例"最坏只是浪费一次重建，**不需要证明归属**。所以真正的判据只有一条：

> **这个后端的工作区，是否独立于实例存在？**

- 是 → 实例可随时销毁；归属只影响效率（别打断别人正在跑的调用）。
- 否 → 任何删除都是数据丢失风险，此时不允许"猜"，只能"放弃 + 等 provider 回收"。

现在契约里没有这个判据，所以 E2B（有 archive）和 AgentRun（默认无 archive）被当成同一类对象处理。

---

## 3. 生命周期方案谱系

| # | 模型 | 代表 | 成立前提 | 解决什么 | 新增什么风险 |
|---|---|---|---|---|---|
| **S0** | 每次调用一个实例（用完即毁） | 本仓库 DELETE（默认） | 工作区能从 archive 恢复 | 无孤儿、无归属问题 | 每轮重建成本；archive 必须可靠 |
| **S1** | slot 保活（RETAIN） | `#3413` / `#4666` | 有串行化（guard）+ 有限 timeout + 能证明归属 | 省掉 create + 唤醒 | 双真相（archive 与活实例可能不一致）；归属缺陷；空闲计费 |
| **S2** | provider 原生死活（pause / idle timeout） | E2B `onTimeout=pause`、AgentRun `sandboxIdleTimeoutSeconds`、Agent-sandbox CRD pause | provider 支持 pause 或空闲回收 | 空闲不付 compute，恢复仍是同一实例 | 依赖 provider 语义与区域可用性；pause 后工作区是否保证不丢要看 provider |
| **S3** | 池 + 认领（claim / warm pool） | DeerFlow warm pool、`kubernetes-sigs/agent-sandbox` 的 `SandboxWarmPool` + `SandboxClaim` | 有调度器/CRD 与容量账 | 冷启动最快；容量可控 | 需要账本、租约、对账；重 |
| **S4** | 工作区即真相，计算可抛弃 | OpenHands（`/workspace` bind mount）、AgentRun+NAS、K8s+PVC、Modal exit snapshot | 工作区独立持久 | **销毁无条件安全**，归属退化为效率问题 | 持久层成本；跨节点挂载一致性 |

**S4 是底座，S1/S2/S3 都是它之上的优化。** 现在这套实现有 S4 的一半（E2B 有 snapshot、AgentRun 有 NAS 选项），但没有把"工作区是否独立持久"变成契约能力，于是每个后端自己决定"我能不能删"——这就是缺陷的来源。

---

## 4. 多框架对照

| 实现 | 生命周期单位 | 保留方式 | 身份 / 归属 | 工作区独立于实例？ | 孤儿回收 |
|---|---|---|---|---|---|
| **本仓库 harness** | 调用（API）× slot（语义） | `stop()` 归档 → DELETE 销毁 / RETAIN 保活 | `state.sandboxId` + per-handle 布尔（**不可证**） | 有 archive 即可（E2B snapshot / NAS / tar），但非契约概念 | 无（只靠 timeout） |
| **本仓库 durable** | binding（namespace + 稳定资源标识） | `Target.withKeepAlive` + 持久化保活待办 | **`creationId` + `resourceId` + marker 文件，重连时双向校验** | 是（resume 必须连原实例、不得重建工作区） | 有（`canDelete` 屏障 + 幂等删除重试 + `reconcileCreation`） |
| **AgentScope Python** | workspace_id | `close()` 调 `pause()`，从不 kill | metadata（`workspace_id`）+ 租约续约（`_renew_lease` / `lease_lost`） | **否**（沙箱文件系统即持久层，无快照） | 弱（多实例只取最新 + warning，明确 "left to the operator"） |
| **DeerFlow** | thread（user+thread+skills_root） | active → warm pool；只有 dead / shutdown 才 kill | metadata + **集群级 ownership 租约（redis）+ 容量账本** | 靠池内实例存活，无跨过期重建 | 强（`_eviction_tombstones` + `_reconcile_remote_sandboxes` + orphan TTL） |
| **kubernetes-sigs/agent-sandbox** | `Sandbox` CRD（有状态单例 Pod） | CRD 原生 **pause / resume**；`SandboxWarmPool` 预热 | **`SandboxClaim` 身份以 claim name + UID 注入 Pod metadata** | 是（可配持久存储，重启后保留） | 由 controller 管（含计划删除） |
| **OpenHands** | conversation | 空闲 **20 分钟**停容器（`OH_CONVERSATION_IDLE_TTL_SECONDS`），下次按需再起 | conversation → `sandbox_id` + per-conversation `session_api_key` | **是**（`/workspace` 等三个 bind mount，容器删了文件还在） | 有（Agent Server 启动时清掉上次残留容器） |
| **Modal** | Sandbox 对象 | 默认寿命 **5 分钟**（最长 24h）+ `idle_timeout`；实验性 persistent sandbox 可 pause/resume（**100ms 恢复**） | **只能按 id 重连**（persistent 不支持 list/name） | 是（filesystem snapshot，默认保留 30 天） | 弱（by-id only，等于承认孤儿存在） |
| **AgentCore Code Interpreter** | session | session 超时（默认 **15 分钟**，最长 8h）自动终止 | session API + microVM 独占 | **否**（session 终止即数据清理；数据 TTL 30 天） | 服务端管 |
| **E2B** | sandbox | `pause`（beta）+ snapshot + kill；`onTimeout=pause` | 自己管 id（本仓库封装） | 是（snapshot / archive） | 靠自己 |

三条能直接拿来用的结论：

1. **主流实现的生命周期单位都不是"一次调用"**：OpenHands 是 conversation、AgentCore 是 session、agent-sandbox 是 CRD 对象、DeerFlow 是 thread。我们语义上是 slot，但 API 是 call。
2. **凡是要"删"的地方，都把身份做成了可校验的东西**：agent-sandbox 用 claim UID、Python 用 metadata + 租约、durable 用 creationId + marker。没有一家是靠"我记得我建过"。
3. **凡是不做持久化的（Python、AgentCore），都明确放弃了"沙箱没了工作区还在"这个能力**，也因此不需要归属——它们用"销毁即全部结束"换掉了这个问题。中间态（想保活又不想做持久层）就是我们现在这个位置，也是唯一一个必须同时解决两个问题的地方。

---

## 5. 关键发现：durable 层已经把这件事做对了

`agentscope-extensions-durable-sandbox` 的 `SandboxBindings`（993 行）不是"另一套沙箱"，而是**同一批 `SandboxClient / Sandbox` 之上的一层生命周期协议**，文档在 `docs/dev/zh/docs/harness/durable.md#持久-sandbox-绑定`。代码事实：

| 原语 | 位置 | 作用 |
|---|---|---|
| `creationId`（fencing） | `persistResource`：`!creation.equals(state.creationId)` → `FENCED "Sandbox creation ownership changed"` | 防陈旧持有者写入 |
| `resourceId`（物理身份） | 同上：`resource.equals(state.resourceId)` 否则 `INCOMPATIBLE "physical identity changed"` | 实例被换掉时拒绝复用 |
| marker 文件 | `verifyMarker`：`cat <MARKER>` 必须等于 `creationId` | **工作区证据**，不只看 id |
| `canDelete` 屏障 | `Builder.canDelete(Predicate<Binding>)`，注释 "must include every admitted operation…" | 所有共享执行收尾前**拒绝删除** |
| `reconcileCreation` | `:653`，需 `evidenceRef`，注释 "never creates or starts" | "创建结果未知"用独立证据收敛，不重建 |
| 保活待办 | `tx.schedule(ALIVE, …)` | 缓存淘汰 / 宿主替换不遗弃环境 |

也就是说：我上一轮建议的 `ownerToken` / "证明不了就不许删" / "create 前先落身份" / "探活再 adopt"，在这个仓库里**已经有实现和文档**，只是它只服务 durable 执行路径，harness 调 `agent.call()` 时走的是老的那条。

这改变了重设计的性质：**不是新设计，是收敛两套实现**。风险和维护成本都比"发明一套新生命周期"低得多，也更容易被维护者接受——因为不需要他判断"这个设计对不对"，只需要判断"要不要把 durable 的契约上提"。

---

## 6. 重设计提案：三层上提

### 层 0：不变量（必须先有，否则后面都是补丁）

给 `SandboxClient` 加一个能力位，回答"工作区能否在没有这个实例时恢复"：

```java
/** Whether the workspace survives the instance: archive / NAS / PVC / bind mount. */
default boolean workspaceDurableWithoutInstance() { return false; }
```

规则随之确定：

- `true`：实例可销毁，删除只受效率约束（不打断他人调用）；
- `false`：**不允许删除未确认归属的实例**，只允许"放弃 + 等 timeout 回收"，并且 `supportsRetention()` 应直接返回 `false`（因为保活对它毫无收益：实例没了工作区也没了）。

这一条如果先落地，`#4666` 的 409 和 E2B 的漏实例都会被同一条规则挡住。

### 层 1：身份（从 durable 上提）

- `SandboxState` 增 `creationId`（fencing）+ `resourceId`（物理身份）；
- `SandboxClient` 增 `findBySlot(slotKey)`（默认 `Optional.empty()`），或直接复用各 provider 的 metadata/label 查询；
- `AbstractBaseSandbox` 统一实现"重连前校验 resourceId、必要时校验 marker"，后端不再各写一遍。

### 层 2：策略（替代 `releasePolicy`）

```java
enum SandboxLifecyclePolicy { EPHEMERAL, RETAIN, PROVIDER_IDLE }
```

每个后端声明支持的子集与降级路径（例：Docker 可 `RETAIN`；K8s 只有在用 agent-sandbox CRD 的 claim 时才支持 `PROVIDER_IDLE`；无持久化的后端只允许 `EPHEMERAL`）。

### 实施规模（沿用上一轮的实测口径）

| 阶段 | 内容 | 文件 | 行数 | 备注 |
|---|---|---|---|---|
| P1 | 层 0 能力位 + "不证明不删" + 清理失败 suppressed | 3–5 | **250–350** | 无 schema 变更，可独立 PR，能直接消掉"删"这一类 |
| P2 | 层 1 身份上提，durable 侧改为复用同一接口 | 8–12 | **500–700**（含把 `SandboxBindings` 内联逻辑抽成公共部分，净增可能只有 300–400） | 需要在 K8s PR 之前完成，否则 K8s 会再发明一套 |
| P3 | 层 2 策略枚举 + 各后端降级表 | 6–8 | 200–300 | 可以跟着 P2 一起 |
| P4 | 账本（retiring / tombstone / reconciler） | 契约 + 全部后端 | 1500–2500 | **暂不做**：只有出现池化或跨副本配额时才需要，durable 的 `canDelete` 屏障已经覆盖了它的一半 |

### 推荐顺序

1. **P1 立刻做**（一个 PR，针对 `#4666` 的 409 与"未确认归属只放弃"）；
2. **P2 + P3 在 K8s PR 之前做**，并且以"抽接口、两条路径共用"的方式，而不是在 harness 里再写一份；
3. **P4 等 2.1 Durable 真正跑多副本时再评估**——那时才需要租约和容量账，durable 里的机制可以直接搬。

---

## 7. 需要维护者拍板的问题

1. **单位问题**：生命周期按 slot 还是按 call？现在 javadoc 是 slot、API 是 call。如果要按 slot，`acquire`/`release` 的语义要改（release 之间不再销毁）。
2. **K8s 走哪条路**：直接用 `kubernetes-sigs/agent-sandbox` 的 `Sandbox` + `SandboxClaim`（自带 pause/resume、claim UID 身份、warm pool），还是自己管 Deployment/Pod？前者能让归属和 pause 都不用自己实现。
3. **`PROVIDER_IDLE` 是否独立策略**，还是 `RETAIN` 的一个 hint？前者更清晰，但会增加策略矩阵。
4. **"没有独立持久化的后端是否允许 `supportsRetention() == true`"**？我认为应显式禁止（见层 0），但这会改变 AgentRun 当前的默认组合（`NoopSnapshotSpec` + 默认非挂载工作区）。
5. **2.1 Durable 的"沙箱异步执行"是否跨 worker 持有实例**？如果是，P1 不够，必须在 P2 里一并做租约。

---

## 附录：证据清单

代码（`main@fd60611`）：

- `agentscope-harness/.../agent/IsolationScope.java`：scope 语义、并发各自建 + last-write-wins
- `agentscope-harness/.../agent/sandbox/SandboxManager.java:110-200`：acquire 的四级优先与 guard
- `agentscope-harness/.../agent/sandbox/Sandbox.java:97`、`SandboxClient.java:53`：契约全貌（无身份/无持久化能力位）
- `agentscope-extensions/.../durable/sandbox/SandboxBindings.java:595-665`：`creationId` / `resourceId` / `verifyMarker` / `reconcileCreation`
- `agentscope-extensions/.../durable/sandbox/SandboxBindings.java:951`：`canDelete` 屏障
- `docs/dev/zh/docs/harness/durable.md`（持久 Sandbox 绑定一节）：设计意图与边界

外部：

- kubernetes-sigs/agent-sandbox README（`Sandbox` / `SandboxClaim` / `SandboxWarmPool`，pause/resume、claim 身份注入 Pod）
- OpenHands `docs.openhands.dev/.../docker-execution`（per-conversation 容器、`/workspace` bind mount、`OH_CONVERSATION_IDLE_TTL_SECONDS=1200`、启动时清理残留容器）
- Modal `docs.guide/sandboxes` + `sandbox-persistence`（默认 5 分钟、最长 24h、idle_timeout；persistent sandbox pause/resume 100ms、只能按 id 重连；exit snapshot 保留 30 天）
- AWS Bedrock AgentCore Code Interpreter `session-characteristics`（默认 900s、最长 28800s、session 终止即数据清理、TTL 30 天）
