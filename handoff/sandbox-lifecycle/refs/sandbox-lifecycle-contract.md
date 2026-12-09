# 沙箱生命周期：实现思路与契约（草案 v0.1）

目标：先用一份契约把"生命周期的正确性"钉死，再让 Docker/K8s/AgentRun 各自实现。本文只定**契约与编排**，不含具体后端代码。

基线：`main@fd60611`（含 `#4647`）。参考实现：`agentscope-extensions-durable-sandbox/SandboxBindings.java`（下称 **durable**）。

---

## A. 五条不变量

写成可验证的句子，任何后端都必须满足，改动后也必须成立。

| # | 不变量 | 违反的后果 |
|---|---|---|
| **I1** | `stop()` 成功返回 ⇒ 工作区可在**没有该实例**的情况下恢复（由后端声明的 durability 保证） | 删实例 = 丢工作区 |
| **I2** | 破坏性动作只作用于 `ownership == PROVEN` 的实例，或 `durability != INSTANCE_ONLY` 的实例；否则只"放弃"不"销毁" | 误删他人/在用实例 |
| **I3** | 归属由三元组证明：`slotKey` + `creationId`（fence）+ `resourceId`（物理 id）；`ARCHIVED`/`EXTERNAL_MOUNT` 后端额外校验工作区 marker 文件 | 陈旧持有者覆盖新代 |
| **I4** | 同一 slot 只有一个有效代（`creationId`）；旧代只能放弃，不能写、不能删新代 | 并发双写 |
| **I5** | 失败启动只清理**本次分配**；清理失败以 suppressed 附加，不替换主异常 | 保留实例被误删 / 异常被吞 |

用户注入的 `externalSandbox` 永远属于 `USER_MANAGED`：不持久化、不销毁、不校验 marker（这条已有，保留）。

---

## B. 核心判据：一条规则替代"证明归属"的全部争论

> **R1：销毁的安全性由 `durability` 决定，不由归属决定。归属只在 `durability == INSTANCE_ONLY` 时才是必须的。**

推导：

- `durability != INSTANCE_ONLY`：删错最坏是浪费一次重建（工作区在 archive / mount 里），**不需要证明归属**；
- `durability == INSTANCE_ONLY`：删错就是丢工作区，此时唯一能保护的就是"这个实例确实是我建的" → 必须 `PROVEN`。

于是 `DELETE` 策略有一道硬门槛：

> **R2：`releasePolicy == DELETE` 要求 `durability != INSTANCE_ONLY`；否则配置非法。**

这条一落地，`#4666` 的 409-DELETE 就自动变成非法路径（AgentRun 默认 `NoopSnapshotSpec` + 非挂载工作区 = `INSTANCE_ONLY`），E2B 的漏实例也被同一条挡住。**它把"要不要证明归属"这个无法收敛的争论，换成了一个可判定的事实。**

### 能力矩阵（acquire 时校验，fail-fast）

| durability | DELETE | RETAIN | RETAIN + PROVIDER_PAUSE |
|---|---|---|---|
| `INSTANCE_ONLY` | ✗ 拒绝 | ✓（且永不销毁） | ✓（这是它唯一正确的用法，等价于 AgentScope Python 的 pause-never-kill） |
| `ARCHIVED` | ✓ | ✓ | ✓（仍须 `stop()` 归档，否则 provider 回收后无 archive） |
| `EXTERNAL_MOUNT` | ✓ | ✓ | ✓（无需 `stop()`，只需 `sync`） |

---

## C. 契约增量（代码级，尽量小）

### C1. 新枚举

```java
public enum WorkspaceDurability {
    /** Workspace lives only with the instance. Destroy loses it. */
    INSTANCE_ONLY,
    /** stop() writes an archive that can rebuild a new instance. */
    ARCHIVED,
    /** Workspace lives outside the instance (NAS / PVC / bind mount). */
    EXTERNAL_MOUNT
}

public enum SandboxOwnership { USER_MANAGED, PROVEN, UNPROVEN }

public enum SandboxIdleStrategy {
    /** Keep the instance running; no provider-side parking. */
    NONE,
    /** Let the provider pause/suspend it when idle (E2B onTimeout=pause, AgentRun idle timeout). */
    PROVIDER_PAUSE
}
```

`durability` **不是客户端的常量**，而是"给定配置下的函数"——AgentRun 已经证明这一点：`workspaceOnNas` 由 `isWorkspaceUnderMounts(workspaceRoot, mounts)` 逐实例算出（`AgentRunSandboxClient:95`）。

### C2. `SandboxClient`

```java
/** Workspace durability for this configuration. Default INSTANCE_ONLY (conservative). */
default WorkspaceDurability durability(
        WorkspaceSpec workspace, SandboxSnapshotSpec snapshot, O options) {
    return WorkspaceDurability.INSTANCE_ONLY;
}

/** Finds an instance already bound to this slot (label / metadata / deterministic id). */
default Optional<SandboxState> findExisting(SandboxIsolationKey slot, O options) {
    return Optional.empty();
}

/** Policies this backend can honour. RETAIN is derived from this, not a separate flag. */
default Set<SandboxReleasePolicy> supportedReleasePolicies() {
    return EnumSet.of(SandboxReleasePolicy.DELETE);
}

default SandboxIdleStrategy idleStrategy() {
    return SandboxIdleStrategy.NONE;
}
```

`supportsRetention()` 保留为 `supportedReleasePolicies().contains(RETAIN)` 的默认实现（不破坏现有调用）。

### C3. `SandboxState`（全部 `@JsonInclude(NON_NULL)`，缺省即"旧状态"）

```java
private String slotKey;             // 稳定工作区身份（scope key 字面量）
private String creationId;          // fence token，create 之前生成并落库
private String resourceId;          // provider 侧物理 id（容器 id / pod UID / sandbox id）
private WorkspaceDurability durability;   // 创建时解析一次，之后不随配置变化重解释
private boolean deletionRequested;  // 删除意图先落库，再执行（durable 的做法）
```

现有后端各自的 `sandboxId` 保留，读取顺序：`resourceId` 优先，回落后端字段。

### C4. `Sandbox`

只加一个"可被后端回答的事实"，不加流程：

```java
/** Provider-side physical identity of the running instance, or null when unknown. */
default String resourceIdentity() {
    return null;
}
```

marker 的读写由 `AbstractBaseSandbox` 用 `exec` 完成，路径沿用 durable 的 `.durable-sandbox-identity`（同一个文件，两条路径能看到同一份证据）。

### C5. `SandboxAcquireResult`

```java
SandboxOwnership ownership();     // USER_MANAGED / PROVEN / UNPROVEN
boolean allocatedByThisStart();   // 本次 start 新建的实例
String slotKey();
String creationId();
```

`allocatedByThisStart` 替代现在 E2B/AgentRun 私有的 `sandboxCreatedDuringStart`——两者语义相同，但现在是各后端自己记账，且只有 RETAIN 分支消费（`#4646` 的 B 缺陷）。

---

## D. 编排：acquire / release / discard

### D1. acquire

```
1  externalSandbox        → USER_MANAGED（不校验、不销毁）
2  externalSandboxState   → resume(state)，ownership = UNPROVEN（caller-owned）
3  slot = resolve(scope)；断言策略矩阵（R2）
   lease = guard.tryEnter(slot)          // noop 允许，但 RETAIN 下 warn（见 F4）
4  state = store.load(slot)
   if state != null:
        sandbox = client.resume(state)
        ownership = verify(state, sandbox)      // resourceId 相等 + marker 相等 → PROVEN
        if ownership == UNPROVEN: 不放回 store，也不删除；继续走 5（当 slot 无状态）
        else: return result(PROVEN, slot, state.creationId)
5  found = client.findExisting(slot)              // 可空
   if found != null && markerMatches(found): store.save(found); return result(PROVEN, adopt)
6  create:
   state.creationId = uuid();  store.save(state)          // 先落身份（durable 的做法）
   sandbox = client.create(...)
   state.resourceId = sandbox.resourceIdentity();  writeMarker(creationId);  store.save(state)
   return result(PROVEN, allocatedByThisStart = true)
```

第 4 步"UNPROVEN 时既不放回也不删"是关键：旧状态不可证时，**放弃引用**而不是"当它是我的"。第 5 步让 `#4666` 想要的 adopt 变成通用能力，而不是每个后端的私有逻辑。

### D2. release（按策略）

```
DELETE:
    stop()                                  // 归档；INSTANCE_ONLY 已被 R2 拒掉
    if (ownership == PROVEN || durability != INSTANCE_ONLY) shutdown()
    else abandon()                           // 只清内存引用，不销毁
RETAIN:
    if (durability == ARCHIVED) stop()       // provider 回收后仍能重建
    if (durability == EXTERNAL_MOUNT) sync()
    if (idleStrategy == PROVIDER_PAUSE) markIdle()   // E2B onTimeout=pause / AgentRun idleTimeout
    onRetained()                             // 非破坏性维护（关 MCP、清快照配额）
```

注意 `RETAIN` 下 `ARCHIVED` 仍然 `stop()`：这正是"RETAIN 只省一次 create"的成本，现在这条成本是**契约写明的**，不再靠注释解释。

### D3. discard（失败启动）

```
discard(result):
    if (!result.allocatedByThisStart()) return          // I5
    if (result.ownership() != PROVEN && durability == INSTANCE_ONLY) { abandon(); return }   // I2+R1
    delete(result.resourceId())                          // 只删本次分配
    // 失败 → 向上抛，由 middleware 以 suppressed 附加到启动异常（已有实现）
```

---

## E. 后端矩阵（谁是哪种 durability）

| 后端 | durability | findExisting | DELETE | RETAIN | PROVIDER_PAUSE | 需补 |
|---|---|---|---|---|---|---|
| E2B | `ARCHIVED`（tar / native snapshot）；配 `NoopSnapshotSpec` 时 `INSTANCE_ONLY` | 需在 create 时打 metadata label（当前没有） | ✓ | ✓ | ✓（pause，beta） | label + `resourceIdentity()` |
| AgentRun | `EXTERNAL_MOUNT`（工作区在 mounts 下）/ `ARCHIVED`（有 snapshot）/ `INSTANCE_ONLY`（默认） | 确定性 id（等价，直接用） | 仅当非 `INSTANCE_ONLY` | ✓ | ✓（`sandboxIdleTimeoutSeconds`，已有） | 把 `workspaceOnNas` 映射为 durability |
| Docker | `ARCHIVED`（tar）/ `EXTERNAL_MOUNT`（volume） | label `agentscope.slot` | ✓ | ✓ | ✓（容器 stop/start） | label、`resourceIdentity()` = containerId |
| Kubernetes | `ARCHIVED` / `EXTERNAL_MOUNT`（PVC） | label 或 claim UID | ✓ | ✓ | 仅走 `agent-sandbox` CRD 时有 pause | 决定是否用 CRD（见 G） |
| Daytona | `ARCHIVED`（tar） | 需确认 label 支持 | ✓ | ✓ | Daytona 自带 auto-stop | 确认 label / 停机和重连语义 |
| Local / durable | `EXTERNAL_MOUNT`（宿主目录） | 宿主目录本身 | ✓ | ✓ | 无 | 复用 durable 的 binding |

**P1 必须把这 5 个生产 client 的 `durability(...)` 都写上**——否则默认 `INSTANCE_ONLY` 会让 E2B 的 DELETE 退化成"只放弃"，变成泄漏。

---

## F. 兼容与迁移

1. **旧状态**（无 `creationId` / `resourceId` / `durability`）：`ownership = UNPROVEN`。行为：`durability != INSTANCE_ONLY` 时仍可删除（R1：安全）；`INSTANCE_ONLY` 时不删除，等 provider TTL。不写破坏性迁移，不需要清库。
2. **`workspaceOnNas` → `durability`**：AgentRun 读旧字段继续工作，写时双写；`durability` 一旦写入即优先。
3. **`supportsRetention()`** 保持默认实现，现有第三方后端不改也能编译。
4. **`SandboxLease.noop()` 默认**：`RETAIN` + noop guard **允许但 warn**（一行日志）。不做 fail-fast：那会让现有部署在升级当天启动失败；真正的门禁放在 G 的配置校验里。
5. **`AgentRunFilesystemSpec` 默认 `NoopSnapshotSpec`**：在 R2 下，它的默认组合（DELETE + INSTANCE_ONLY）会变成非法。**这是本设计唯一的行为破坏点**，必须单独在 issue 里问维护者，不能夹带。

---

## G. 实施阶段与验收

| 阶段 | 内容 | 文件 | 行数 | 前置 |
|---|---|---|---|---|
| **P1** | `WorkspaceDurability` + 5 个 client 声明 + R1 的保护侧（不证明不删）+ `allocatedByThisStart` 收敛 | 8 | **~300** | 无（可独立合，只减少删除） |
| **P2** | `creationId`/`resourceId`/marker + `findExisting` + fencing + 策略矩阵校验（含 R2） | 12 | **~600** | 需维护者认可 R2，因为它会拒掉 AgentRun 默认组合 |
| **P3** | `SandboxIdleStrategy` + 各后端 parking 实现 | 6 | **~250** | 可延后 |
| **P4** | 账本（retiring / tombstone / reconciler） | — | 1500+ | **不做**，`canDelete` 语义已覆盖一半 |

### 给"别人基于我的做"的交付物：契约测试基类

`AbstractSandboxLifecycleContractTest`（harness 的 test-jar 里），任何后端继承即得 6 条验收：

1. `durability` 声明与 `stop()` 行为一致（`ARCHIVED` 必须真的能重建，`EXTERNAL_MOUNT` 必须不写 archive）；
2. `DELETE` 下 `stop()` 成功后从新实例恢复内容；
3. 失败启动只清本次分配，旧实例存活（`#4646` 的 C）；
4. `UNPROVEN` 时不删除（`#4666` 的 409）；
5. 旧状态（缺字段）不删除，且不炸；
6. 清理失败 → `getSuppressed().length == 1` 且主异常不变（`#4647` 已实现，补成契约测试）。

Docker/K8s 的认领者只需要实现 `durability` + `resourceIdentity` + 可选 `findExisting`，然后继承这个基类跑绿——这是"他们基于我的做"最具体的形态。

---

## H. 与 durable 的映射（不重复造）

| durable 已有 | 本契约对应 | 处理 |
|---|---|---|
| `creationId` + `FENCED` | `SandboxState.creationId` | 同名同义，直接对齐 |
| `resourceId` + `INCOMPATIBLE` | `SandboxState.resourceId` | 同上 |
| marker 文件 | `.durable-sandbox-identity` | **共用同一文件**，两条路径互相可校验 |
| `canDelete` 屏障 | `deletionRequested` + `RETAIN` 下不销毁 | 语义对齐；harness 暂不引入共享计数的屏障 |
| `reconcileCreation` | `findExisting` + marker 校验 | harness 版本不需要宿主授权，只做"探到就 adopt" |
| `tx.schedule(ALIVE)` | `idleStrategy` / provider timeout | 不做持久化保活待办（无池化需求） |

P2 完成后，durable 的 `persistResource` / `verifyIdentity` / `verifyMarker` 应当可以直接改成调用 harness 的公共实现，净增代码远小于 600。

---

## I. 需要拍板的 5 条

1. **R2（`DELETE` 要求 `durability != INSTANCE_ONLY`）是否成立**？它是整套设计的地基，但会拒掉 AgentRun 的默认组合。
2. **`WorkspaceDurability` 放 `SandboxClient` 还是 `SandboxState`**？我选"client 算、state 存"（配置变化不会追溯解释旧实例）。
3. **`findExisting` 返回 `SandboxState` 还是 `Optional<String>`（裸 id）**？返回 state 便于复用 `resume()`，但要求后端能自己构造 state。
4. **`RETAIN + noop guard` 只 warn 还是 fail-fast**？我选 warn（升级不炸），真正的门禁交给配置校验。
5. **K8s 是否走 `kubernetes-sigs/agent-sandbox` 的 `Sandbox` + `SandboxClaim`**？走的话 claim UID 直接提供归属、CRD 提供 pause，P2/P3 在该后端几乎零成本；不走则要自己打 label、自己实现停机。
