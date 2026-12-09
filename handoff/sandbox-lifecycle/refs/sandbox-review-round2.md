# sandbox-lifecycle-p1 · 第二轮补充 Review

**对象**：`D:/tmp/agentscope-java` 分支 `sandbox-lifecycle-p1`，本地未提交改动（与第一轮同一份）
**日期**：2026-12-07
**方式**：全程只读用户工作树。编译产物写入各模块 `target/`；反向核查在**独立 git worktree 副本**进行，结束后已删除。用户工作树的 35 个改动文件与 HEAD (`8b753d7`) 均未被触碰。

本文是 `sandbox-review.md` 的补充，不替代第一轮。第一轮结论（0 个 P0/P1，3 question + 4 nit）依然成立。

---

## 本轮新增验证

| 项目 | 结果 |
|---|---|
| 六模块全量编译（harness + durable-sandbox + agentrun + daytona + e2b + kubernetes，`-am -DskipTests`） | **EXIT=0** |
| 反向核查 M1：把 `isWorkspaceRootCoveredByMount` 改成恒 `true` | `AgentRunSandboxWorkspaceRootTest` 7 跑 **1 fail**（`expected INSTANCE_ONLY but was EXTERNAL_MOUNT`）✅ 被抓到 |
| 反向核查 M2：删掉 `release` 里的 `allocatedByThisStart()` 门控 | `SandboxRetentionTest` 21 跑 **1 fail**（`resumedStateWithUnknownOwnershipIsAbandonedUnderDelete`）✅ 被抓到 |
| 反向核查 M3：把 `publishSnapshotOnly` 的 `setSnapshotOnly(true)` 改成 `false` | `SandboxLifecycleMiddlewareReleaseOrderTest` 9 跑 **2 fail** ✅ 被抓到 |
| `WorkspaceMountSupport` 新增 helper 边界探测（只读调用编译产物） | sibling 前缀 `/mnt/data-sibling` 不误判、`..` 拒绝、反斜杠/重复斜杠归一化均符合预期 |

**结论**：第一轮报告里"未做反向核查"的局限已消除。三个核心门控（路径覆盖、分配证据、恢复记录标记）都有**真实判别力**的测试覆盖，不是恒真断言。

---

## 新增 Question

### Q4 · `durability` 只在 fresh create 时设置，resume 出来的 state 该字段为 null — P3

`setDurability()` 的生产调用点只有 `SandboxManager.java:233`（fresh create 分支）；`resume` 分支（`:184-195`）直接 `client.resume(state)` 返回，不重算 durability。

- 由**本版本**写出的 state，JSON 里带 `durability`，反序列化后正常。
- 由**旧版本**写出的 state，该字段缺失 → `null`。此时 `hasRecoverableWorkspace` 里 `null != ARCHIVED` 为真，会退化成"允许删除"，绕过"归档工作区需快照可用"的保护。
- 触发路径较窄：普通 resume 的 `allocatedByThisStart()=false`，根本不进删除分支；只有 **E2B 在 start 时 404 → recreate**这类"resume 中发生新分配"的场景才会带 `allocatedByThisStart=true` 且 durability 仍为 null。此时若快照恰好不可用，仍会删实例。

**需要确认**：是否应在 resume 分支也用 `client.durability(...)` 补一次（或让 `hasRecoverableWorkspace` 对 null 取保守值）。考虑到该分支同时会刷新 `workspaceSpec`，补一次很自然。若判定为"旧 state 交由 provider 生命周期"，建议在文档那段明确一句。

### Q5 · AgentRun `isWorkspaceUnderMounts` 新增 `serverAddr` 非空条件，改变了 NAS 判定与 sync 行为 — P3

`AgentRunSandboxClient.java:191-195`：baseline 只判断 `mountDir != null && root.startsWith(mountDir)`；现在额外要求 `serverAddr` 非空非空白。

这个函数有三个调用点，改动会同时影响：
1. `durability()`（`:75`）→ 配置不完整的 NAS 从 `EXTERNAL_MOUNT` 降为 `forSnapshot(snapshot)`（通常 `INSTANCE_ONLY`）；
2. `create()`（`:103`）/`resume()`（`:130`）的 `state.setWorkspaceOnNas(...)` → `stop()` 是否执行 `sync`。

方向上是收紧（避免把没配 serverAddr 的 NAS 当持久挂载），合理；但测试里的 `nasMount()` 辅助方法总是设置 `serverAddr`，**这个新 guard 本身没有测试覆盖**（把 `serverAddr` 条件删掉，现有测试不会失败）。另一点：`serverAddr` 只在 `merge()` 里从调用参数或 defaultOptions 拷贝，没有从持久化 state 恢复——若历史 state 标记 `workspaceOnNas=true` 但当前 options 缺 serverAddr，resume 会重算为 false，可能跳过 stop 时的 NAS sync。两段逻辑（resume 保 state 权威 vs 重算 mount 判定）需要确认哪个为准。

---

## 新增 Nit

5. **新增的 public helper 在其专属测试类里零直接覆盖**：`isWorkspaceRootCoveredByMount` 是本次新增的 public API，但 `WorkspaceMountSupportTest`（专门测这个类的测试类）**没有改动**，grep 命中 0 次；只有 AgentRun 的 `durability` 测试间接覆盖两三个 case。反向核查 M1 证明间接测试能抓"恒真"这种粗粒度回归，但 `..` 路径、反斜杠、尾斜杠、挂载路径等于根等边界没有断言锁定。我实测这些边界行为都正确，只是缺少回归保护。

6. **`abandon()` 的 javadoc 与多数实现不符**：`Sandbox.java:83` 写的是 "Releases local connections without deleting the backing resource"，但只有 `AgentRunSandbox`（`mcp.close()`）和 `KubernetesSandbox`（`closeConnection()`）覆写了；Docker / E2B / Daytona / LocalSandbox 全是默认空实现。resume 实例在 DELETE 下走的就是 `abandon()`。若这些后端确实没有本地连接需要释放，建议把 javadoc 改成 "no-op by default"，否则第三方后端实现者会误以为必须/可以靠它做清理（与 `cleanupAfterStartFailure` 的注释风格一致会更好）。

---

## 追加确认"做对的地方"

- **`carryOverRecoveryMetadata` 只有 E2B 实现是对的**：核对了所有 state 子类，只有 `E2bSandboxState` 有 `snapshotIds` 这个快照清理账本需要跨恢复转移；Docker/K8s/Daytona/AgentRun/Local 的 state 无同类字段，默认 no-op 合理，不是漏实现。
- **middleware 失败路径删掉 `release(result)` 是正确的**：failed start + DELETE 现在只 `discard()`（回滚本次分配 + abandon），不会因 `release` 的 `stop/shutdown` 误伤"上一次保留的实例"；baseline 里那条 `sandbox.shutdown()` 恰恰是本次要修的问题。
- **`releaseForCall` 的 `lease.close()` 移入 `finally`**：`release` 抛异常时不再泄漏执行槽，比 baseline 稳。
- **LocalSandbox（durable-sandbox）实现自洽**：它不继承 `AbstractBaseSandbox`，自己用 `allocatedByThisStart` 布尔量；`start()` 里 `Files.createDirectory` 成功才置 true，`cleanupAfterStartFailure()` 只对 true 调 `shutdown()` 删目录，不会误删 resume 的既有目录；`durability()` 返回 `INSTANCE_ONLY` 也符合"目录即资源"的语义。
- **Docker 的 `shutdown()` 与 `shutdownStartAllocation()` 统一到 `doShutdownStartAllocation()`**：删除动作收敛到 `doReclaimStartAllocation()`，避免两条路径行为漂移。
- **文档中英两段与实现一致**，尤其"旧版或第三方后端未提供分配证据时，实例可由供应商生命周期或显式清理接管"准确描述了 `abandon()` 空实现的结果。

---

## 综合建议（不改代码）

1. 第一轮 Q1/Q2/Q3 仍需作者确认；本轮 Q4/Q5 优先级更低（P3），但都有明确的低成本修法：Q4 在 resume 分支补 `setDurability`，Q5 给 `serverAddr` guard 加一条单测。
2. 发布前跑全量套件（本轮仍只做了定向 + 编译，未跑 `mvn test` 全量）。
3. 若采纳 Q5 的"resume 保 state 权威"口径，建议在 `AgentRunSandboxClient.resume` 附近加一行注释说明为何不重算 `workspaceOnNas`。
