# agentscope-java #4641 跟踪 + E2B RETAIN 排查

时间：2026-12-05 21:5x（main HEAD `fd60611`，已在本地稀疏克隆核对源码）
Issue：https://github.com/agentscope-ai/agentscope-java/issues/4641

---

## 一、Issue 现状（截至刚才）

- 标题：`[Feature]: Support RETAIN sandboxes for Docker, Kubernetes, and AgentRun`
- 创建：2026-12-05T09:11Z，作者 jujn（maintainer），标签 enhancement / help wanted，state=OPEN
- 背景：核心层已有 `SandboxReleasePolicy.RETAIN` + `SandboxClient#supportsRetention` + `cleanupAfterStartFailure` 契约，E2B 已实现（PR #3413，同日 09:10Z 合并，比 issue 早 1 分钟）。本 issue 是把同一能力铺到 Docker/K8s（PR1）和 AgentRun（PR2），Daytona 明确 out of scope。
- 认领（均为今天，尚无对应 PR）：
  - **PR1 docker-kubernetes**：CryoThrust，10:09Z，基于 `main@0b3739c60` 自查了契约，声明 Docker 本地实测 + K8s 仅 SDK/fixture（无真实集群），并明确不复用已关闭 #2980 的隐式 deadline 策略。
  - **PR2 agentrun**：kevinvv03，11:23Z，声明复用确定性 sandbox ID、只在远程实例确实消失时重建、保留期关闭本地 MCP 通道、无 AgentRun 真实环境故用 MockWebServer。
- **没有已开的 PR**：全仓搜索 `4641` 只命中一个 dependabot PR；CryoThrust/kevinvv03 目前都没有对应 retain PR 落地。所以现在能做的只有"预备 review 关卡"，等 PR 上来。

## 二、两个 PR 的 review 关卡（按 issue 验收点 + 现有契约整理）

必须一致实现、不许再引入第二套状态机：

1. `supportsRetention()` 返回 true（client 侧）。
2. 同一 isolation key + 同一 serialized state 时必须复用底层资源（Docker container / K8s pod+sandbox CR / AgentRun sandbox id），不得新建。
3. 必须记录"本次 `start()` 是否自己分配了资源"（E2B 的做法：`sandboxCreatedDuringStart`，在每一条创建路径上都赋值，包括 404 重建与 snapshot 替换路径）。
4. 必须 override `cleanupAfterStartFailure()`：
   - 只销毁本次 start 分配的；
   - 预存在的 retained 资源必须存活；
   - 本地传输/MCP 连接要安全关闭（AgentRun 尤其）。
   - **默认实现是 `shutdown()`**，即"忘了 override 就等于把上一次保留下来的沙箱删掉"，属于数据丢失级 footgun，PR 里要看到显式 override + 对应测试。
5. `RETAIN` release 路径下保留资源，并且 **不能**走 `shutdown()`。
6. 显式 delete 要销毁自有资源并清理状态；kill 失败不能把仍然存活的实例 id 抹掉（否则下次会重新创建、旧实例泄漏计费）。
7. failed-start 的状态失效语义必须与 `AbstractBaseSandbox` 一致（见下条 probe 变更）。
8. Docker 文档必须写明：provider 侧无 idle timeout，调用方要显式 delete 或自建清理策略。
9. AgentRun 额外：确定性 id 复用、NAS/OSS workspace 与 retained 复用行为一致、保留 release 时关闭本地 MCP。

针对 PR 额外要看的三个点（从 main 代码推出来的坑）：

- `SandboxFilesystemSpec.releasePolicy(...)` 返回基类；E2B 已加 fluent override。`DockerFilesystemSpec` / `KubernetesFilesystemSpec` / `AgentRunFilesystemSpec` 也需要各自 override，否则链式调用编译不过（`DockerFilesystemSpec` 在 harness 的 `impl/docker`，不在 extensions）。
- `AbstractBaseSandbox.probeWorkspaceRootForPreservedResume()` 这轮被收紧：只有 exit 0/1 有语义，其它（超时、137、126/127、网络错误）**直接让 start 失败**，不再"当作 workspace 丢失然后从 snapshot 重建"。K8s/Docker 的 exec 包装层必须把"目录不存在"规整成 exit 1，并且确认 10s `PROBE_TIMEOUT_SECONDS` 在冷启动/高负载下足够，否则会从"重建 workspace"退化成"整次调用失败"。
- `cleanupAfterStartFailure()` 目前**只在 RETAIN 分支被调用**（middleware → `SandboxManager.discard`），DELETE 路径仍然走 `release()` → stop + shutdown。PR 里如果有"DELETE 也算 failed-start 清理"的假设，是错的。

E2B 那轮 review 已经提过、不必重复的点：`isRunning()` 是本地句柄语义而非远端存活；`delete()` 对非自有实例是 no-op（已在 javadoc 说明）；`RETAIN + externalSandboxState` 无 isolation key 时不落库（已用文档+示例兜住，只差一条 `log.warn`）；probe 失败保留 ready 元数据已被收窄到"只读阶段"。

## 三、E2B 现状排查（PR #3413 已合并，main 上验证）

### P1｜RETAIN 在 skills-cache 投影收窄时被静默降级成 DELETE

`agentscope-harness/src/main/java/io/agentscope/harness/agent/middleware/SandboxLifecycleMiddleware.java:365-377`

`narrowSkillsCacheProjection(...)` 为每次调用派生一份 `SandboxContext` 副本，builder 里复制了 client / clientOptions / workspaceSpec / snapshotSpec / externalSandbox / externalSandboxState / isolationScope，**唯独漏了 `releasePolicy`**，于是副本回落到 `SandboxContext.Builder` 的默认值 `DELETE`。

后果链：
- `acquire()` 拿到的 `releasePolicy == DELETE` → 跳过 `supportsRetention` 与 isolation-key 校验 → `SandboxAcquireResult` 携带 DELETE → `release()` 走 stop + **shutdown**；
- 也就是"配置了 RETAIN、又开了 skills-cache 投影收窄"的部署，沙箱每次调用结束都被真正销毁，保留能力完全失效，而且日志里没有任何异常（`release()` 里 DELETE 是正常分支）。
- 触发条件恰好是最需要 RETAIN 的场景：多租户 + 授权收窄 + 长会话。

修复：builder 补 `.releasePolicy(original.getReleasePolicy())`；补一条测试：projection-aware callback 返回 cache roots + spec 为 RETAIN，断言 `SandboxAcquireResult.getReleasePolicy() == RETAIN` 且 release 后远端实例仍存活。

### P3｜DELETE 路径下 snapshot 替换失败会漏掉一个新实例

`agentscope-extensions/.../e2b/E2bSandbox.java:531-542`

`restoreSandboxFromSnapshotTemplate` 在新实例已创建、旧实例 kill 失败时，把新 id 记到 `sandboxCreatedDuringStart` 然后抛异常。但消费这个字段的 `cleanupAfterStartFailure()` 只在 RETAIN 分支被调用；DELETE 路径是 `release()` → `shutdown()`，而 `shutdown()` 只看 `e2bState.getSandboxId()`——此时仍是**旧 id**（`applySandboxFields` 还没执行）。结果：旧实例被杀掉，新建的 replacement 无人回收，挂到 provider 到期。

该分支要求 oldId 非空且与 replacement 不同，属于"resume 到活实例 + 原生 snapshot 需要替换"的退化路径，触发概率低，但后果是计费泄漏。修法：DELETE 时也调 `discard()`（即失败清理不该和 release policy 绑定），或在 throw 前把 replacement 也 kill 掉。

### P3｜`cleanupAfterStartFailure()` 事实上是"RETAIN 专用接口"

`Sandbox.java:68`（默认 `shutdown()`）、`SandboxManager.java:304`、`SandboxLifecycleMiddleware.java:241`

契约注释写的是通用的"failed start 清理"，实际只有 RETAIN 分支会调用 `discard()`。对即将实现的 Docker/K8s/AgentRun 而言：DELETE 路径下的失败清理仍然依赖 `shutdown()`，与 issue 里"override cleanupAfterStartFailure 保证只删本次分配"的验收措辞对不上。建议要么把 discard 提到 policy 判断之前（DELETE 也可用），要么在接口 javadoc 里写明"仅 RETAIN 路径调用"。

### P4｜文档层面的两个小口子（不阻塞）

- `E2bSandbox.shutdown()` 现在无条件清 `workspaceRootReady` / `projectionHash`，即使 id 为空（什么都没杀）。行为上是对的（下次会重新 hydrate），但 `E2bSandboxClient#delete` 的"safe to retry after expiry"说法要保证调用方知道这会丢 ready 标记。
- `onRetained()` 里的 `cleanupSnapshots()` 在保留实例运行期间必然被 provider 拒绝（模板被锁），所以 `snapshotRetention` 在 RETAIN 下只能"尽力而为"。文档已写"best effort"，但没写"长期 RETAIN 会话中 snapshot 数量不会收敛"，运维容易误解成本。

## 三-B、归因（对比 PR 合入前 main `2d208c57` vs 合入后 `0f51610`）

已取合入前版本逐文件 diff，结论分三类：

**A. 确实是今天这个 PR 引入的**

| 项 | 证据 |
|---|---|
| `releasePolicy` 在投影收窄副本里丢失 | 合入前 middleware 根本没有 releasePolicy（字段不存在），PR 新增字段但没更新这个 copy 点 → 新能力在该路径静默失效 |
| probe 非 0/1 直接失败（core，所有后端） | `AbstractBaseSandbox`：`return result.ok()` → 0/1 判定 + `throw probeFailure(...)`，`catch` 里从 "assuming lost，返回 false" 改为抛异常。合入前任何 probe 失败都会退化成 Branch B "从 snapshot 重建"，现在是整次 start 失败——**这条不只影响 E2B，Docker/K8s/AgentRun 全部受影响，且不需要它们开启 RETAIN** |
| probe 失败保留 ready 元数据 | 新增 `workspaceProbeFailed` + `isSandboxAllocationCreatedDuringStart()` 分支 |
| `delete()` 从 no-op 变成真删 | `E2bSandboxClient#delete` 原本是空方法（只清元数据语义），现在委托 `shutdown()` 并向调用方抛 `SandboxRuntimeException` |
| `shutdown()` 无条件清 ready / projectionHash | 原来只在 kill 成功后执行；现在即使 id 为空也清，DELETE 路径下每次 release 都会把 ready 抹掉（下次走 Branch C/D，更安全但多一次全量 spec apply） |
| 替换失败由 "debug 续跑" 变成 "抛异常" | 见 P3，失败语义变化本身是 PR 引入 |
| `isRunning()` 增加 `sandboxId != null` | 修正（合入前 shutdown 后 running 仍为 true，语义是错的） |

**B. 不是新引入，但 PR 改变了归属**

- snapshot 替换失败的那个泄漏：合入前是 "kill 旧失败 → debug 日志 → 继续用新实例"，漏的是**旧实例**；合入后变成 "抛异常、状态留在旧 id"，DELETE 路径下漏的是**新实例**。也就是漏一个的行为一直存在，PR 换了个对象，并且把"新实例会被 middleware discard"的注释只做成了 RETAIN 分支。

**C. 完全既有**

- `E2bPlatformHttp.cleanupSnapshots` 失败项 `kept.add(0, old)` 会把顺序反转（只影响重试顺序，E2B 锁是按模板而非顺序）。
- 每次 release 仍完整做一次 workspace persist（RETAIN 不省这笔成本，见下）。
- 孤儿实例无对账（review 里已讨论并写进文档）。

## 三-C、追加发现（这次新查的）

### P2｜probe 失败从"降级重建"变成"调用直接失败"，可用性退化

`AbstractBaseSandbox.start()` + `probeWorkspaceRootForPreservedResume()`（PR 引入）

以前 probe 超时/异常 → 当作 workspace 丢失 → 走 Branch B 从 snapshot 重建，调用继续；现在 → `WorkspaceStartException`，调用失败，而且因为 ready 标记被保留，**下一次调用还会再 probe 再失败**，没有降级路径。对 Docker/K8s（exec 进容器/pod 偶发慢或不可用，10s 固定超时）尤其明显：集群抖动会直接变成 agent 调用 500，而不是"重建一次工作区"。建议给 `PROBE_TIMEOUT_SECONDS` 一个可配置 override，并明确"probe 失败是否可降级"的开关；PR1/PR2 review 时要确认他们接受这个语义。

### P2｜RETAIN 在同 key 并发下没有 fail-fast

`SandboxManager.acquire` 只校验"有没有 isolation key"，不校验"有没有真正的 execution guard"。默认 `SandboxExecutionGuard.noop()` 下，两个同 session 的并发调用会 resume 到**同一个活容器**：一个调用 `stop()` 做 workspace persist 时另一个还在写 → 快照截到中间态；`applyWorkspaceSpec(spec, true)` 刷新 ephemeral entries 也可能删掉另一个调用正在用的文件。DELETE 时代每次调用都是独立实例，这个风险面是 RETAIN 新带来的。文档已经写了"必须配 guard"，但代码不拦、日志也不提示。建议 `RETAIN + noop guard` 至少 `log.warn`（识别 noop 很容易：默认实例是单例）。

### P3｜RETAIN 的净收益可能为负（价值判断，不是缺陷）

`release()` 在 RETAIN 下仍然先 `stop()`，即每次调用照样做一次完整 workspace persist（NATIVE_SNAPSHOT 模式就是一次 `createSandboxSnapshot`）。省下的只有一次 sandbox create（maintainer 在 issue 里说这是百毫秒级），换来的是整个 idle 期间持续计费 + `sandboxTimeoutSeconds` 兜底 + 进程崩溃就成孤儿的风险。E2B 上这个账要算清楚；如果目标是"不要每次对话都拉沙箱"，#2564（纯聊天 turn 不建沙箱）的收益比 RETAIN 更直接。

## 三-D、对两份外部分析（DeerFlow / AgentScope Python）的核对与判断

**事实核对：两份描述基本属实，我逐条看了源码。**

- AgentScope Python `src/agentscope/workspace/_e2b/_e2b_workspace.py`：`close()` 走 `sandbox.pause()`（不是 kill）；`initialize()` 先按 `metadata.workspace_id` 做 `AsyncSandbox.list` 找已有实例，找到就 `connect`（E2B 自动 resume），找不到才 `create` 并把 workspace_id 写进 metadata；`_wait_until_running()` 轮询 `is_running()`；多实例时按 `started_at` 取最新 + `logger.warning`，多余实例**不做自动清理**；另有 `maintain_command_lease` / `_lease_lost` 之类的命令租约。
- DeerFlow `community/e2b_sandbox/e2b_sandbox_provider.py`：`_acquire_internal` = 进程内复用 → warm pool 回收 → 远端发现 → create；`_release_internal` 把 active slot 变成 transitioning slot，VM 进 warm pool 或销毁；有 `_reserved_slots` / `_transitioning_slots` / `_eviction_tombstones` / ownership lease。描述准确。

**认同的三点**

1. 问题本质是生命周期所有权，不是三处独立补丁。
2. "创建成功即登记所有权"，不以 state 更新成功为前提。
3. `cleanupAfterStartFailure` 默认值必须改成 no-op；`discard` 不该由 policy 决定是否执行。

**不同意的两点**

1. **「Create → Health check → Switch → Cleanup」不是第一阶段该做的事。**`release()/shutdown()` 只认 `state.getSandboxId()`：把 current 先切成 Y 之后，DELETE 收尾只会杀 Y，旧 X 变成"retiring"——没有重新扫描/重试机制的话，retiring 只是记了个名字，泄漏从 Y 搬到 X。要让它成立需要 state 新字段 + serde 兼容 + 启动重试或后台对账，属于第二阶段。
2. **DeerFlow 那套是为"池化 + 容量配额 + 多进程竞争"设计的**（reserved/transitioning 是为了容量统计准确），本仓库没有池、没有配额、没有 reconciler。直接搬会得到"记了账但没人对账"的半成品。

**我的判断：两条互斥路线，选一条，别都做**

- **回滚路线（第一阶段，推荐）**：不变量 = 同一时刻最多一个 SDK 自建活实例。任何失败都 kill 掉本次新建的，state 永远只有一个 id → 不需要 schema 变更、不需要 reconciler。覆盖 P1/P2/P3 的确定性部分。
- **记账路线（第二阶段，可选）**：retiring 集合 + 启动时重试 + E2B metadata 找回 + 后台对账。适合真要做池化/多租户容量管理时。

**顺带修正外部分析里一个不成立的状态**：它的表格写"状态切换成功、删除 X 失败 → Y 为当前实例，X 等待重试"。在现有代码里没有 retiring，X 只会被 `shutdown()` 忽略（DELETE 只杀 current），所以那一格实际是"X 泄漏"，不是"等待重试"。

**Python 版真正值得借的**：workspace_id 写进 E2B metadata + 下次 list 找回（对"进程崩了但实例还活着"是便宜补救）；`connect` 与 `create` 分离。**不值得照抄的**：它 close 用 pause 且不做快照，所以没有跨节点/跨过期恢复能力——能力比 Java 少，不是更强；多实例只 warn + 人工清理，正是 #3413 review 里 maintainer 留的 TODO。

## 四、建议动作

1. 等两个 PR 上来，用上面的关卡清单过；重点看 `cleanupAfterStartFailure` 是否真的 override + 有"预存在资源不删"的测试。
2. E2B 的 P1 值得单独提一个 PR/issue（一行修复 + 一条测试），它会直接影响 RETAIN 的可用性判断，也会影响我们给 PR1/PR2 的 review 口径（他们同样走这条 middleware 路径，同样会被降级）。
3. P3 的两个可以先记录下来，等有人碰 E2B 失败清理时一起改，不必单独开 PR。
