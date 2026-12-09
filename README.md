> 本分支只存放交接文档，不含任何代码。代码分别在 `wip/workspace-index` 与 `wip/sandbox-lifecycle` 两条分支上。

## 0. 文档与代码分支对应

| 文档 | 对应分支 | 用途 |
|---|---|---|
| `README.md`（本文件） | 两条分支通用 | 环境、构建命令、协作规则、风险 |
| `workspace-index/STATE.md` | `wip/workspace-index` | 该需求的状态、剩余工作、关键文件 |
| `workspace-index/refs/issue-workspace-index.md` | `wip/workspace-index` | 早期 issue 草稿（背景） |
| `workspace-index/refs/issue-workspace-index-v2.md` | `wip/workspace-index` | 当前 issue 草稿（实测数据与 proposal） |
| `sandbox-lifecycle/STATE.md` | `wip/sandbox-lifecycle` | 该需求的状态、剩余工作、关键文件 |
| `sandbox-lifecycle/refs/sandbox-lifecycle-contract.md` | `wip/sandbox-lifecycle` | 生命周期契约与 5 条待拍板问题 |
| `sandbox-lifecycle/refs/sandbox-lifecycle-redesign.md` | `wip/sandbox-lifecycle` | 跨框架设计比较 |
| `sandbox-lifecycle/refs/agentscope-4641-review-brief.md` | `wip/sandbox-lifecycle` | #4641 审查背景 |
| `sandbox-lifecycle/refs/sandbox-review-round2.md` | `wip/sandbox-lifecycle` | 第二轮 review 记录 |

两条代码分支上也各带一份同样的 `handoff/` 目录，便于 checkout 后直接阅读；本分支是独立的文档视图。

# AgentScope-Java Fork 工作交接

最后更新：2026-12-10

## 1. 交接目的

本目录用于把两条未完成的需求从当前机器交接给另一台机器上的智能体继续开发。两条需求都已经在 fork `ningmao-hlyz/agentscope-java` 上准备了独立分支。分支 B 在本机已通过编译与 75 个定向单测，分支 A 已在本机通过编译、未跑测试；两条都还没有提 issue、没有提 PR、没有改动上游仓库。

接手方的任务是：clone fork，检出对应分支，按各自目录下的 `STATE.md` 继续实现、补测试、收尾文档。两条需求互不依赖，分别位于两条分支，禁止合并成一条分支，也不要把一条分支的改动带到另一条。

## 2. 两条独立分支

| 项 | 分支 A | 分支 B |
|---|---|---|
| 分支名 | `wip/workspace-index` | `wip/sandbox-lifecycle` |
| 需求 | 远程存储列举改为按 key 前缀读取，删除 per-node `WorkspaceIndex` | 沙箱 lifecycle 重设计：durability、分配证据、安全删除与恢复 |
| 基线 | 上游 `d5d5cea75`（2026-12-08，`feat(model): cover recent model families in context window table (#4687)`） | 上游 `8b753d728`（2026-12-07，`docs(blog): publish AgentScope Durable Super-agent article (#4667)`） |
| 本机提交 | `45a5d2dfd` → `28ffe20d1` → `7597908b5` → `11b6f5edf` | `618f5451c`（单提交快照，48 文件，+1841/−458） |
| 本机检出目录 | `D:\tmp\asm-index` | `D:\tmp\asm-handoff` |
| 状态 | 主体实现完成；未 rebase、未补真实后端集成测试、文档未收尾 | WIP 快照；核心契约部分落地，RETAIN 只在 E2B 可用，rebase 有已知冲突 |
| 文档 | `workspace-index/STATE.md` | `sandbox-lifecycle/STATE.md` |

分支 A 的四个提交原先是本地 `pr-a` / `pr-b` 两条分支上的工作，未提 PR，现按顺序整理成一条分支。

## 3. 获取代码

fork 地址：`https://github.com/ningmao-hlyz/agentscope-java`

建议分别 clone 两次，避免两个工作树共享 `target/` 和本地配置：

```powershell
git clone -b wip/workspace-index https://github.com/ningmao-hlyz/agentscope-java.git asm-index
git clone -b wip/sandbox-lifecycle https://github.com/ningmao-hlyz/agentscope-java.git asm-handoff
```

如果 fork 上分支已更新而本地目录不是新 clone：

```powershell
git fetch origin
git switch wip/workspace-index
git pull --ff-only
```

只在 fork 分支上工作。需要追上游时只添加只读远程用于 rebase，不要向 `agentscope-ai/agentscope-java` 推送：

```powershell
git remote add upstream https://github.com/agentscope-ai/agentscope-java.git
git fetch upstream
```

## 4. 环境要求

- JDK 17：`C:\Users\Administrator\.jdks\corretto-17.0.15`
- Maven 3.9.9：`C:\Users\Administrator\apache-maven-3.9.9`
- 终端：PowerShell 7+

每次新开终端先设置环境：

```powershell
$env:JAVA_HOME = "C:\Users\Administrator\.jdks\corretto-17.0.15"
$env:Path = "$env:JAVA_HOME\bin;C:\Users\Administrator\apache-maven-3.9.9\bin;$env:Path"
mvn -v
```

实际踩过的坑：PowerShell 会把 `-D` 参数拆开或吞掉，所有 `-D` 参数必须加引号，例如 `"-DskipTests"`、`"-Dspotless.check.skip=true"`。不要写成裸 `-DskipTests`。

## 5. 构建与测试

通用编译命令（两个分支都适用，按模块替换 `-pl`）：

```powershell
mvn -B -pl agentscope-harness -am "-DskipTests" "-Dspotless.check.skip=true" compile
```

### 5.1 已验证结果（2026-12-10，sandbox-lifecycle 分支）

以下结果来自 `D:\tmp\asm-handoff`，可直接作为接手方的基线：

- `mvn -B -pl agentscope-harness -am "-DskipTests" "-Dspotless.check.skip=true" compile`：BUILD SUCCESS。
- `mvn -B -pl <agentrun,daytona,e2b,kubernetes,durable-sandbox> -am "-DskipTests" "-Dspotless.check.skip=true" compile`：BUILD SUCCESS。实际模块名为 `agentscope-extensions-sandbox-agentrun`、`agentscope-extensions-sandbox-daytona`、`agentscope-extensions-sandbox-e2b`、`agentscope-extensions-sandbox-kubernetes`、`agentscope-extensions-durable-sandbox`。
- harness 定向单测 75 个全部通过：`SandboxRetentionTest`（23）、`SandboxManagerIsolationTest`（19）、`AbstractBaseSandboxSnapshotCleanupTest`（21）、`SandboxLifecycleMiddlewareReleaseOrderTest`（12）。
- `wip/workspace-index` 分支：同样命令编译 `agentscope-harness` 及依赖模块，BUILD SUCCESS（2026-12-10）；该分支未跑任何测试。

未运行、不得当成已通过：

- 扩展模块测试（需要真实 K8s / E2B / Daytona / AgentRun 凭据）。
- 全量 `mvn test`。
- `spotless:check`（编译时刻意跳过了 spotless 检查）。
- `wip/workspace-index` 分支没有测试结果，只验证过编译；补测试前不要声称该分支已验证。

### 5.2 提交前至少执行的检查

```powershell
mvn -B -pl agentscope-harness -am "-DskipTests" "-Dspotless.check.skip=true" compile
mvn -B -pl agentscope-harness -am "-Dtest=SandboxRetentionTest,SandboxManagerIsolationTest,AbstractBaseSandboxSnapshotCleanupTest,SandboxLifecycleMiddlewareReleaseOrderTest" "-Dsurefire.failIfNoSpecifiedTests=false" test
mvn -B spotless:apply
```

workspace-index 分支对应的定向测试类见 `workspace-index/STATE.md` 第 4 节。

## 6. 私有技能仓库

地址：`https://github.com/ningmao-hlyz/oss-contribution-playbook`（private）

使用方式：

```powershell
git clone https://github.com/ningmao-hlyz/oss-contribution-playbook.git
```

仓库内含 `SKILL.md` 与 `references/`。接手方应先读 `SKILL.md`，按其中流程做源码级复现、问题定位、提交整理和 review 准备。当前阶段该流程只用于本地分支：可以整理 commit、补测试、写分析，不允许按仓库默认流程去提 issue 或 PR。

## 7. 硬性规则

1. 不提 issue、不提 PR、不评论上游仓库。
2. 不向 `agentscope-ai/agentscope-java` 推送任何内容；只允许操作 fork。
3. 两条需求保持两条分支，不做合并、不互相 cherry-pick。
4. 不做与当前需求无关的重构、格式化或依赖升级。
5. 任何公共 API 的增删改，必须在对应 `STATE.md` 的“公共 API 变更”一节登记，写清旧签名、新签名、兼容性和受影响模块。
6. 不编造测试结果。没跑过的测试写“未运行”，跑失败写失败用例名。
7. 文档只改 `docs/dev`；`docs/v1`、`docs/v2` 锁定已发布版本，不要改动。

## 8. 已知风险

### 8.1 sandbox-lifecycle rebase 冲突

基线 `8b753d728` 之后，上游合入了 #4666（AgentRun RETAIN 改造）。rebase 到最新 `upstream/main` 时，`AgentRunSandbox.java` 与 `AgentRunSandboxClient.java` 会冲突，必须人工合并：两边的 `supportsRetention`、`cleanupAfterStartFailure`、确定性 sandbox id 复用、NAS 判定逻辑会重叠。不要用 `-X theirs` / `-X ours` 整体取舍。

### 8.2 workspace-index 是破坏性 API 变更

删除 `WorkspaceIndex` 会移除 `RemoteFilesystem.withIndex(...)`、`RemoteFilesystemSpec.workspaceIndex(...)` 和 public 类 `WorkspaceIndex`。这是该需求有意为之，但评审时必须单独说明；不能把它藏进性能提交里。

### 8.3 sandbox-lifecycle 的 RETAIN 覆盖不完整

当前只有 E2B 的 `supportsRetention()` 返回 true。Docker、Kubernetes、AgentRun、Daytona、Local 仍走默认 false，配置 `RETAIN` 会在 `SandboxManager.acquire` 直接抛 `SandboxConfigurationException`。这与 #4641 的目标（把 RETAIN 铺到 Docker/K8s/AgentRun）仍有明显差距，接手前先确认范围。

### 8.4 未验证项

两个分支都没有跑全量测试和 spotless；sandbox 扩展模块没有真实凭据下的测试；workspace-index 没有真实 Redis/MySQL/OSS/COS 环境下的集成测试记录。以上都属于接手方要先补的证据。

## 9. 文档索引

- `workspace-index/STATE.md`：分支 A 的需求、四个提交的拆解、后端实现、验证状态、剩余工作、关键文件。
- `workspace-index/refs/issue-workspace-index-v2.md`：当前 issue 草稿，含实测数据与 proposal。
- `workspace-index/refs/issue-workspace-index.md`：早期草稿，保留背景与相关 issue 关系。
- `sandbox-lifecycle/STATE.md`：分支 B 的契约落地情况、逐后端改动、设计决策、风险与下一步。
- `sandbox-lifecycle/refs/sandbox-lifecycle-contract.md`：5 条不变量、R1/R2、C1-C5 契约增量、5 条待拍板问题。
- `sandbox-lifecycle/refs/sandbox-lifecycle-redesign.md`：跨框架生命周期模型比较与三层上提方案。
- `sandbox-lifecycle/refs/agentscope-4641-review-brief.md`：issue #4641 背景、两个待评审 PR 的检查清单、E2B 现状排查。
- `sandbox-lifecycle/refs/sandbox-review-round2.md`：第二轮 review 的 Q4/Q5、反向核查结果与结论。

## 10. 交接检查清单

接手方开工前依次确认：

- [ ] 能 clone fork 并检出目标分支。
- [ ] `mvn -v` 显示 Java 17 与 Maven 3.9.9。
- [ ] 第 5 节编译命令通过。
- [ ] 已读对应 `STATE.md` 与 `refs/` 下的契约/issue 草稿。
- [ ] 已确认本次工作不涉及 issue、PR、上游推送。
- [ ] 已确认两条分支不合并。

完成后在同一目录更新 `STATE.md` 的验证状态和剩余工作，不要新建额外文档。
