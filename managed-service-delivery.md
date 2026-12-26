# #4731 Managed Agent Service 跨副本接续 · Mac 验收交付稿

公开版移除了本机工作树和日志路径。代码基线是 `83ec11510`，验收夹具提交为 [`f8815dbda`](https://github.com/ningmao-hlyz/agentscope-java/commit/f8815dbdadb596d28899a168236a96af38979243)，没有修改生产代码。测试环境使用 PostgreSQL 16.16、RocketMQ 5.5.1 LiteTopic、打包后的 Agent Service、Gateway、Hands；模型和 Control Plane 资源查询使用测试替身，路由由本地代理切换。相同 RocketMQ 命名空间内要串行跑，独立 PostgreSQL schema 不代表 MQ 消费组独立。

| 场景 | 验收方式及结果 |
| --- | --- |
| 副本归属 | B 已运行时强杀 A，A 不重启。模拟模型记录进程凭据，证明 B 确实作了后两次模型调用。 |
| Durable 工作区 | A 用 `memory_save` 写 `MEMORY.md`，B 用 `memory_get` 读回随机标记。所有 JVM 退出后，PostgreSQL 仍有对应文件历史版本。 |
| SSE 与工具 | 客户端在同一 Gateway 地址从 A 的序号 53 继续，在 B 从 54 连续收到 95（成功终态）。默认 Hands 不重启；替换模式先等旧进程退出、确认结果未接收再放行。两种模式都只执行一次工具，按 execution ID 核对结果一次接收、一次应用、原 Run 一次成功。 |
| 回执和权限 | 审批待处理及 Run 成功后重试相同提交，回执一致。非所有者读取原会话返回 403；没有覆盖普通文件的跨用户隔离。 |
| 测试失败清理 | B 首帧之后、放行工具之前注入异常：保留原异常，不创建放行文件，工具以 `CANCELLED` 退出，确认 shell 不再存活。 |
| 活跃租约 | A 先成功提交随机标记答复，再在第二次模型调用未返回、仍持未过期租约时被强杀。B 取得新 owner，epoch 从 2 升到 3；B 模型输入含 A 已提交答复，原 Run 成功。参见[探针](probe-live-lease.py)与[实测日志](process-live-lease-history.log)。原轮实测约 26.242 秒，新跑的可移植版本约 28.396 秒；两轮不是延迟承诺。 |

**复验范围。** 两种 Hands 模式下 Go、Python、DSH 客户端检查均通过，之前的 110 项定向 Java 测试也通过。活跃租约探针与等待工具回归是独立的两个场景；进程退出后，数据库回读确认原 Run 只有一次 `turn.succeeded`。日志公开版只遮掉首行 `RUN_DIRECTORY` 的本机临时路径，保留进程号、Run、租约 owner、epoch 和实测时间供交叉核验。

## 普通文件缺口

- Managed 在 [`AgentScopeHarness.java`](https://github.com/ningmao-hlyz/agentscope-java/blob/f8815dbdadb596d28899a168236a96af38979243/agentscope-examples/managed-agents/agent-service/src/main/java/io/ma/managed/server/agentservice/execution/agentscope/AgentScopeHarness.java#L178-L213) 关闭 Harness 内建文件工具，同时把 `RemoteFilesystem(binding.workspace(), …)` 交给 Harness；`MEMORY.md` 测到的是这条 Durable 工作区路径。
- Managed 在 [`ManagedDefinitions.java`](https://github.com/ningmao-hlyz/agentscope-java/blob/f8815dbdadb596d28899a168236a96af38979243/agentscope-examples/managed-agents/agent-service/src/main/java/io/ma/managed/server/agentservice/platform/ManagedDefinitions.java#L93-L136) 注册的 `read_file` / `write_file` 分别是 Hands 沙箱的下载、上传操作，参数和返回值按沙箱文件定义。用它们操作 `notes/a.md` 测的是沙箱，不能证明普通 Durable 工作区文件接续。
- 下一步先用测试专用入口经真实的 `Binding.workspace()` 验证普通文件跨副本读写，并核对会话归属。若最终要求模型在生产接口上直接操作普通工作区，再定义独立、有权限约束的入口；先保留现有 Hands 文件工具契约。本证据未认定 Durable 普通文件存储有缺陷。

## 尚未完成

普通文件和已完成对话一起接续、另一用户文件隔离、真实部署自动摘流和同址重连；真实路由验收需要指定目标测试环境和稳定入口。现有测试分支作为验收基线，不单独开测试 PR。上游 [#4731](https://github.com/agentscope-ai/agentscope-java/issues/4731) 未编辑；[README 中有英文范围草稿](README.md#upstream-issue-scope-draft)。
