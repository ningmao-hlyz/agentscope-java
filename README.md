# #4731 · Managed Service + Durable handoff

本分支保存验收与接力资料。代码基线是 [`test/4731-service-replica-failover` at `f8815dbda`](https://github.com/ningmao-hlyz/agentscope-java/tree/f8815dbdadb596d28899a168236a96af38979243)。目前没有为测试单开 PR。

[Mac 验收交付稿](managed-service-delivery.md) · [活跃租约探针](probe-live-lease.py) · [保存已提交历史后的活跃租约实测日志](process-live-lease-history.log)

| 功能 | 当前证据 | 后续 |
| --- | --- | --- |
| 独立 Harness 无挂载接续 | 上游 [#4732](https://github.com/agentscope-ai/agentscope-java/pull/4732) 的范围是普通文件和已提交对话。 | 在独立 PR 中收尾；不承担 Managed 运行中接管。 |
| Managed Service + Durable | PostgreSQL 与 RocketMQ 下，A 在等待外部工具时被强杀，B 读回 `MEMORY.md`、续上 SSE 并完成同一 Run；工具只执行一次，结果只接收、应用一次。另一个用户读会话被拒绝。独立探针验证了 A 持有活跃租约时的接管。 | 验收普通工作区文件与已完成对话一起接续、跨用户文件隔离、实际部署路由切换。复现到生产缺口时，将修复与对应回归一起交付，不另开测试 PR。 |

## 重跑活跃租约探针

签出上述代码基线，并照该版本的 [Durable platform process test README](https://github.com/ningmao-hlyz/agentscope-java/blob/f8815dbdadb596d28899a168236a96af38979243/agentscope-examples/managed-agents/tests/durable-platform/README.md) 构建 JAR、安装依赖、启动独立 PostgreSQL 和支持 LiteTopic 的 RocketMQ 5 Proxy。用普通用户运行，确保 `/workspace` 未挂载。分两个目录签出，例如：

```sh
git clone --branch test/4731-service-replica-failover https://github.com/ningmao-hlyz/agentscope-java.git agentscope-java-source
git -C agentscope-java-source switch --detach f8815dbdadb596d28899a168236a96af38979243
git clone --branch handoff-4731-service-durable --single-branch https://github.com/ningmao-hlyz/agentscope-java.git agentscope-java-handoff
```

构建完成并准备好本地后端后，从这两个目录的父目录运行（下方 DSN、地址按本机设置替换）：

```sh
DURABLE_TEST_PG_DSN='host=127.0.0.1 port=5432 dbname=postgres user=postgres password=test' \
DURABLE_TEST_MQ_ENDPOINT=127.0.0.1:8081 \
python3 agentscope-java-handoff/probe-live-lease.py \
  agentscope-java-source/agentscope-examples/managed-agents/tests/durable-platform/run.py
```

探针复用该版本测试夹具的启动代码，并读取 PostgreSQL 中的 Durable 租约记录。A 提交一轮带随机标记的答复，随后在持未过期租约、模型尚未回复时被强杀。B 必须以更新的租约 epoch 推进同一个 Run，模型输入须包含 A 已提交的答复，事件历史只能有一次成功终态。探针使用模拟模型和本地代理切换；它不证明真实部署的自动摘流。与其他夹具共享 RocketMQ 命名空间时需串行运行。

## 给接力者

1. 先复用现有 Managed 测试夹具和真实 Durable 工作区绑定，验证 A 写普通 Harness 工作区文件（例如 `notes/a.md`）后 B 能否读回。若还要求模型对普通工作区提供读写能力，先明确入口及权限契约：Managed 现有模型工具 `read_file` / `write_file` 属于 Hands 沙箱。再验证整体接续及第二个用户的文件隔离。`MEMORY.md`、上传资源和 Hands 沙箱文件不能替代普通工作区验收。
2. 保留等待工具与活跃租约两种故障点。检查 SSE 游标连续、已提交工具结果不被重复应用、原 Run 仅有一个终态。未完成的模型调用可重试；本次不承诺任意外部副作用都恰好一次。
3. 在目标环境用实际 Gateway / Service 路由复验切换；如用 Kubernetes，验证摘流与同址重连。在哪一层实测失败就修哪一层，继续复用 Durable 的 journal、文件版本、租约与回执。只有确认需要统一公开接口，才单独讨论 `remoteOnly()` 装配。

## Upstream issue scope draft

For [#4731](https://github.com/agentscope-ai/agentscope-java/issues/4731): standalone Harness (#4732) covers ordinary workspace files and committed conversation state. Managed Agent Service also needs end-to-end coverage for taking over the same in-flight Turn on an already-running replica, using Durable's existing journal, workspace versions, leases, and execution receipts. Verify ordinary-file visibility and user isolation, session continuation, and SSE cursor replay through the deployment's actual route. Keep any implementation fixes scoped to the failing layer.
