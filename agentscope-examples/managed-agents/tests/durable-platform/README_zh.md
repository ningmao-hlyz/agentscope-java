# Durable 平台独立进程测试

在仓库根目录用 `mvn -B -T1C -Pmanaged-agents -pl :managed-agents-agent-service,:managed-agents-tool-worker -am package` 打包测试服务。
安装 `psycopg[binary]` 和 `agentscope-examples/managed-agents/control-plane/sdk/python` 中的 SDK。
在 `agentscope-examples/managed-agents/control-plane/sdk/dsh` 中运行 `npm ci` 和 `npm run build`。
使用独立测试 PostgreSQL 和支持 LiteTopic 的 RocketMQ 5 gRPC Proxy。
用 `MANAGED_DURABLE_MQ_NAMESPACE=managed-local` 运行 `agentscope-examples/managed-agents/deploy/managed-mq-init.sh` 初始化命名空间。
测试进程的 `DURABLE_TEST_MQ_NAMESPACE` 应与初始化的命名空间一致。并行运行夹具时为每个夹具分配独立的 MQ 命名空间。
在仓库根目录运行以下命令。

```sh
export DURABLE_TEST_PG_DSN='host=localhost port=5432 dbname=postgres user=postgres password=test'
export DURABLE_TEST_MQ_ENDPOINT='localhost:8081'
python3 agentscope-examples/managed-agents/tests/durable-platform/run.py
```

测试创建独立 schema，启动三个打包后的 JVM 和本地模型/资源服务。在派发后终止 Brain，
工具执行后重启 Hands，再重启 Brain；断言工具副作用仅一次、主模型调用两次、Run 成功结束，
并验证事件游标回放。测试直接读取已完成构建的 JAR，运行期间不要重新构建。日志与 schema 保留供检查，finally 会停止全部测试 JVM。
不使用真实模型或云 Sandbox 凭证。

同时验证文件、产物、预算、restore/fork、Go/Python/DSH 客户端、归档/激活与取消后的物理清理。
排队 Run 取消后立即终态，不需要启动 Brain；活动任务仍须结清后才能清理。
非法初始游标必须返回 HTTP 400/INVALID；各 SDK 另有流中游标过期后要求读取新快照的回归测试。

## 工作区文件跨副本回归

在仓库根目录运行。沿用上方隔离的 PostgreSQL 和已初始化的 RocketMQ 命名空间。
此场景需要 Python 的 `psycopg` 以及已打包的 Agent Service 和 Tool Worker JAR。

```sh
python3 agentscope-examples/managed-agents/tests/durable-platform/run.py --workspace-files
```

本地模型端通过 `workspace_write_file` 让 A 写入 `notes/a.md`。另一个会话在 A 上等待写入审批。B 就绪后夹具终止 A。B 读回同一条待办并批准写入。B 在首个会话通过 `workspace_read_file` 读回随机内容和不透明版本。

每轮只核对本轮工具调用 ID 对应的返回。场景覆盖会话隔离、只读和只写 Agent、版本冲突和 PostgreSQL 文件历史。

原 Hands 工具在同名沙箱路径上写入和读回随机二进制数据。末行 JSON 含两个进程的 PID、数据库 schema、会话 ID 及 Run ID。
