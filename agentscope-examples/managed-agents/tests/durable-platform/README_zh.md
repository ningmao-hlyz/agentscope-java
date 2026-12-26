# Durable 平台独立进程测试

先在仓库根目录构建可执行 JAR：

```sh
mvn -B -ntp -T1C -Pmanaged-agents \
  -pl :managed-agents-agent-service,:managed-agents-tool-worker,:managed-agents-gateway -am package
```

使用普通用户运行，确保没有挂载 `/workspace`。Python 需要 `psycopg[binary]` 以及
`agentscope-examples/managed-agents/control-plane/sdk/python/pyproject.toml` 中声明的依赖。
使用独立的 PostgreSQL 和支持 LiteTopic 的 RocketMQ 5 Proxy。通过
`managed-agents/deploy/managed-mq-init.sh` 初始化消息拓扑，Broker 和测试脚本都使用
`MANAGED_DURABLE_MQ_NAMESPACE=managed-local`。同一命名空间下的测试共用消费组，请串行运行。
以下命令从 `agentscope-examples` 运行。

```sh
DURABLE_TEST_PG_DSN='host=localhost port=5432 dbname=postgres user=postgres password=test' \
DURABLE_TEST_MQ_ENDPOINT='localhost:8081' python3 managed-agents/tests/durable-platform/run.py
```

测试创建独立 PostgreSQL schema，启动两个使用独立只读工作目录的 Agent Service JVM、
Gateway、Tool Worker 和本地模型/资源服务。副本 A 向 Harness 工作区写入标记，派发经审批的工具；
工具产生一次副作用后等待测试强杀 A。此时 B 已运行，A 不会重启。测试保持 Gateway 和 Hands
运行，只切换它们的上游路由。客户端用从 A 收到的事件 ID 在同一个 Gateway 地址重连 SSE 后，
测试才放行工具。确认 B 读回标记、只应用一次工具结果，并通过 SSE 连续收到同一个 Run 的成功终态。
同时确认重复提交与审批返回相同回执，且其他用户无法读取该会话。设置
`DURABLE_TEST_RESTART_HANDS=1` 可额外验证新 Hands 恢复工具结果。测试等旧 Hands 退出，
确认结果尚未被接收后才放行工具。这里的强杀点是 Run 已释放执行租约、正在等待外部工具结果的时候。

先在 `control-plane/sdk/dsh` 运行 `npm run build`。测试直接读取已构建的 JAR，运行期间
不要重新构建。日志和 schema 会保留，测试 JVM 会在结束后停止。
放行工具前如果测试失败，会取消正在等待的本地工具并等待它退出。
不使用真实模型或云 Sandbox 凭证。

同时验证文件、产物、预算、restore/fork、Go/Python/DSH 客户端、归档/激活与取消后的物理清理。
排队 Run 取消后立即终态，不需要启动 Brain；活动任务仍须结清后才能清理。
非法初始游标必须返回 HTTP 400/INVALID；各 SDK 另有流中游标过期后要求读取新快照的回归测试。
