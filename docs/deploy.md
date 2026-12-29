# GitHub → Render 验收

## 本地门槛

1. `docker compose up --build -d --wait`，检查 `/healthz`、`/readyz`。
2. 加载本地 `.env`，设置 `TEST_DATABASE_URL="$DATABASE_URL"` 和 `TEST_REDIS_URL="$REDIS_URL"`；执行 `go vet ./...`、`go test -race -count=1 ./...`。测试只建临时 PostgreSQL 模式，不清空应用数据。
3. 用装有 Playwright 的独立 Python 测试环境执行 `python -m playwright install chromium` 和 `python scripts/browser_acceptance.py`。这是浏览器测试，不是应用依赖。GitHub CI 也会用临时 Compose 栈自动执行同一套用例。
4. 在独立 PostgreSQL 数据库用 [JobLens 联调脚本](joblens-integration.md) 重跑业务核验，默认只用模拟模型。

## 免费云端验收

在 Render 新建 Blueprint 时使用默认配置路径 `render.yaml`。它只创建免费的网关实例；PostgreSQL 和 Redis 仍是专用的独立实例，不复用 JobLens 资源。建议 Neon + Upstash。首次部署使用最新通过 CI 的提交。关闭 Blueprint 自动同步和服务自动部署，应用配置只手动更新。

免费实例空闲后会休眠，不支持挂盘。由于网关启动需要独占 PostgreSQL 锁，不能在旧实例运行时直接滚动更新；安排短暂维护窗口，先停止旧实例，再部署新版本。验收阶段如需验证恢复，不要把会拉起并行实例的“重启”按钮当作先停后启；也可以等待实例自然休眠后访问，并确认日志出现新进程及旧会话余额保留。不要用持续探活阻止免费实例休眠。

## 云端门槛

1. 在 GitHub 确认本次提交的 CI 全绿。首次创建 Render Blueprint 前确认；之后也只晋级验证通过的提交。
2. 准备独立的 PostgreSQL 与 Redis，不能接本地库或 JobLens 业务库。可选 Neon PostgreSQL 的**直连**连接串（保留 TLS；不用事务池）和 Upstash Redis 的**原生 TCP/TLS** 连接串（不用 REST API）。连接串仅填写到 Render 密钥配置，不提交至 GitHub，不写入报告。
3. 如果需要常驻，审核费用后将 Blueprint 路径设为 `deploy/render.starter.yaml`。网关以 PostgreSQL 会话锁保证单实例恢复；Render 使用带盘单实例、先停旧再启新，会有短暂中断。盘不保存数据库，只约束部署方式。保持三个初始化密钥不变，确认 `UPSTREAM_MODE=mock` 且不配置外部模拟或真实上游。
4. 先验证 `/healthz`、`/readyz`，再以 `python scripts/browser_acceptance.py --url <验收地址>` 验证公开模拟站。重启单实例并检查就绪及旧会话余额。外部依赖与浏览器验证通过后，才公布链接。
5. 回滚时部署上一个有效提交，连接串和密钥不变，不把数据指回其他业务库，也不执行降级迁移。

参考：[Render Blueprint 规范](https://render.com/docs/blueprint-spec)、[持久磁盘与部署切换](https://render.com/docs/disks)。

免费实例限制见 [Render 免费部署说明](https://render.com/docs/free)。

## 首次云端验收

- Render 免费实例，Oregon；使用独立的 Neon PostgreSQL 直连和 Upstash Redis TCP/TLS，两者均不复用 JobLens 资源。
- 已部署提交 [4778a6e](https://github.com/peewee92/tiny-llm-gateway/commit/4778a6e874094dd2ef5c87978e9020907fd44bcc) 的 [GitHub CI](https://github.com/peewee92/tiny-llm-gateway/actions/runs/51402452586) 全绿。Render 蓝图自动同步和服务自动部署均关闭。
- 健康与就绪检查均返回 200。公网 Chromium 测试覆盖桌面和窄屏、访客隔离、内容拦截、主备切换、限流、日额度降级、分页及取消退款。
- 手动停止再恢复后，新进程通过就绪检查，同一会话仍有 99 分，流水仍为预扣 5 分和结算返还 4 分，请求记录仍为一条。恢复后重复通过公网浏览器测试。所有请求使用模拟上游。

## 新开关默认值与回滚注意事项

- **保持默认关闭**：`CHAT_QUEUE_CAPACITY=0`（浅队列关闭，仅在确认短耗时且列入 `CHAT_QUEUE_ALLOWED_KEY_IDS` 的长期非流式密钥上按需启用）与 `CIRCUIT_BREAKER_ENABLED=false`（单进程内存态熔断，开启前先观察压测指标）。
- **保持默认开启**：`UPSTREAM_KEEP_ALIVE=true`（`UPSTREAM_MAX_IDLE_CONNS=16`），进程退出时自动调用 `CloseIdleConnections()`。
- **代理与读并发**：云端未核实代理转发链前设置 `DEMO_ISSUE_IP_LIMIT_ENABLED=false`（保留 `DEMO_ISSUE_GLOBAL_RPM=20`）；`READ_MAX_INFLIGHT=4` / `SUMMARY_MAX_INFLIGHT=2` 属于应用层软限制，与 12 条共享数据库连接池并非硬预留，勿盲目调大至 `>= 12`。
- **回滚原则**：先关闭可选新开关（`CHAT_QUEUE_CAPACITY=0`、`CIRCUIT_BREAKER_ENABLED=false`），再按先停旧再启新切回上一已验证提交；**不执行会覆盖真实账本或删除流水的数据库降级**。若出现未决请求（`status_code IS NULL`），启动时由唯一实例 `Recover()` 收尾为 `503 execution_interrupted` 并退款，人工对账后再决定是否重试，禁止盲目重发。
