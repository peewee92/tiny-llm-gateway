# GitHub → Render 验收

## 本地门槛

1. `docker compose up --build -d --wait`，检查 `/healthz`、`/readyz`。
2. 加载本地 `.env`，设置 `TEST_DATABASE_URL="$DATABASE_URL"` 和 `TEST_REDIS_URL="$REDIS_URL"`；执行 `go vet ./...`、`go test -race -count=1 ./...`。测试只建临时 PostgreSQL 模式，不清空应用数据。
3. 用装有 Playwright 的独立 Python 测试环境执行 `python -m playwright install chromium` 和 `python scripts/browser_acceptance.py`。这是浏览器测试，不是应用依赖。
4. 在独立 PostgreSQL 数据库用 [JobLens 联调脚本](joblens-integration.md) 重跑业务核验，默认只用模拟模型。

## 云端门槛

1. 在 GitHub 确认本次提交的 CI 全绿。首次创建 Render Blueprint 前确认；之后也只晋级验证通过的提交。
2. 准备独立的 PostgreSQL 与 Redis，不能接本地库或 JobLens 业务库。可选 Neon PostgreSQL 的**直连**连接串（保留 TLS；不用事务池）和 Upstash Redis 的**原生 TCP/TLS** 连接串（不用 REST API）。连接串仅填写到 Render 密钥配置，不提交至 GitHub，不写入报告。
3. 审核费用后用仓库的 `render.yaml`。网关以 PostgreSQL 会话锁保证单实例恢复；Render 使用带盘单实例、先停旧再启新，会有短暂中断。盘不保存数据库，只约束部署方式。保持三个初始化密钥不变，确认 `UPSTREAM_MODE=mock` 且不配置外部模拟或真实上游。
4. 先验证 `/healthz`、`/readyz`，再以 `python scripts/browser_acceptance.py --url <验收地址>` 验证公开模拟站。重启单实例并检查就绪及旧会话余额。外部依赖与浏览器验证通过后，才公布链接。
5. 回滚时部署上一个有效提交，连接串和密钥不变，不把数据指回其他业务库，也不执行降级迁移。

参考：[Render Blueprint 规范](https://render.com/docs/blueprint-spec)、[持久磁盘与部署切换](https://render.com/docs/disks)。
