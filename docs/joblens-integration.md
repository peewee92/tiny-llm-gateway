# JobLens 非流式模拟联调（Slice 3A）

测试启动 JobLens 实际后端 HTTP 服务，在本机通过 HTTP 调用业务路由：导入岗位、获取授权计划、执行一次模型调用、读回岗位要求。JobLens 运行在临时目录及独立 SQLite 数据库，岗位内容是合成样例。模型端是独立的回环 HTTP 服务，不读取 JobLens 原有配置，也不调用真实模型。

先准备空的 PostgreSQL 验收数据库及隔离的 Redis 实例或逻辑库；不要用正在运行的网关数据库。配置好 PostgreSQL 连接密码后，执行：

```sh
go build -o /tmp/tiny-llm-gateway-accept ./cmd/server
export ACCEPT_DATABASE_URL='<验收 PostgreSQL 连接串>'
export ACCEPT_REDIS_URL='<验收 Redis 连接串>'
JOBLENS=/path/to/JobLens-Agent
PYTHONDONTWRITEBYTECODE=1 "$JOBLENS/services/backend/.venv/bin/python" \
  scripts/joblens_mock_acceptance.py --joblens "$JOBLENS" --gateway /tmp/tiny-llm-gateway-accept
```

脚本为该次运行随机创建三把虚拟密钥，结束时清理临时 SQLite、停止网关；每次使用新的空 PostgreSQL 数据库。旧账本不删除。预期恰好收到一次上游请求，证据与岗位原文一致；输入 900、输出 101 个词元，从 10,000 分预扣 5、结算返还 3，余额 9,998。模拟词元不计入真实用量汇总。

本地网关配置 `MOCK_UPSTREAM_BASE_URL=http://127.0.0.1:<port>/v1` 时切换为外接回环上游；外接本地模拟上游的进程只监听回环，不跟随重定向、不传下游凭证、不由传输层重试。

3B 可通过 `MOCK_FALLBACK_BASE_URL` 配置第二个本地地址，仅 `max_attempts=2` 的密钥允许首段前切换。两把评测密钥默认只允许一次。流的最后一段到达前取消，或用量缺失时，预扣只退一次；已派发的额度不返还。私有真实模式使用服务端配置的 HTTPS 地址及密钥；本地联调未开启该模式。

JobLens 首次接入需要固定虚拟密钥、模型，以及 `REQUIREMENT_EXTRACTOR_PROVIDER=openai` 和 `REQUIREMENT_EXTRACTOR_API_STYLE=chat_completions`。之后只切换 `OPENAI_BASE_URL`。现有 `eval_real_jds.py` 校验上游地址，保持不改，不用它运行本联调。
