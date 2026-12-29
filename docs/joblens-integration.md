# JobLens 本地模拟联调

[JobLens Agent](https://github.com/peewee92/JobLens-Agent#本地模型网关联调) 是网关的实际客户端。这条流程启动 JobLens 的实际 HTTP 后端，用合成岗位走一遍导入、授权、模型调用和证据查询。JobLens 使用临时 SQLite，网关使用单独的 PostgreSQL 验收库和 Redis 逻辑库，不读个人数据，也不调用真实模型。

## 1. 准备两个仓库

先按[网关快速开始](../README.md#本地快速开始)启动 Docker Compose。在网关仓库根目录执行下面的命令。演示脚本需要本机 Go 1.22+、Python 3.12+ 和 `uv`；不需要启动 JobLens 网页。

```sh
# 如果已克隆 JobLens，把 JOBLENS 改成已有仓库的绝对路径。
git clone https://github.com/peewee92/JobLens-Agent.git ../JobLens-Agent
export JOBLENS="$(cd ../JobLens-Agent && pwd)"
(cd "$JOBLENS/services/backend" && uv sync --locked)
```

## 2. 跑一次完整岗位解析

以下复用上一步 Compose 的 PostgreSQL 和 Redis 容器，但创建独立的 PostgreSQL 数据库。在 Redis 中使用逻辑库 14，请留给本联调，不要指向生产或共用的 Redis。

```sh
(
  set -eu
  set -a
  . ./.env
  set +a

  scratch=$(mktemp -d)
  db="accept_$(date +%s)_$$"
  trap 'rm -rf "$scratch"' EXIT
  docker compose exec -T postgres createdb -U gateway "$db"
  trap 'docker compose exec -T postgres dropdb -U gateway "$db"; rm -rf "$scratch"' EXIT

  export ACCEPT_DATABASE_URL="host=127.0.0.1 port=${PG_HOST_PORT:-15432} user=gateway dbname=$db sslmode=disable"
  export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
  export ACCEPT_REDIS_URL="redis://127.0.0.1:${REDIS_HOST_PORT:-16379}/14"
  go build -o "$scratch/gateway" ./cmd/server

  PYTHONDONTWRITEBYTECODE=1 "$JOBLENS/services/backend/.venv/bin/python" \
    scripts/joblens_mock_acceptance.py --joblens "$JOBLENS" --gateway "$scratch/gateway"
)
```

脚本会生成当次专用的虚拟密钥，启动网关和本机模拟模型，结束后关闭服务并清除临时 SQLite。上面的命令只清理此次新建的 PostgreSQL 库，不删现有账本。

### 使用自己的脱敏样本（可选）

默认使用合成岗位。若要复现[网页录屏](https://github.com/peewee92/tiny-llm-gateway/releases/download/demo-walkthrough-v2/tiny-llm-gateway-browser-walkthrough.mp4)中的证据核对，把**人工脱敏后的一条岗位要求**保存成 UTF-8 单行文本，在上述 Python 命令末尾加 `--evidence-file /path/to/redacted-requirement.txt`。这条命令验收的是后端流程，不会启动网页。只保留通用技能要求，不要提交完整岗位、公司名、地址或联系方式。

默认不打印岗位证据；加 `--show-evidence` 才会打印输入片段、JobLens 返回的证据与网关流水。无论环境变量怎样配置，该脚本都会强制使用本机模拟上游。模拟响应固定回传原文，用来验证证据链和记账，不衡量模型实际的解析准确率。

## 3. 看验收结果

| 步骤 | 实际核对 |
| --- | --- |
| 导入和授权 | 导入测试岗位，读取授权计划，只同意 1 次模型调用。 |
| 网关转发 | 本机模拟服务恰好收到 1 次请求，验证 Chat Completions 请求中的 JSON Schema 和原文候选。 |
| JobLens 取回结果 | 返回的岗位原文与证据片段都逐字匹配输入。 |
| 网关查账 | 模拟用量 900 输入 + 101 输出词元；预扣 5 分，结算返还 3 分，余额从 10,000 变为 9,998。模拟词元不计入真实用量汇总。 |

成功时最后一行：

```text
PASS evidence=exact joblens_transport=loopback_http joblens_attempts=1 upstream_http_calls=1 hold=-5 settle=+3 balance=9998
```

## 已有本地后端怎么接

这个验收脚本配置的是 **JobLens 本地后端**，不是公开网页里的模型连接表单。首次接入需要 `REQUIREMENT_EXTRACTOR_PROVIDER=openai`、`REQUIREMENT_EXTRACTOR_API_STYLE=chat_completions`、一个支持岗位 JSON Schema 输出的模型，以及把网关虚拟密钥配置为 `OPENAI_API_KEY`；这些就绪后，只需将 `OPENAI_BASE_URL` 切到网关的 `http://127.0.0.1:18080/v1`（以实际端口为准）。若客户端跑在容器里，地址要换成该容器能访问的网关地址。

要在 **JobLens 本地网页**操作，用独立的模拟服务提供岗位 JSON Schema 响应，让网关指向它。把上面的模型配置放进仅自己可读的文件（`REQUIREMENT_EXTRACTOR_MODEL` 与模拟服务一致），再在 JobLens 根目录运行：

```sh
python3 scripts/local.py --directory /path/to/fresh-demo-data \
  --model-config /path/to/local-mock.env --local-requirement-gateway
```

网页只通过这个显式选项接受服务端预设的 `http://127.0.0.1:<端口>/v1`，并且只用于提取岗位要求，不改变公网模型设置。从「添加岗位 → 逐条填写」保存脱敏岗位，在详情页点「AI 分析岗位 → 提取要求」，核对并授权一次，再展开「对照原文核对岗位要求」。

- 内置调试台和公网演示仅返回固定模拟文本，适合验证网关，不满足 JobLens 的结构化岗位解析。请使用上述本机联调流程复现，不要把私有岗位数据发给公网演示。
- 对本地 Go 服务指定 `MOCK_UPSTREAM_BASE_URL` 可使用独立回环模拟服务，只在回环监听，不跟随重定向，不传下游凭证。可加 `MOCK_FALLBACK_BASE_URL` 验证首段前切换；两个评测密钥默认仅允许一次尝试。
- 在独立回环模拟模式下，可以加 `MOCK_LOCAL_CONSOLE=1` 打开调试台。使用 `http://127.0.0.1:18080/?purpose=joblens`（或控制台按钮「新建 JobLens 单次会话」）可创建服务端强制 `max_attempts=1`、`on_quota_exceeded=reject` 的专用临时会话，禁用主备切换、零配额降级与 `X-Mock-Scenario` 故障注入；公网内置模拟拒绝 `purpose=joblens`，真实模式无此路由。
- JobLens 的**详情页（`/jobs/[id]`）与列表批量入口（`/jobs`）**在同时开启 `JOBLENS_LOCAL_PRODUCT=1` 和 `--local-requirement-gateway` 时都会走服务端本地网关预览与授权，不会向浏览器下发网关地址或密钥。
- 批量调用遇到 `401 / 402 / 403 / 429`、`circuit_open` 或普通 `503` 时会立即中止后续岗位，绝不自动重试或默默切换备用。提示语严格区分可信回执 `X-Gateway-Attempts: 0`（确认未调用模型；其中 `503 circuit_open` 另保证未产生预扣，普通 `503` 提示退款以流水为准）、正数派发与缺失/不可信状态。
- `python3 scripts/local.py` 会清理继承的模型环境变量；不要在命令前加一行环境变量就假设工作台已接通。`eval_real_jds.py` 另有上游地址校验，也不用于本流程。
