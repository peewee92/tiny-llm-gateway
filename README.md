# tiny-llm-gateway

一个 Go 实现的 OpenAI 兼容网关。它在应用和模型之间提供关键词拦截、积分账本、限流和主备切换。默认使用内置模拟模型，不需要任何模型厂商密钥。

**[在线模拟演示](https://tiny-llm-gateway.onrender.com/)** · [本地快速开始](#本地快速开始) · [命令行调用](#命令行调用) · [接入 JobLens](#接入-joblens)

## 本地快速开始

需要 Docker 和 Docker Compose v2；下面用 OpenSSL 生成三个本地虚拟密钥。首次构建会下载镜像和 Go 依赖。

```sh
git clone https://github.com/peewee92/tiny-llm-gateway.git
cd tiny-llm-gateway

if [ ! -f .env ]; then
  (
    set -e
    umask 077
    sed '/^SEED_.*_KEY=/d' .env.example > .env
    for name in SEED_DEMO_KEY SEED_EVAL_V1_KEY SEED_EVAL_V2_KEY; do
      value=$(openssl rand -hex 32)
      printf '%s=%s\n' "$name" "$value" >> .env
    done
  )
fi
docker compose up --build -d --wait
curl -fsS http://127.0.0.1:18080/readyz
```

看到 `{"status":"ok"}` 后，打开 [本地调试台](http://127.0.0.1:18080/)。浏览器会自动创建独立的 30 分钟会话，初始 100 分，不用粘贴密钥。也可以直接用[在线模拟演示](https://tiny-llm-gateway.onrender.com/)；免费实例空闲时会休眠，首次打开可能较慢。

停止本地环境：`docker compose down`。保留 `.env` 和 PostgreSQL 卷，重启才能沿用原密钥和账本；遇到就绪失败先看 `docker compose logs api postgres redis`。端口被占用时先在 `.env` 修改端口，并同步替换下面示例的地址。不要把 `.env` 提交到 Git。

## 操作演示

**[观看完整网页实操（MP4）](https://github.com/peewee92/tiny-llm-gateway/releases/download/demo-walkthrough-v2/tiny-llm-gateway-browser-walkthrough.mp4)**：克隆并启动网关 → 在调试台发送请求 → 在 JobLens 网页导入脱敏岗位并授权解析一次 → 对照岗位原文与返回证据 → 返回同一网关会话核对积分。全程只用本机模拟模型，不展示密钥。[按步骤复现](docs/joblens-integration.md)。

| 操作 | 看哪里 |
| --- | --- |
| 点击「发送请求」 | 响应区返回模拟文本；新会话余额从 100 变为 99。「积分流水」可见预扣 5 分、结算返还 4 分。 |
| 点击「模拟主备切换」 | 状态显示 `mock-fallback`、尝试 2 次；同一请求不会重复扣费。 |
| 点击「流式生成」，看到第一段后立即点「停止生成」 | 在「请求记录」核对 499 和未知用量，在「积分流水」核对 +5 全额退款。 |
| 点击「测试关键词拦截」或「测试分钟限流」 | 分别看到 `400 content_blocked` 或 `429 rate_limited`。「测试日额度降级」会创建另一个零额度会话，显示 `mock-degraded`，不扣分。 |

![本地调试台实拍：模拟主备切换成功，积分流水显示预扣和结算](docs/images/mock-failover.png)

## 命令行调用

先安装 `jq`。下面从本机申请一个临时会话，发送合成提示词，再查询余额和流水。客户端的 OpenAI 兼容基础地址带 `/v1`；直接用 curl 时填写完整接口地址。

```sh
BASE=${BASE:-http://127.0.0.1:18080}
KEY=$(curl -fsS -X POST "$BASE/v1/demo/session" -H 'X-Demo-Session: 1' | jq -er '.token')

curl -fsS "$BASE/v1/chat/completions" \
  -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: first-mock-chat' \
  -d '{"model":"mock-model","messages":[{"role":"user","content":"这是一个合成演示请求。"}]}' |
  jq '.choices[0].message.content'

curl -fsS "$BASE/v1/usage/summary" -H "Authorization: Bearer $KEY" | jq '.credit_balance'
curl -fsS "$BASE/v1/credits/ledger" -H "Authorization: Bearer $KEY" |
  jq '.items[] | {entry_type, delta, balance_after}'
```

新会话第一次调用完成后，余额应为 `99`。在同一会话用同一请求体和 `Idempotency-Key` 重发聊天请求，会重放结果，不会再扣分。流式客户端可在请求体里设 `"stream": true` 并使用 `curl -N`，流式请求不要带 `Idempotency-Key`。

## 接入 JobLens

[JobLens Agent](https://github.com/peewee92/JobLens-Agent) 负责岗位导入、调用授权和原文证据；网关负责模型转发、限流和记账。接入方向是 **JobLens → tiny-llm-gateway → 模型**，不是两个服务互相调用或共享数据库。

- **第一次联调：**跟着 [JobLens 模拟联调指南](docs/joblens-integration.md) 克隆两个项目。脚本启动 JobLens 实际 HTTP 后端，用合成岗位走「导入 → 授权一次 → 解析 → 核对原文 → 查账」。不改 JobLens 业务代码、不读个人库、不调用真实模型。
- **已有兼容配置：**本地后端使用 OpenAI Chat Completions、网关虚拟密钥以及上游支持结构化输出的模型，`OPENAI_BASE_URL` 指向网关的 `/v1`。公网模拟调试台只返回固定模拟文本，不能代替 JobLens 的结构化岗位解析。
- **反向入口：**[JobLens README 的网关联调说明](https://github.com/peewee92/JobLens-Agent#本地模型网关联调)也指回本仓库和复现指南。

## 工作方式

```mermaid
flowchart LR
  C[JobLens / 调试台] --> G[网关]
  G --> R[(Redis：鉴权缓存、分钟限流、日额度)]
  G --> P[(PostgreSQL：密钥、积分、请求)]
  G --> M[进程内模拟上游]
  G --> U[私有模式的上游 HTTP]
```

## 接口与配置

| 接口 | 用途 |
| --- | --- |
| `GET /healthz` / `GET /readyz` | 存活 / PostgreSQL 和 Redis 就绪 |
| `POST /v1/demo/session` | 内置模拟模式下签发 30 分钟会话；须带 `X-Demo-Session: 1`；`?scenario=quota` 建立零日额度会话 |
| `POST /v1/chat/completions` | 对话，支持非流式幂等和流式响应 |
| `GET /v1/requests` / `GET /v1/credits/ledger` | 当前密钥的请求和流水，使用游标分页 |
| `GET /v1/usage/summary` | 延迟、调用、用量与余额汇总 |

聊天和查询需要虚拟密钥作为 Bearer 凭证，见 [OpenAPI](api/openapi.yaml)。

| 配置 | 用途 |
| --- | --- |
| `PORT` | 监听端口 |
| `DATABASE_URL`、`REDIS_URL` | PostgreSQL 和 Redis 连接串 |
| `SEED_DEMO_KEY`、`SEED_EVAL_V1_KEY`、`SEED_EVAL_V2_KEY` | 初始化虚拟密钥，数据库只保存摘要 |
| `UPSTREAM_MODE` | `mock`（默认）或私有 `real` |
| `MOCK_UPSTREAM_BASE_URL`、`MOCK_FALLBACK_BASE_URL` | 宿主机联调用的回环 HTTP 地址；留空用内置模拟 |
| `MOCK_LOCAL_CONSOLE` | 设为 `1`，为使用独立回环模拟上游的本地网关开启调试台和临时会话；真实模式不启用 |
| `REAL_UPSTREAM_BASE_URL`、`REAL_UPSTREAM_API_KEY`、`REAL_FALLBACK_BASE_URL`、`REAL_FALLBACK_API_KEY` | 私有模式才使用；不配置到公开演示 |
| `BLOCKED_KEYWORDS` | 逗号分隔的测试词，不区分大小写 |

## 行为边界

- 预扣 5 分，每千词元 1 分、向上取整，最多补扣到余额为零。取消或缺少用量全额退回预扣；取消记录为 499、用量为空，已派发的上游次数不返还。流开始输出后不会重试。
- 公网模拟不把提示词发给外部模型，模拟词元不计入真实用量。临时会话初始 100 分、每分钟 5 次请求、每天 20 次模拟上游尝试（UTC），另有限制全站的签发和请求。到期不可访问，有宽限期且不清理处理中记录。
- 关键词拦截不等于通用内容审核。不包含多租户后台、支付、注册或跨实例高可用。Redis 故障时拒绝请求。
- [十万行实录](docs/explain.md)对比同一位置的游标分页与深偏移分页。结果受数据分布和缓存状态影响。

## 许可证

使用 [MIT 许可证](LICENSE)。
