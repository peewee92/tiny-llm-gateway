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

https://github.com/user-attachments/assets/c1277cd2-24b9-46fa-bd58-3ce4910733e3

**60 秒网页实操：从启动网关到核对积分**（[独立播放存档页](https://github.com/peewee92/tiny-llm-gateway/issues/1) · [MP4 下载备档 `demo-walkthrough-v3`](https://github.com/peewee92/tiny-llm-gateway/releases/tag/demo-walkthrough-v3) · [按步骤复现](docs/joblens-integration.md)）

先在调试台试发一条模拟请求（会话 A：`100 → 99`），再为 JobLens 新建单次授权会话 B（`100`）；导入脱敏岗位并授权解析一次，逐字核对原文证据，再回到会话 B 查看积分流水（预扣 5 分、返还 3 分，`100 → 98`）。全程仅使用本机模拟模型与脱敏岗位，不展示密钥。片头的 `candidate`、`review.patch`、`start-mock` 为录制环境辅助工具，不是克隆后需执行的命令。*注：本片录制于 RC2 本地候选正常流程；后续 RC4.1 关于慢缓存回源、上游 `408`/`upstream_timeout` 批次停止与回执字段范围限制由自动化测试覆盖。*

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
- **在线体验 JobLens：**[JobLens 公开演示](https://joblens-demo-web.vercel.app/sample)（无需登录、合成样例、禁用真实模型与公开 BYOK；进度随会话过期或服务重启重置）；个人资料与自备模型请前往 [JobLens 私有工作区（需登录）](https://joblens-agent.vercel.app/)。
- **反向入口：**[JobLens README 的网关联调说明](https://github.com/peewee92/JobLens-Agent#本地模型网关联调)也指回本仓库和复现指南。

## 工作方式

```mermaid
flowchart LR
  C[JobLens 详情/列表批量 或 调试台] --> A[鉴权闸门 + Redis 缓存<br/>missSem 仅限 DB 回源]
  A --> L[全站/来源/分钟限流 + 双级并发<br/>可选浅队列默认关]
  L --> B[主备独立熔断<br/>默认关 / 单次零派发]
  B --> R[(Redis：鉴权缓存、限流、日额度)]
  B --> P[(PostgreSQL：api_keys / credit_ledger / request_logs)]
  B --> M[进程内模拟上游]
  B --> U[上游 HTTP/HTTPS<br/>默认 Keep-Alive]
```

## 接口与配置

| 接口 | 用途 |
| --- | --- |
| `GET /healthz` / `GET /readyz` | 存活 / PostgreSQL 和 Redis 就绪 |
| `POST /v1/demo/session` | 模拟模式下签发 30 分钟临时会话；须带 `X-Demo-Session: 1`；`?scenario=quota` 建零额度演示会话；`?purpose=joblens` 仅限回环本地调试台（固定单次派发、耗尽拒绝） |
| `POST /v1/chat/completions` | 对话，支持非流式幂等与流式响应；不设置 `http.Client.Timeout` 截断长流 |
| `GET /v1/credits/balance` | 当前密钥实时可用积分余额（轻量主键读，不扫描历史） |
| `GET /v1/requests` / `GET /v1/credits/ledger` | 当前密钥的请求和流水，游标分页，带 `X-Credits-Remaining` 响应头 |
| `GET /v1/usage/summary` | UTC `[from, to)` 统计汇总：无参近 30 天、单次最大 90 天（超窗/倒置/空区间返回 `400`），实时余额不受窗口限制；`direct_fallback_count` 与 `failover_count` 分开计数 |

聊天和查询需要虚拟密钥作为 Bearer 凭证，完整错误码与响应头见 [OpenAPI](api/openapi.yaml)。

| 配置 | 默认值 / 说明 |
| --- | --- |
| `PORT` | 默认 `18080` |
| `DATABASE_URL`、`REDIS_URL` | PostgreSQL 和 Redis 连接串（仅 3 张业务表，无迁移表） |
| `SEED_DEMO_KEY`、`SEED_EVAL_V1_KEY`、`SEED_EVAL_V2_KEY` | 初始化虚拟密钥，数据库仅存 SHA-256 摘要 |
| `UPSTREAM_MODE` | `mock`（默认）或私有 `real`；真实模式无演示路由且禁用模拟降级 |
| `MOCK_UPSTREAM_BASE_URL`、`MOCK_FALLBACK_BASE_URL` | 宿主机联调用的回环 HTTP 地址；留空用内置模拟 |
| `MOCK_LOCAL_CONSOLE` | 设为 `1`，在独立回环模拟模式下开启调试台和 `purpose=joblens` 临时会话；公网不接受 `purpose=joblens` |
| `REAL_UPSTREAM_BASE_URL`、`REAL_UPSTREAM_API_KEY`、`REAL_FALLBACK_BASE_URL`、`REAL_FALLBACK_API_KEY` | 仅私有真实模式使用；禁止配置到公开演示 |
| `BLOCKED_KEYWORDS` | 逗号分隔的测试词，不区分大小写 |
| `DEMO_ISSUE_GLOBAL_RPM` / `DEMO_ISSUE_IP_RPM` / `DEMO_ISSUE_IP_LIMIT_ENABLED` | `20` / `3` / `true`；来源地址仅存哈希；云端代理链未核实时可设 `false` 仅保留全站总闸 |
| `TRUSTED_PROXY_CIDRS` / `TRUSTED_PROXY_HOPS` | 默认空 / `0`；未配置时忽略一切转发头 |
| `GLOBAL_CHAT_RPM` | 默认 `200`，覆盖临时及全部长期聊天密钥 |
| `GLOBAL_READ_RPM` / `KEY_READ_RPM` / `GLOBAL_SUMMARY_RPM` / `KEY_SUMMARY_RPM` | `120` / `60` / `30` / `15` |
| `AUTH_MAX_INFLIGHT` / `AUTH_MAX_MISS_INFLIGHT` | `32` / `8`；`missSem` 仅包围数据库回源，不阻塞热缓存命中 |
| `READ_MAX_INFLIGHT` / `SUMMARY_MAX_INFLIGHT` | `4` / `2`（软并发限流，**与 12 条共享数据库连接池并非硬预留**，勿盲目调大至 `>= 12`） |
| `CHAT_GLOBAL_MAX_INFLIGHT` / `CHAT_DEMO_KEY_MAX_INFLIGHT` / `CHAT_KEY_MAX_INFLIGHT` | `16` / `2` / `6` |
| `CHAT_QUEUE_CAPACITY` / `CHAT_QUEUE_MAX_WAIT_MS` / `CHAT_QUEUE_ALLOWED_KEY_IDS` | `0`（**默认关闭**）/ `800` / 空；仅显式列入白名单的长期非流式密钥可排队 |
| `UPSTREAM_KEEP_ALIVE` / `UPSTREAM_MAX_IDLE_CONNS` | `true`（**默认开启**）/ `16` |
| `CIRCUIT_BREAKER_ENABLED` / `CIRCUIT_BREAKER_FAILURE_THRESHOLD` / `CIRCUIT_BREAKER_COOLDOWN_MS` | `false`（**默认关闭**）/ `5` / `15000`；单节点内存态 |

### 错误码与重试语义

| 状态码 / `details.reason` | 含义与账务语义 | 客户端建议 |
| --- | --- | --- |
| `400 content_blocked` | 命中关键词，记录日志、零派发、不扣分 | 修改内容，勿原样重发 |
| `402 insufficient_credits` | 网关可用积分不足 5 分（与供应商账户余额不同），零派发 | 核对网关积分 |
| `429 global` / `ip` / `rpm` / `daily_quota` | 全站、来源、分钟或 UTC 日额度上限；`global`/`ip` 不写拒绝行 | 参考 `Retry-After` 展示建议，**禁止自动重发** |
| `429 concurrency` / `queue_full` / `queue_timeout` | 并发闸门满、浅队列满或等位超时，零日志、零预扣、零派发 | 稍后由人工重新发起 |
| `503 circuit_open` | 熔断开启（单次主开或主备双开），零日志、零预扣、零派发 | 依据 `Retry-After` 稍后重新授权 |
| `503 service_unavailable`（无 `circuit_open`） | 依赖故障或鉴权/落库异常；**不得仅凭 503 推断未派发** | 先查询原回执与流水，避免盲目重发 |

## 本地模拟性能参考

下表来自独立 5F 验收在 **提交 `56ec60c`**（本地回环 Docker PostgreSQL 16 + Redis 7、10 万行近 25 天种子数据、`warmup=1s / duration=4s`、3 轮交替共 21 轮）上采集的结果，不含公网或跨机房 RTT，不代表生产 SLA，也不直接代表后续提交的重新跑分。

| 场景（并发） | 版本 / 开关 | 200 完成 / 429 拒绝（拒绝率） | 有效吞吐 (`200`/s) | `chat_fresh` 成功 p50 / p95 (ms) | `summary_hot` 成功 p50 / p95 (ms) | DB 等待（次/ms） |
| --- | --- | --- | --- | --- | --- | --- |
| `pure_chat` (12) | 基线 `d33079f` | `850–922 / 0 (0%)` | `212.50–230.50` | `48.71–54.45 / 73.64–82.03` | — | N/A |
| `pure_chat` (12) | `56ec60c` 无限制 | `795–832 / 0 (0%)` | `198.75–208.00` | `46.98–58.30 / 73.17–92.18` | — | `0/0` |
| `slow_summary_and_cancel` (10) | 基线 `d33079f` | `573–698 / 0 (0%)` | `143.25–174.50` | `85.55–95.19 / 138.84–160.64` | `47.21–57.06 / 65.14–130.84` | N/A |
| `slow_summary_and_cancel` (10) | `56ec60c` 无限制 | `594–683 / 0 (0%)` | `148.50–170.75` | `83.47–93.48 / 127.77–138.80` | `52.18–56.58 / 70.29–103.62` | `1/0–6/13` |
| `slow_summary_and_cancel` (10) | `56ec60c` 保护（`READ=4/SUM=2`） | `553–671 / 4806–5831 (89.55%–89.75%)` | `138.25–167.75` | `58.71–63.65 / 88.52–124.57` | `69.52–70.86 / 96.99–226.31` | `0/0` |

- `89.55%–89.75%` 为特定压力测试中 2 路紧循环汇总工人被 `SUMMARY_MAX_INFLIGHT=2` 快速拒绝（p95 `2.32–3.15 ms`）的占比，**不代表普通访客失败率**；剥离快拒后，`summary_hot` 真实成功 p50 为 `69.52–70.86 ms`，不能与混入快拒的 `3.27 ms` 混淆。保护模式同时使新聊天 `chat_fresh` p95 下降并让 DB 等待归零。
- 热缓存命中不再占用数据库回查名额。本机 10 个热键工作线程与 2 个无效冷键工作线程并发，鉴权总并发上限为 32。限制回查并发为 1 时，三组交替对照中，热键请求的 429 占比从 87.18%–87.66% 降到 0%；每秒成功请求从 691–979 增到 744–1671，但成功请求的 p95 从 5.34–7.80 ms 升到 15.90–37.51 ms。默认回查并发 8 仅测一组，热键 429 占比从 4.99% 降到 0%。这是固定并发、非固定到达率的本机样本，不能据此承诺普遍提速或公网吞吐。

## 行为边界

- 预扣 5 分，每千词元 1 分、向上取整，最多补扣到余额为零。取消或缺少用量全额退回预扣；取消记录为 `499`、用量两列为 `NULL`，已派发的上游次数不返还。流开始输出后不会重试。
- 公网模拟不把提示词发给外部模型，模拟词元不计入真实用量。临时会话初始 100 分、每分钟 5 次请求、每天 20 次模拟上游尝试（UTC），另有限制全站及单来源的签发限额。
- 关键词拦截不等于通用内容审核。不包含多租户后台、支付、注册或跨实例共享熔断。Redis 故障时拒绝请求。
- `go.mod` 最低版本为 `go 1.22.0`，但当前本地仅在 `go1.26.12` 上完成编译与 `-race` 测试，**未宣称已在 Go 1.22 编译器二进制下实际编译运行**。当前最新本地提交尚未推送至远端仓库或重新部署。
- [十万行实录](docs/explain.md)对比同一位置的游标分页与深偏移分页。结果受数据分布和缓存状态影响。

## 许可证

使用 [MIT 许可证](LICENSE)。
