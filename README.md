# tiny-llm-gateway

Go 单二进制 OpenAI 兼容网关：关键词拦截、积分预扣与结算、限流、主备切换和纯模拟调试台。不修改 JobLens 代码，见[联调指南](docs/joblens-integration.md)。

```mermaid
flowchart LR
  C[JobLens / 调试台] --> G[网关]
  G --> R[(Redis：鉴权缓存、分钟限流、日额度)]
  G --> P[(PostgreSQL：密钥、积分、请求)]
  G --> M[进程内模拟上游]
  G --> U[私有模式的上游 HTTP]
```

## 本地运行

复制 `.env.example` 为 `.env`。为三个 `SEED_*_KEY` 各生成不同的值（分别执行 `openssl rand -hex 32`），保留原值供重启使用。

```sh
docker compose up --build -d --wait
curl -fsS http://127.0.0.1:18080/readyz
```

本地调试台：[127.0.0.1:18080](http://127.0.0.1:18080/)。[公网模拟演示](https://tiny-llm-gateway.onrender.com/) 已通过验收。免费实例空闲后会休眠，首次打开可能需要等待；见[部署与验收](docs/deploy.md)。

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
| `REAL_UPSTREAM_BASE_URL`、`REAL_UPSTREAM_API_KEY`、`REAL_FALLBACK_BASE_URL`、`REAL_FALLBACK_API_KEY` | 私有模式才使用；不配置到公开演示 |
| `BLOCKED_KEYWORDS` | 逗号分隔的测试词，不区分大小写 |

## 行为边界

- 预扣 5 分，每千词元 1 分、向上取整，最多补扣到余额为零。取消或缺少用量全额退回预扣；取消记录为 499、用量为空，已派发的上游次数不返还。流开始输出后不会重试。
- 公网模拟不把提示词发给外部模型，模拟词元不计入真实用量。临时会话初始 100 分、每分钟 5 次请求、每天 20 次模拟上游尝试（UTC），另有限制全站的签发和请求。到期不可访问，有宽限期且不清理处理中记录。
- 关键词拦截不等于通用内容审核。不包含多租户后台、支付、注册或跨实例高可用。Redis 故障时拒绝请求。
- [十万行实录](docs/explain.md)对比同一位置的游标分页与深偏移分页。结果受数据分布和缓存状态影响。

## 许可证

使用 [MIT 许可证](LICENSE)。
