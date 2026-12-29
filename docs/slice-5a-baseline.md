# Slice 5A / 5A-R：契约、观测与性能基线

- **网关基线 / 返工起点**：`tiny-llm-gateway` @ `d33079fddf867352df36acda30240508bc2b6ff8`
- **JobLens 基线 / 返工起点**：`JobLens-Agent` @ `7649edb67e4623207f43e761aa27f28abaabd7ef`
- **验证工具链**：宿主机原生 `go1.26.12 darwin/arm64`（`CGO_ENABLED=1`、`Apple clang 16.0.0`），隔离 Docker `postgres:16-alpine`（PostgreSQL 16.16，`127.0.0.1:25432`）与 `redis:7-alpine`（Redis 7.4.9，`127.0.0.1:26379`）；JobLens 使用 `uv` + `pytest` + `pnpm`（Next.js 16.2.12）。全程回环模拟服务，无真实模型调用或线上资源。

## 一、契约差异与兼容矩阵

本阶段仅冻结契约与增加低基数原子观测，不改变限额、时间窗、派发、账本、重试或页面运行时行为。

| 项目 | 当前已生效行为 | 计划启用阶段 | 契约位置 |
| --- | --- | --- | --- |
| `429 global` | 仅临时演示签发（20/min）与临时会话聊天（200/min） | Slice 5B 扩至全部密钥与查询 | `api/openapi.yaml` |
| `429 ip` | 未启用 | Slice 5B（代理链核实后开启） | `api/openapi.yaml` |
| `429 rpm` | 单密钥固定分钟窗口限流 | 维持现有行为 | `api/openapi.yaml` |
| `429 daily_quota` | UTC 自然日派发额度耗尽；仅模拟模式且 `fallback_mock` 降级 | 维持现有行为 | `api/openapi.yaml` |
| `429 concurrency` / `queue_full` / `queue_timeout` | 未启用 | Slice 5D（浅队列默认关闭） | `api/openapi.yaml` |
| `503 circuit_open` | 未启用；当前 503 为依赖异常，不得仅凭 503 推断未派发 | Slice 5E（默认关闭） | `api/openapi.yaml` |
| `402 insufficient_credits` | 网关可用积分不足 5 分（与供应商余额区分） | 维持现有语义 | `api/openapi.yaml` |
| `Retry-After` | 分钟与全局限流返回 ≥1 整数秒；仅作提示，禁自动重发 | 契约放宽为 ≥0 整数秒 | `api/openapi.yaml` |
| `Error.details.reason` | 开放字符串（移除硬 `enum`）；服务端观测计数仅限固定枚举 | 客户端遇未知原因安全回退 | `api/openapi.yaml` |
| `GET /v1/usage/summary` | 无参统计全历史，单边时间不设 30/90 天上限 | Slice 5B：默认近 30 天、最大 90 天，UTC `[from, to)`；空/倒置/超窗返回 400 | `api/openapi.yaml` |
| `POST /v1/demo/session` | 仅支持可选 `scenario=quota` | Slice 5C：本地回环调试台增加 `purpose=joblens`（`max_attempts=1`、配额耗尽拒绝） | `api/openapi.yaml` |
| 熔断直备口径 | 未启用；当前仅支持先主后备（`attempts=2` 计为 `failover_count`） | Slice 5E：双次策略主开备可用才直备（`attempts=1`、`upstream_used=fallback`，与 `failover_count` 分开计数） | `api/openapi.yaml` |
| JobLens `RequirementCallRecord` | 旧字段不变；新增可选 `gatewayReason`、`retryAfterSeconds`、`gatewayAttempts`（默认 `null`，暂未运行填充） | Slice 5C 开始填充并展示 | `packages/contracts/schemas/requirement-call-{record,plan}.schema.json` |

### 派发标记与模拟接收端对照说明

- 网关在 `store.MarkDispatch` 提交后才发起上游 HTTP 请求，`dispatch_mock_primary` 等记录的是**派发标记成功次数**，不等同于上游已处理或计费。
- 无建连失败或进程崩溃的稳态下，`dispatch_mock_primary == sum(request_logs.attempts) == 模拟上游实际收到 POST 数`。
- 若进程在 `MarkDispatch` 后崩溃，或在发起 HTTP 前取消，派发标记数可能**大于**模拟上游实际收到次数；已标记派发的真实日额度按约定不退。

## 二、5A-R 返工处置记录（ACC-01～ACC-05）

| 编号 | 处置结论 | 修前失败 / 依据 | 修后验证 |
| --- | --- | --- | --- |
| **ACC-01** | 已修复 | `TestMetricsLateCancelPreservesDecidedOutcome` 失败：`replay=1 rpm=0 blocked=0 cancelled=5`（晚取消覆盖 200/429/400） | `recordChatResult` 优先尊重已决定状态（2xx/3xx 早退、`499`/`cancelled` 外不因 `ctxCancelled` 覆盖）；仅无终态时兜底计取消；通过 `-race` |
| **ACC-02** | 已修复 | `TestMetricsCompleteFailureExpectation` 失败：`200 + Usage==nil + Complete` 报错得 `refund_failed=0 settle_failed=1` | 追踪 `held`（仅 `HoldCredits` 成功为真）；仅 `!free && held` 且 2xx+有用量才计 `settle_failed`，其余计 `refund_failed`；免费降级/未预扣不误报；另计 `complete_unknown_total`；通过 `-race` |
| **ACC-03** | 已修复 | `openapi.yaml` `Error.details.reason` 硬 `enum` 拒绝 `future_reason` | 移除硬 `enum` 改为开放 `type: string` 并在说明列明已知值；`jsonschema` 通过已知/未来/缺失、拒绝错型 `123`；JobLens 同步校验嵌套 `requirement-call-plan.schema.json` `$defs.RequirementCallRecord` |
| **ACC-04** | 已修复 | `baseline_bench.py` 共享 `log_lines` 未加锁且 `mdiff` 缺指标默认填 `0` | 引入 `LogBuffer`（锁内 `append`/`snapshot`/`clear`，锁外解析，确认读取线程退出）；缺指标严格返回 `None`；`scripts/test_baseline_bench.py` 3/3 通过 |
| **ACC-05** | 不适用 | Go 1.26.12 `src/crypto/rand/rand.go:41-67` 明确：`Read` 永不返回错误，底层失败直接调用 `fatal` 不可恢复崩溃 | 不添加生产故障开关，不修改 `d33079f` 既有死分支（注意 `go.mod` 允许 `go 1.22.0`，在 Go 1.24+ 运行时适用） |

## 三、观测字段与开关

实现在 `internal/httpapi/metrics.go`（纯标准库 `sync/atomic` + `log/slog` + `sql.DB.Stats()`），不包含请求 ID、IP、凭证、原文或模型名。

- `METRICS_SUMMARY_INTERVAL`：默认 `30s`；设为 `0` / `off` / `false` 关闭周期摘要协程；非法值仅告警并关闭摘要输出，不影响业务。
- 新增 5A-R 指标：`complete_unknown_total`、`cancel_complete_count`、`cancel_complete_sum_us`、`cancel_complete_max_us`（**进程累计最大值**，非单轮最大值）、`cancel_complete_no_start`、`cancel_complete_unknown`、`cancel_complete_le_{1,5,20,100}ms`、`cancel_complete_gt_100ms`。
- 浅队列等待指标留待 Slice 5D，熔断状态与跳过指标留待 Slice 5E。

## 四、18 轮公平交替对照（纯 `d33079f` vs 修后 5A）

- **工具链与脚本**：两者均用 `go1.26.12 darwin/arm64`、`CGO_ENABLED=0` 普通非竞态构建，同一外置 `baseline_bench.py`（SHA-256 `a02b640ed45952a6bb3a0e76ba30e9ca7684eede976c197fbb675f512f3ddb6e`）。
- **轮次与隔离**：按 `r=1..3` 交替跑 `baseline`（`--no-metrics`）与 `candidate_5ar`，共 **3 场景 × 2 版本 × 3 轮 = 18 轮**。每轮前 `FLUSHDB` 隔离 Redis 逻辑库 `/14`，重建全新 100,000 行隔离 PostgreSQL 数据库（`joblens-eval-v1` 10 万行、`joblens-eval-v2` 0 行，临时调高 `rpm_limit=100000`、`credit_balance=10000000`）并 `ANALYZE`。
- **固定参数**：`warmup_sec=1.0`、`duration_sec=4.0`、`chat_delay_ms=20`、`stream_tail_delay_ms=250`、`single_cancel_probes=5`、`poll_interval_ms=5.0`。
- **全部 18 轮核验**：`seeded_rows=100000`、`mock_posts == sum_attempts`（候选另严格等于 `dispatch_mock_primary`）、`smoke=true`、`external_id_differs_from_internal=true`、`pending=0`、`ledger_balanced=true`。

### 汇总表（三轮最小–最大范围；基线缺失指标严格记 `N/A`）

| 场景（并发） | 版本 | 吞吐 (rps) | 关键 p50 范围 (ms) | 关键 p95 范围 (ms) | DB 连接等待增量（次/ms） |
| --- | --- | --- | --- | --- | --- |
| `pure_chat`（12） | `d33079f` | 178.75–207.25 | `chat_hot` 56.02–63.30 / `chat_fresh` 55.87–63.19 | `chat_hot` 83.32–104.84 / `chat_fresh` 86.14–99.03 | N/A |
| `pure_chat`（12） | `5A-R` | 191.75–212.00 | `chat_hot` 51.72–56.97 / `chat_fresh` 53.38–58.59 | `chat_hot` 85.86–96.76 / `chat_fresh` 83.05–98.95 | 0/0, 0/0, 0/0 |
| `mixed_read_write`（12） | `d33079f` | 236.00–340.75 | `summary_hot` 55.71–59.92 / `summary_fresh` 3.69–4.68 | `summary_hot` 79.21–230.24 / `chat_hot` 97.83–275.55 | N/A |
| `mixed_read_write`（12） | `5A-R` | 297.00–356.75 | `summary_hot` 52.88–60.26 / `summary_fresh` 3.79–4.07 | `summary_hot` 73.64–102.71 / `chat_hot` 88.03–118.67 | 0/0, 0/0, 0/0 |
| `slow_summary_and_cancel`（10） | `d33079f` | 168.25–173.50 | `chat_fresh` 75.75–83.59 / `summary_hot` 48.02–54.68 | `chat_fresh` 119.61–134.54 / `summary_hot` 74.04–87.80 | N/A |
| `slow_summary_and_cancel`（10） | `5A-R` | 147.25–174.00 | `chat_fresh` 80.85–87.82 / `summary_hot` 48.35–56.55 | `chat_fresh` 130.03–148.15 / `summary_hot` 65.70–116.82 | 6/9, 0/0, 0/0 |

*说明：因宿主进程经 Docker 端口映射连接 PostgreSQL/Redis，绝对延迟高于容器内直连；两版本使用完全一致环境，5A-R 原子观测未引入明显性能回退，三轮波动范围重叠。10 万行热点密钥全历史 `usage/summary` 显著慢于新密钥（约 14×），叠加 4 路并发慢汇总会拉高独立新密钥聊天延迟。*

### 取消退款延迟测量

1. **外部 DB 可见性探针（`single_in_flight_db_visibility_probe`，每轮 5 次，共 30 次）**：
   - 先证实外部 `X-Request-Id != request_logs.request_id`（全部 `true`），改用 `request_logs.id > max_id_before` 唯一关联单在途取消行；
   - 采样间隔 `5.0ms`，单次轮询通过 `docker exec -i 5ar-pg psql` 执行，固有观察开销约 `65ms`（因此全部轮次 `avg_q=1.0`，代表**外部观察上界**而非服务端精确耗时）：
     - `d33079f`：15/15 匹配，超时 0、未匹配 0，p50 `65.75–66.82 ms`、max `69.91–73.05 ms`；
     - `5A-R`：15/15 匹配，超时 0、未匹配 0，p50 `65.58–74.99 ms`、max `76.19–89.26 ms`。
2. **服务端单调时钟指标（仅 `5A-R`，从网关观测到取消至 `Complete` 成功提交返回）**：
   - 第 1 轮：`count=198`（等于 `refund=198`）、`sum_us=4347154`（均值 `21.96 ms`）、`no_start=0`、`unknown=0`；
   - 第 2 轮：`count=207`（等于 `refund=207`）、`sum_us=4378413`（均值 `21.15 ms`）、`no_start=0`、`unknown=0`；
   - 第 3 轮：`count=179`（等于 `refund=179`）、`sum_us=4343696`（均值 `24.27 ms`）、`no_start=0`、`unknown=0`。
   - *已知记录项*：`baseline_bench.py` 的 `compute_metrics_delta` 将进程累计最大值 `cancel_complete_max_us` 也作了差值计算（当轮未刷新极值时 delta 为 `0`，不可用作单轮最大值，留待后续脚本微调）。

## 五、未核实与风险点

- 本轮 `go test -race`、18 轮对照与 JobLens 回归均为开发者自测，**不等同于独立 Slice 5F 最终验收**；按 `Slice-5A-R.md` R4，冻结本地候选提交后须换未参与实现的 Agent 复核。
- 本基线为本机端口转发回环测量，不含 Neon / Upstash 跨机房网络延迟，不代表公网 Render 免费实例吞吐承诺。
- **后续依赖**：`5A-R` 仅完成并可交接 5A；**BLK-02**（5B–5E 缺失）仍需按 5B → 5C → 5D → 5E 顺序分别授权交付，最后另起独立 5F。
