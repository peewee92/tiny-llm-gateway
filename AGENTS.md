# tiny-llm-gateway 协作规则

## 工作方式
- 按 ROADMAP.md 的阶段交付。阶段 0 验收后必须等待用户确认，才能开始阶段 1。
- 编码前给出三行：目标行为、明确不做、验收命令。接口变化先改 api/openapi.yaml。
- 同一错误连续修复两轮未通过时停止，报告根因、已排除因素和两个备选方案。
- 阶段结束按四段汇报：已实现、复杂度审计、真实验证结果、未核实与风险点。
- 审计包含 git diff --stat 和新增文件。未执行的检查不得说成通过。

## 边界
- Go 1.22+ 单一可执行文件。使用 net/http、log/slog、embed，不用应用框架或 ORM。
- 直接依赖仅限标准库、github.com/jackc/pgx/v5、github.com/redis/go-redis/v9、
  github.com/pressly/goose/v3 和 golang.org/x/sync/singleflight。按需引入。
- cmd/server 负责启动退出；internal 下的 config、httpapi、store、ratelimit、
  moderation、upstream 分别负责配置、接口、持久化、限流、关键词和上游。
- web 只用原生 HTML/JS，禁止 React、Vite、npm；脚本和说明放 scripts、docs。
- PostgreSQL 只建 api_keys、credit_ledger、request_logs 三张表，不另建迁移表。
- 不做支付回调、注册、OAuth 或多租户后台。不得向仓库或日志写入密钥和原始消息。
- JobLens 仓库零改动，独立联调脚本放在本网关。禁止擅自调用真实模型或发布。
- 公网只用模拟上游，临时会话隔离；真实验收单独授权、一条样例、禁重试与切换。

## 行为红线
- 鉴权、限流、内容检查、幂等检查后才可预扣。拦截、重放、拒绝和降级不扣积分。
- 每笔计费请求预扣 5 分。总词元数每 1000 个计 1 分，向上取整，多退少补。
- 积分使用 BIGINT；余额不得为负，记录未收差额。余额变动与流水同一短事务提交。
- 严禁在数据库事务中调用上游。每笔预扣只允许一个终态：结算或全额退款。
- 最终失败、流式取消或用量缺失全退一次；真实调用占用的日配额不返还。
- 日配额按每次真实转发计数，切换前重查；真实用尽返回 429，仅演示允许模拟降级。
- 所有外部 I/O 传递上下文。断开立即取消上游并关闭响应体，持久化另设短时限。
- 不用 http.Client.Timeout 截断长流；用 Transport.ResponseHeaderTimeout 控制等头时间。
- 仅首字节前遇 429、5xx 或首包超时可切换一次。已开始输出绝不重试。
- 取消记 499；取消或用量缺失时 usage_status=unknown，两个词元字段为 NULL，不能填零。

## 验收
- 提交前执行 gofmt、go vet ./...、go test ./... 和 git diff --check。
- 阶段 1 起用 PostgreSQL 16、Redis 7 和 go test -race ./... 做集成及并发验证。
- 先测试模拟上游；测试必须覆盖重复请求、结算与退款互斥、并发限额和取消。
- 演示、联调、性能和持续集成结论只取实际结果。
