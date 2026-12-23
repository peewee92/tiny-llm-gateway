# PostgreSQL 16：十万行请求分页实测

在本地 Compose PostgreSQL 的临时数据库执行。`scripts/seed_logs.sql` 写入同一密钥的 100,000 条合成记录，每秒存在多条，以 ID 打破时间并列。`scripts/explain_logs.sql` 使用同一排序和游标位置（跳过 90,000 行），取 21 行以识别是否还有下一页。未禁用任何规划器选项；结果不代表冷缓存或其他机器的延迟。

| 测试 | 真实执行计划 | 执行时间 |
| --- | --- | ---: |
| A：移除复合索引，保留时间索引 | 时间索引扫描 + 增量排序 | 0.110 ms |
| A2：诊断，移除两个时间索引 | 顺序扫描 + Top-N 排序 | 14.211 ms |
| B：还原索引，游标分页 | 时间索引扫描 + 增量排序，读 30 行 | 0.060 ms |
| C：还原索引，偏移分页 | 时间索引扫描 + 增量排序，读 90,030 行 | 51.732 ms |
| D：诊断，只保留复合时间索引 | 复合索引直接扫描 21 行 | 0.049 ms |

在这批单密钥样本中，两个索引并存时，规划器没有选复合索引。此次结果支持的是游标分页不必逐行跳过前面的记录，不证明某一索引必然被选中。

## 原始输出

```text
BEGIN
DROP INDEX
A. Keyset without composite index
                                                                                 QUERY PLAN
-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------
 Limit  (cost=0.52..2.20 rows=21 width=136) (actual time=0.035..0.037 rows=21 loops=1)
   Buffers: shared hit=5
   ->  Incremental Sort  (cost=0.52..799.03 rows=9972 width=136) (actual time=0.034..0.035 rows=21 loops=1)
         Sort Key: created_at DESC, id DESC
         Presorted Key: created_at
         Full-sort Groups: 1  Sort Method: quicksort  Average Memory: 32kB  Peak Memory: 32kB
         Buffers: shared hit=5
         ->  Index Scan using request_logs_time on request_logs  (cost=0.29..526.49 rows=9972 width=136) (actual time=0.010..0.017 rows=30 loops=1)
               Index Cond: (created_at <= '2026-01-01 00:04:37+00'::timestamp with time zone)
               Filter: ((status_code IS NOT NULL) AND (api_key_id = 1) AND (ROW(created_at, id) < ROW('2026-01-01 00:04:37+00'::timestamp with time zone, '10001'::bigint)))
               Rows Removed by Filter: 7
               Buffers: shared hit=5
 Planning:
   Buffers: shared hit=53
 Planning Time: 0.228 ms
 Execution Time: 0.110 ms
(16 rows)

A2. Diagnostic without either time-ordered index
DROP INDEX
                                                                                 QUERY PLAN
-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------
 Limit  (cost=4059.86..4059.91 rows=21 width=136) (actual time=14.166..14.169 rows=21 loops=1)
   Buffers: shared hit=2041
   ->  Sort  (cost=4059.86..4084.79 rows=9972 width=136) (actual time=14.166..14.167 rows=21 loops=1)
         Sort Key: created_at DESC, id DESC
         Sort Method: top-N heapsort  Memory: 36kB
         Buffers: shared hit=2041
         ->  Seq Scan on request_logs  (cost=0.00..3791.00 rows=9972 width=136) (actual time=0.008..11.033 rows=10000 loops=1)
               Filter: ((status_code IS NOT NULL) AND (api_key_id = 1) AND (ROW(created_at, id) < ROW('2026-01-01 00:04:37+00'::timestamp with time zone, '10001'::bigint)))
               Rows Removed by Filter: 90000
               Buffers: shared hit=2041
 Planning:
   Buffers: shared hit=8
 Planning Time: 0.060 ms
 Execution Time: 14.211 ms
(14 rows)

ROLLBACK
B. Same keyset after restoring composite index
                                                                                 QUERY PLAN
-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------
 Limit  (cost=0.52..2.20 rows=21 width=136) (actual time=0.035..0.038 rows=21 loops=1)
   Buffers: shared hit=5
   ->  Incremental Sort  (cost=0.52..799.03 rows=9972 width=136) (actual time=0.035..0.036 rows=21 loops=1)
         Sort Key: created_at DESC, id DESC
         Presorted Key: created_at
         Full-sort Groups: 1  Sort Method: quicksort  Average Memory: 32kB  Peak Memory: 32kB
         Buffers: shared hit=5
         ->  Index Scan using request_logs_time on request_logs  (cost=0.29..526.49 rows=9972 width=136) (actual time=0.011..0.019 rows=30 loops=1)
               Index Cond: (created_at <= '2026-01-01 00:04:37+00'::timestamp with time zone)
               Filter: ((status_code IS NOT NULL) AND (api_key_id = 1) AND (ROW(created_at, id) < ROW('2026-01-01 00:04:37+00'::timestamp with time zone, '10001'::bigint)))
               Rows Removed by Filter: 7
               Buffers: shared hit=5
 Planning:
   Buffers: shared hit=38
 Planning Time: 0.186 ms
 Execution Time: 0.060 ms
(16 rows)

C. OFFSET at the same position
                                                                        QUERY PLAN
-----------------------------------------------------------------------------------------------------------------------------------------------------------
 Limit  (cost=7514.16..7515.92 rows=21 width=136) (actual time=51.664..51.667 rows=21 loops=1)
   Buffers: shared hit=4436
   ->  Incremental Sort  (cost=2.83..8348.76 rows=100000 width=136) (actual time=0.127..49.173 rows=90021 loops=1)
         Sort Key: created_at DESC, id DESC
         Presorted Key: created_at
         Full-sort Groups: 2500  Sort Method: quicksort  Average Memory: 41kB  Peak Memory: 41kB
         Pre-sorted Groups: 2  Sort Method: quicksort  Average Memory: 32kB  Peak Memory: 32kB
         Buffers: shared hit=4436
         ->  Index Scan using request_logs_time on request_logs  (cost=0.29..4458.29 rows=100000 width=136) (actual time=0.011..16.023 rows=90030 loops=1)
               Filter: ((status_code IS NOT NULL) AND (api_key_id = 1))
               Buffers: shared hit=4436
 Planning:
   Buffers: shared hit=3
 Planning Time: 0.045 ms
 Execution Time: 51.732 ms
(15 rows)

BEGIN
DROP INDEX
D. Diagnostic with only the composite ordered index
                                                                    QUERY PLAN
---------------------------------------------------------------------------------------------------------------------------------------------------
 Limit  (cost=0.42..9.40 rows=21 width=136) (actual time=0.028..0.033 rows=21 loops=1)
   Buffers: shared hit=8
   ->  Index Scan using request_logs_key_time on request_logs  (cost=0.42..4264.05 rows=9972 width=136) (actual time=0.027..0.031 rows=21 loops=1)
         Index Cond: ((api_key_id = 1) AND (ROW(created_at, id) < ROW('2026-01-01 00:04:37+00'::timestamp with time zone, '10001'::bigint)))
         Filter: (status_code IS NOT NULL)
         Buffers: shared hit=8
 Planning:
   Buffers: shared hit=8
 Planning Time: 0.106 ms
 Execution Time: 0.049 ms
(10 rows)

ROLLBACK
```
