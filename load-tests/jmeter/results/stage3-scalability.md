### Seckill drain benchmark

- Voucher ID: 10896892957
- N: 100000
- Elapsed seconds: 82
- TPS (completed / elapsed): 1219.51
- Deadlock delta: 0
- Final stock: 0 (expected 0)
- Valid orders: 100000 (expected 100000)
- Outbox statuses: COMPLETED=100000
- Topic: hmdp.seckill-order.v1; partitions: 12
- Running app containers: 3
- Result: **PASS**


### 与阶段 2 基线对比

| 指标 | 阶段 2 基线 | 阶段 3 | 变化 |
| --- | --- | --- | --- |
| 分区 key | voucherId | orderId | — |
| 分区数 | 6 | 12 | — |
| 消费实例 × 并发 | 1 × 6 | 3 × 6 | — |
| N | 100000 | 100000 | — |
| 耗时 | 177 s | 82 s | −54% |
| 落库 TPS | 565 | 1220 | ×2.16 |
| 死锁增量 | 0 | 0 | — |
| 库存 / 订单一致 | 是 | 是 | — |

环境：本机 Docker Desktop，MySQL 8.0.46、Kafka 3.9.2 单 Broker，2026-12-10。热点从单分区消费线程转移到 `tb_seckill_voucher` 单行行锁后，按券升序加锁未产生死锁，吞吐随实例数上升。应用日志中唯一的 ERROR 为已知的 `RDelayedQueue` 废弃提示（spec 非目标）。
