# 秒杀链路修复：故障演练报告

- 日期：2026-12-10
- 分支：`feat/seckill-reconcile-audit`（阶段 1–5 及补充修复 F1–F7 全部合入）
- 环境：本地 Compose `hm-dianping-dev`。MySQL 8.0.46，Kafka 3.9.2 单 broker（12 分区），Redis 6.2 一主两从加 3 个 Sentinel，单应用实例
- 设计与验收依据：[docs/seckill-chain-fix-spec.md](../seckill-chain-fix-spec.md)，见“故障演练”和“演练中发现的补充修复”两节

## 结论

| 演练 | 结果 | 要点 |
| --- | --- | --- |
| 1 数据库挂起 30 s（`pause`） | 通过 | 3 万条全部落库，`MANUAL_REVIEW` 增量 0，库存归零 |
| 1b 数据库停止 30 s（`stop`） | 通过 | 3 万条全部落库，`MANUAL_REVIEW` 增量 0，消费重试 24 次 |
| 1c 数据库停止 90 s（`stop`） | 通过 | 6 万条全部落库，`MANUAL_REVIEW` 增量 0，消费重试 45 次 |
| 2 Redis 主节点故障 | 通过（第二次执行） | 1978 个 `PROCESSING` 全部落库，无丢失、无虚假成功，库存差额 0 |
| 3 两个副本全部停止 | 通过 | 100/100 返回 `UNKNOWN`（“抢购结果未确认”），Redis 库存不变 |
| 告警 | 部分现场触发 | 4 条现场触发，其余由 promtool 规则单元测试覆盖，见下文 |

演练暴露了 6 个问题（F1–F6），均已修复并复验。另补充了规则单元测试（F7）。

## 演练 1：数据库中断

工具：`load-tests/drain/seckill-drain-bench.sh`。脚本先把 N 条 PENDING outbox 事件直接写入 MySQL，再计时排空，排空期间注入故障。

| 变体 | 券 | N | 故障 | 结果 |
| --- | --- | --- | --- | --- |
| 1 | 9200000001 | 30000 | `docker pause mysql` 30 s | 30000 COMPLETED；订单 30000；库存 0；`MANUAL_REVIEW` 前后均为 0 |
| 1b | 9200000002 | 30000 | `docker compose stop mysql` 30 s | 同上；`seckill_consumer_retries_total{exception="CannotCreateTransactionException"}` = 24；`seckill_dlt_unrecoverable` = 0 |
| 1c | 9200000003 | 60000 | `docker compose stop mysql` 90 s | 60000 COMPLETED；订单 60000；库存 0；无 `MANUAL_REVIEW`；重试 45 次 |

观察：

- `pause` 冻结了 MySQL 进程，但 TCP 连接仍然保持，所以 JDBC 调用挂起而不是失败，不会走重试路径。因此 spec 要求同时执行 `pause` 和 `stop` 两种变体。连接没有设置 socket 超时，挂起时长可能不受控，留作后续观察项。
- 1c 中压测脚本的进度轮询本身也连 MySQL，故障期间退出了。应用侧排空不受影响，结果在恢复后直接查库确认。
- 90 s 中断期间，`increase(seckill_consumer_retries_total[5m])` 峰值为 44.5，未超过 `SeckillConsumerRetrying` 的阈值 50，告警未触发。退避上限下，单实例约需 2 分钟以上的中断才会越过阈值。阈值保持不变，由规则单元测试覆盖。

## 演练 2：Redis 主节点故障

工具：`scripts/drills/seckill-order-drill.sh`，应用使用 `scripts/drills/compose.drill.yaml` 覆盖配置（关闭限流）。参数为 2000 用户、20 并发、库存 2000。下单开始 5 s 后 `kill` 当时的主节点，30 s 后再 `start`。

- **第一次（kill node-1）无效**：1979 个请求返回“资格令牌无效或已过期”。原因是 Git Bash 下逐用户 curl 较慢，预取 2000 个令牌加上下单的总时长超过了令牌默认 TTL 30 s，没有走到受理路径。处理方式：演练 override 中把 `HMDP_SECKILL_ACCESS_TOKEN_TTL_SECONDS` 放宽到 600。这次 Sentinel 已把 node-3 选为新主。
- **第二次（kill node-3）通过**：

  ```text
  PROCESSING: 1978            business failure 服务器异常: 22
  PROCESSING / persisted: 1978   PROCESSING LOST: 0   Only in Redis: 0
  Stock: Redis 22 + active orders 1978 + manual review 0 - initial 2000 = 0
  ```

  22 个失败集中在故障后约 3 s 内，全部是 `RefreshTokenInterceptor` 读取登录态时 `Redis command timed out`。这些请求在进入秒杀受理前就失败了，没有虚假成功。Sentinel 切回 node-1 后下单恢复。由于故障窗口很短，受理路径本身没有遇到超时，所以这次没有出现 `UNKNOWN`。

## 演练 3：无副本拒写

参数为 100 用户、20 并发、库存 100，使用 `--prefetch-tokens --expect-unchanged-stock`。先预取全部令牌，然后停止 node-2 和 node-3，再下单；60 s 后恢复副本。

```text
UNKNOWN: 100
Redis stock: initial 100, final 100
No-replica check: UNKNOWN 100/100; Redis stock unchanged == STOCK: PASS
```

- `min-replicas-to-write 1` 使受理脚本的写入被拒绝，接口返回“抢购结果未确认”，Redis 库存不变。
- 登录态 TTL 刷新同样被拒写，但 F3 修复后请求不再返回 500。
- `seckill.accept.replica_unconfirmed` 保持为 0，原因是写入在 `WAIT` 之前就被拒绝，走的不是“写入成功但副本未确认”这条路径。所以 `SeckillReplicaUnconfirmed` 在这个场景下不会触发，属于预期行为。

## 告警验证

| 告警 | 现场触发 | 规则单元测试 | 说明 |
| --- | --- | --- | --- |
| `SeckillOrderDeadLettered` | 是 | 是 | 向主 topic 写入一条非法 JSON；依赖 F5 的预注册，重启后的第一条也能看到 |
| `SeckillDeadLetterUnrecoverable` | 是 | 是 | 向 DLT 写入一条垃圾记录 |
| `SeckillDeadLetterRetrying` | 是 | 是 | DLT 中滞留的旧测试消息（`DatabaseStockMismatchException`）原地重试时触发；F6 修复后，垃圾记录不再误触发 |
| `SeckillConsumerRetrying` | 否 | 是 | 90 s 中断峰值 44.5 < 50，见演练 1c |
| `SeckillReplicaUnconfirmed` | 否 | 是 | 演练 3 的写入在 `WAIT` 之前被拒绝；需要副本延迟超过 50 ms 的场景才能触发 |
| `SeckillOutboxResendSuppressed` | 否 | 是 | 积压超过 1 万条且持续 10 分钟，集成测试 `积压时的重投控制` 覆盖其行为 |
| `SeckillAuditDeferred` | 否 | 是 | 需要构造连续 3 次推迟，单元测试覆盖其行为 |
| `SeckillReconcileAborted` | 否 | 是 | 需要构造 relay 不响应暂停，单元测试覆盖其行为 |

规则单元测试 `docker/monitoring/rules/hm-dianping.test.yml` 为每条告警各写了触发和不触发两类用例，`promtool test rules` 全部通过。做过一次变异检查：把 `SeckillConsumerRetrying` 的阈值改成 500 后，对应用例会失败。

此外，`KafkaConsumerLagHigh` 原先一直误报。原因是集成测试的消费组在主 topic 上留下了 19 万积压（F2）。删除该消费组后告警恢复正常。

## 演练中发现并已修复的问题

| 编号 | 问题 | 修复 |
| --- | --- | --- |
| F1 | DLT 原地重试没有指标和告警 | `seckill.dlt.retries{exception}` 加告警 `SeckillDeadLetterRetrying` |
| F2 | 全上下文测试消费 dev 环境的真实 topic | `hmdp.kafka.listeners.auto-startup`，测试中设为 false |
| F3 | Redis 拒写时所有登录请求返回 500 | TTL 刷新改为尽力而为，WARN 日志限频 |
| F4 | 演练 3 无法在停副本前取得令牌 | 脚本增加 `--prefetch-tokens` 和 `--expect-unchanged-stock` |
| F5 | `seckill.consumer.dlt` 按需注册，第一次增长看不到 | 启动时以 0 预注册 |
| F6 | F1 的计数包含第一次失败，不可重试的记录也会误触发告警 | 只统计 `deliveryAttempt >= 2` |
| F7 | 无法现场触发的告警缺少回归保护 | promtool 规则单元测试 |

人工处理记录：DLT 消费组 `hmdp-seckill-order-dlt` 被旧测试消息卡住（这些消息来自已删除的压测券，不对应真实订单）。停止应用后，把该消费组的 offset 重置到最新，并删除测试消费组 `hmdp-batch-mapper-integration-test`。

## 清理

- 已删除演练券 9200000001–9200000003 和 10896892958–10896892960 在 MySQL 中的数据（券、秒杀券、订单、outbox）。
- 已删除这些券的 Redis key 和活动券注册表成员，以及 4106 个 `login:token:drill-*` 临时登录态。
- 已删除演练临时目录（其中包含令牌和响应文件）。
- 演练结束后，应用已恢复为不带 override 的普通配置，Redis 为一主两从。
