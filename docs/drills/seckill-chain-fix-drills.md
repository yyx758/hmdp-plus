# 秒杀链路修复：故障演练报告

- 日期：2026-12-10
- 分支：`feat/seckill-reconcile-audit`（阶段 1–5 及补充修复 F1–F10 全部合入）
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
| 1d 数据库停止 180 s（`stop`） | 通过 | 8 万条全部落库，`MANUAL_REVIEW` 增量 0；`SeckillConsumerRetrying` 触发 |
| 4 副本间歇暂停（复制确认超时） | 通过 | 1369 个 `UNKNOWN` 与 1631 个 `PROCESSING` 全部落库；`SeckillReplicaUnconfirmed` 触发 |
| 5 消费积压、凭证滞留、对账放弃 | 通过 | 积压 12050 条；三条告警触发；恢复后无重复订单 |
| 告警 | 全部现场触发 | 本 spec 新增的 8 条秒杀告警都在演练中现场触发过，并有规则单元测试 |

演练暴露了 9 个问题（F1–F6、F8–F10），均已修复并复验。另补充了规则单元测试（F7）。全部演练、告警和压测已在最终代码上重新执行一遍，见“HEAD 复验”一节。

## 演练 1：数据库中断

工具：`load-tests/drain/seckill-drain-bench.sh`。脚本先把 N 条 PENDING outbox 事件直接写入 MySQL，再计时排空，排空期间注入故障。

| 变体 | 券 | N | 故障 | 结果 |
| --- | --- | --- | --- | --- |
| 1 | 9200000001 | 30000 | `docker pause mysql` 30 s | 30000 COMPLETED；订单 30000；库存 0；`MANUAL_REVIEW` 前后均为 0 |
| 1b | 9200000002 | 30000 | `docker compose stop mysql` 30 s | 同上；`seckill_consumer_retries_total{exception="CannotCreateTransactionException"}` = 24；`seckill_dlt_unrecoverable` = 0 |
| 1c | 9200000003 | 60000 | `docker compose stop mysql` 90 s | 60000 COMPLETED；订单 60000；库存 0；无 `MANUAL_REVIEW`；重试 45 次 |

观察：

- `pause` 冻结了 MySQL 进程，但 TCP 连接仍然保持，所以 JDBC 调用挂起而不是失败，不会走重试路径。因此 spec 要求同时执行 `pause` 和 `stop` 两种变体。连接没有设置 socket 超时，挂起时长可能不受控，经决定保持现状，不配置 socket 超时（见 spec“已定决策”）。
- 1c 中压测脚本的进度轮询本身也连 MySQL，故障期间退出了。应用侧排空不受影响，结果在恢复后直接查库确认。
- 90 s 中断期间，`increase(seckill_consumer_retries_total[5m])` 峰值为 44.5，未超过 `SeckillConsumerRetrying` 的阈值 50，告警未触发。退避上限下，单实例约需 2 分钟以上的中断才会越过阈值。
- 1d（券 9200000004，N=80000，`stop` 180 s，22:10:54–22:13:57）：80000 COMPLETED；订单 80000；库存 0；重试 85 次；`SeckillConsumerRetrying{exception="CannotCreateTransactionException"}` 触发。阈值保持不变：短于约 2 分钟的中断能自愈，不需要人工介入。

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

## 演练 4：副本间歇暂停（复制确认超时）

目的：让写入被主节点接受，但 `WAIT` 在 50 ms 内拿不到副本确认。做法是在下单期间循环执行 12 次：`docker pause` 两个副本 8 s，再 `unpause` 3 s。8 s 短于 `min-replicas-max-lag 10`，所以主节点仍接受写入。参数为 3000 用户、20 并发、库存 3000，使用 `compose.drill.yaml`。

```text
PROCESSING: 1631    UNKNOWN: 1369
PROCESSING / persisted: 1631   UNKNOWN / persisted: 1369   LOST: 0   Only in Redis: 0
Stock: Redis 0 + active orders 3000 + manual review 0 - initial 3000 = 0
seckill_accept_replica_unconfirmed_total 1369
```

复制确认超时的请求返回 `UNKNOWN`，不是虚假成功。由于写入实际已在主节点生效，这些订单最终都正常落库。`SeckillReplicaUnconfirmed` 先进入 pending，再转为 firing。

## 演练 5：消费积压、凭证滞留与对账放弃

叠加 `scripts/drills/compose.alerts.yaml` 启动应用，该文件做三件事：

- 用 F2 的开关关闭消费者；
- 把 SENT 复查周期改为 30 s；
- 把库存审计改为每 20 s 一次，并配置运维令牌（从环境变量读取）。

然后：

1. 用排空工具写入 12000 条 outbox 事件（券 9200000005）。Relay 全部发出，主 topic 积压达到 12050，超过 `resend-max-lag` 10000。
2. 用演练脚本为 50 个用户下单（券 10896892962）。受理凭证因消费者停止而无法闭环。
3. 用伪造的 owner 占住该券的 `seckill:{v}:handoff:lease`，模拟持有租约的实例假死。然后调用 F8 新增的 `POST /internal/seckill-orders/vouchers/{v}/reconcile`。接口等待 30 s 后返回 `ABORTED`，闸门被释放。

结果：

- `SeckillOutboxResendSuppressed` 持续 10 分钟后 firing。
- `SeckillAuditDeferred` firing：券 10896892962 被连续推迟 30 次。
- `SeckillReconcileAborted` firing。
- `KafkaConsumerLagHigh` 和 `SeckillOutboxBacklog` 也按预期 firing。

恢复：删除伪造的租约，以普通配置重建应用，消费者启动。

- 12000 和 50 条全部 COMPLETED。
- 订单数、去重订单 ID 数、去重用户数分别为 12000/12000/12000 和 50/50/50，没有重复订单；库存为 0。
- 未闭环凭证为 0，积压为 0。
- 再用运维令牌调用对账接口返回 `COMPLETED`，Redis 库存 0、购买集合 50，与 MySQL 一致。
- 鉴权：错误令牌返回 403（F9 修复后），未登录返回 401，未配置令牌返回 404。

## HEAD 复验（2026-12-11）

为确认最终代码的行为，把全部演练、告警注入和压测在最终代码上重新执行了一遍。应用镜像从 `737cd1c` 构建（之后的 `753cfa0` 只改了监控目录与文档，不涉及应用代码）。单元测试与集成测试在 `1cfc59f` 上重跑：254 个，0 失败。

| 项目 | 券 | 结果 |
| --- | --- | --- |
| 演练 1：MySQL `pause` 30 s | 9200000006 | 30000 COMPLETED，订单 30000（去重 30000），库存 0，`MANUAL_REVIEW` 0 → 0 |
| 演练 1d：MySQL `stop` 180 s | 9200000007 | 80000 COMPLETED，订单 80000（去重 80000），库存 0，`MANUAL_REVIEW` 0；重试 82 次，`SeckillConsumerRetrying` 触发 |
| 死信告警注入 | — | 毒消息、垃圾 DLT 记录、无对应订单的 DLT 记录：`SeckillOrderDeadLettered`、`SeckillDeadLetterUnrecoverable`、`SeckillDeadLetterRetrying` 触发；`seckill_dlt_retries_total` 只有 `IllegalStateException` 序列，垃圾记录没有计入（F6） |
| 演练 2：kill 主节点 node-1 | 10896892963 | 1980 个 `PROCESSING` 全部落库，20 个“服务器异常”，LOST 0，库存差额 0 |
| 演练 3：停止两个副本 | 10896892964 | 100/100 `UNKNOWN`，Redis 库存不变 |
| 演练 4：副本间歇暂停 | 10896892965 | 1845 `PROCESSING` + 1155 `UNKNOWN` 全部落库，库存差额 0；`replica_unconfirmed` = 1155，`SeckillReplicaUnconfirmed` 触发 |
| 演练 5：积压、凭证滞留、对账放弃 | 9200000009、9200000010、10896892968 | 积压 24050；占住租约时对账等待 31 s 后返回 `ABORTED`；错误令牌 403，未登录 401；`SeckillAuditDeferred`（推迟 25 次）、`SeckillReconcileAborted`、`SeckillOutboxResendSuppressed` 触发；释放租约后返回 `COMPLETED`；恢复普通配置后 12000/12000/50 全部落库，无重复订单，库存 0，未闭环凭证 0，积压 0，Redis 购买集合 50；普通配置下接口 404 |
| 排空压测，1 实例 × 6 并发，12 分区 | 9200000011 | N=100000，204 s，490 TPS，死锁 0，库存与订单一致 |
| 排空压测，3 实例 × 6 并发，12 分区 | 9200000012 | N=100000，81 s，1235 TPS，是阶段 2 基线 565 TPS 的 2.18 倍，满足 2 倍目标；死锁 0，库存与订单一致；每个实例分到 4 个分区 |

说明：

- 单实例 490 TPS 低于阶段 2 基线 565 TPS。基线是 6 分区、按 voucherId 分区；现在是 12 分区、按 orderId 分区，热点转移到 `tb_seckill_voucher` 单行行锁。吞吐靠多实例扩展，验收目标按 3 实例对比基线。
- 复验期间 Docker Desktop 中途停止过一次，重启后发现 F10：Prometheus 加载规则失败并反复重启。修复后重新执行了演练 5。
- 演练 5 的前两次尝试无效，原因在外层包装脚本：全局导出了 `MSYS_NO_PATHCONV=1`，Git Bash 不再转换路径，Windows 版 curl 无法写入 `/tmp` 下的响应文件。这和应用代码无关。修正包装脚本后第三次通过。前两次尝试服务端已建好券 10896892966 和 10896892967，这两张券已在清理时一并删除。
- 清理：上表所有券以及 10896892966、10896892967 在 MySQL 中的数据和 Redis key 都已删除（共删除 key 38 个、`login:token:drill-*` 5208 个），演练临时目录已删除。另外，阶段 3 压测券 10896892957 在活动券注册表里还有残留成员和 handoff 租约 key，也已一并删除。之后应用恢复为普通配置的单实例，Redis 为 node-1 主、node-2 和 node-3 从，主消费组和 DLT 消费组积压为 0，Prometheus ready。

## 阶段 6 演练：切换后自动重建（2026-12-12）

验证 spec 阶段 6 的 6.9：下单压测中 kill Redis 主节点，S2 检测切换并自动重建进行中的券。应用使用 `scripts/drills/compose.drill.yaml` 覆盖配置，镜像包含 S1（`6e6f6f4`）与 S2（未提交的工作区）。参数与演练 2 相同：2000 用户、20 并发、库存 2000，下单开始 5 s 后 kill 当时的主节点 node-2，30 s 后 start。券 10896892969。

时间线（UTC）：

| 时间 | 事件 |
| --- | --- |
| 16:06:20 | 开始下单 |
| 约 16:06:24 | kill node-2 |
| 16:06:27–28 | 20 个“服务器异常”（与演练 2 相同，为切主期间登录态读取超时，发生在受理之前） |
| 16:06:30.133 | `SeckillRedisFailoverWatcher` 检测到 `master_replid` 变化（Sentinel 选出 node-3），活跃券 1 张，kill 后约 6 s |
| 16:06:30.760 | 对账重建 `COMPLETED`：MySQL 库存 1920，在途预留 0，重建后 Redis 库存 1920、购买人 80，用时约 0.6 s |
| 16:06:31 | 6 个请求返回“秒杀数据正在恢复，请稍后重试”（重建期间的恢复闸门） |
| 16:06:50 | start node-2，作为副本重新加入 |
| 16:09:01 | 最后一个请求 |

```text
PROCESSING: 1974    服务器异常: 20    秒杀数据正在恢复: 6
PROCESSING / persisted: 1974   PROCESSING LOST: 0   Only in Redis: 0
Stock: Redis 26 + active orders 1974 + manual review 0 - initial 2000 = 0
```

对照 6.9 验收标准：

- 切换后 30 s 内检测并重建 `COMPLETED`：通过（约 6 s 检测，0.6 s 完成）。
- `seckill_reconcile_failover_total{outcome="completed"}` 加一（0 → 1），`outcome="failed"` 与 `seckill_reconcile_aborted_total` 为 0：通过。
- 库存一致：Redis 库存 26 = MySQL 库存 26；购买人集合 1974 = 订单数 1974 = 去重用户数 1974；handoff 为空，恢复闸门已解除：通过。
- 返回 `PROCESSING` 的订单全部 `COMPLETED`（1974），`FAILED` 0，`MANUAL_REVIEW` 增量为 0（演练前后都是 1 条与本次无关的遗留记录）：通过。

说明：这次切换没有丢失 Redis 写入（Only in Redis 0，重建时在途预留为 0），Redis 库存没有虚高，因此 S1 的“库存不足判失败”路径没有被触发，`seckill_order_failed_total` 保持 0。S1 由集成测试 `SeckillOrderInsufficientStockIntegrationTest` 覆盖（库存 1、两单：一单完成、一单失败）。

## 测试计划逐项追溯

下表把 spec“测试计划与验收标准”中的每个用例对应到具体证据。测试结果先在提交 `9193287` 上取得，又于 2026-12-10 在 `1cfc59f`（工作区干净）上重跑一遍：254 个测试，0 失败、0 错误、0 跳过。`1cfc59f` 之后只改过本报告。

| 用例 | 阶段 | 证据 | 结果 |
| --- | --- | --- | --- |
| 批内一条冲突 | 1 | `SeckillOrderKafkaIsolationIntegrationTest.oneConflictingRecordGoesToDltAloneWhileTheRestPersist` | 通过 |
| 数据库短暂中断 | 1 | `…IsolationIntegrationTest.transientFailureRetriesInPlaceWithoutManualReview`；演练 1/1b/1c/1d | 通过 |
| 毒消息 | 1 | `…IsolationIntegrationTest.poisonMessageGoesToDltByteForByteAndPartitionKeepsFlowing`；现场注入 | 通过 |
| 去掉类型头 | 1 | `…IsolationIntegrationTest.messageWithoutTypeHeaderIsConsumed` | 通过 |
| DLT 处理失败 | 1 | `…IsolationIntegrationTest.failingDeadLetterIsRetriedInPlaceAndNeverRepublished`；`SeckillDeadLetterRetrying` 现场触发 | 通过 |
| 分区与死锁 | 3 | 排空压测：3 实例 12 分区 1220 TPS，无死锁，库存与订单一致（`load-tests/jmeter/results/stage3-scalability.md`） | 通过（≥ 基线 2 倍） |
| 积压时的重投控制 | 3 | `SeckillOrderOutboxResendIntegrationTest.defersSentWhileLagIsHighThenResendsWithoutDuplicateOrders`；演练 5 | 通过 |
| 主节点故障 | 4 | 演练 2（第二次） | 通过 |
| 无副本拒写 | 4 | 演练 3 | 通过 |
| Cluster 兼容 | 4 | `SeckillLuaClusterCompatibilityTest.scriptsDoNotConstructSeckillKeys`、`autoIssueKeysShareVoucherHashtagAndFollowScriptOrder` | 通过 |
| key 迁移 | 4 | `SeckillRedisKeyMigrationIntegrationTest.forwardIsReentrantAndReverseRestoresEverything`；`SeckillRedisKeyMigrationRunnerTest`（4 个）；dev Redis 已实际迁移 | 通过 |
| 自动发券一致性 | 4 | `SeckillAcceptanceScriptsIntegrationTest.manualAndAutomaticCreateSameAcceptanceKeys`；`SeckillLuaClusterCompatibilityTest.autoIssueKeysShareVoucherHashtagAndFollowScriptOrder` | 通过 |
| 新券可见性 | 2 | `SeckillOrderHandoffRelayVisibilityIntegrationTest.seesVoucherAddedAfterInitialRegistryRefreshWithinOneSecond` | 通过 |
| 并发对账 | 5 | `SeckillOrderReconciliationIntegrationTest.concurrentConsumerProducesConsistentRebuild`；演练 5 中接口返回 `COMPLETED`，结果一致 | 通过 |
| 审计隔离 | 5 | `SeckillInventoryAuditServiceTest.deferralsAreIsolatedLoggedAndReset`；演练 5 中 `SeckillAuditDeferred` 触发 | 通过 |

## 附录步骤逐项验证

下表逐条对照 spec“附录：分阶段实施细则”和“演练中发现的补充修复”中每一步的验收标准。

- 单元测试和集成测试：引用 `1cfc59f`（工作区干净）上重跑的全量 surefire 报告，所列测试类的失败数和错误数均为 0。同一次运行中 `promtool check rules`（17 条）与 `promtool test rules` 均为 SUCCESS，dev 主消费组和 DLT 消费组积压为 0，没有测试消费组残留，`bash -n` 通过。
- 环境检查：在 HEAD 对应的 dev 环境中重新执行，日期为 2026-12-10。

| 步骤 | 验收标准要点 | 证据 | 结果 |
| --- | --- | --- | --- |
| 2.1 I1 | compose 配置有效；`metadata.version` 为 3.9-IV0；数据目录下有分区 | `docker compose config -q` 通过；`FinalizedVersionLevel: 3.9-IV0`；`/var/lib/kafka/data` 下有 12 个 `hmdp.seckill-order.v1-*` 目录 | 通过 |
| 2.2 O1 | 两线程认领不相交，25 + 15 = 40 | `SeckillOrderOutboxClaimIntegrationTest.concurrentClaimsAreDisjointAndCoverDispatchableRows`；`SeckillOrderOutboxRelayTest.dispatchesClaimedEvents` | 通过 |
| 2.3 H1 | 同步器 ZADD 的 member 与 score | `SeckillVoucherRedisSynchronizerTest.newVoucherSynchronizesInitialStockAndCompleteMetadata` 等 5 个 | 通过 |
| 2.4 H1 | 新券 1 s 内进入 Outbox | `SeckillOrderHandoffRelayVisibilityIntegrationTest.seesVoucherAddedAfterInitialRegistryRefreshWithinOneSecond` | 通过 |
| 2.5 H2 | 他人持有租约时跳过；两实例不同时处理同一券 | `SeckillOrderHandoffRelayTest.leaseHeldByAnotherOwnerSkipsVoucher`、`twoInstancesDoNotProcessTheSameVoucherConcurrently`；演练 5 中伪造租约使对账放弃 | 通过 |
| 2.6 | 闸门存在时不调用 `findFirst`，写入 paused | `SeckillOrderHandoffRelayTest.recoveryGatePausesVoucher` | 通过 |
| 2.7 | 基线报告字段齐全 | `load-tests/jmeter/results/stage2-baseline.md`：6 分区、1 实例、N=100000、177 s、565 TPS、死锁 0、库存一致 | 通过 |
| 3.1 K5 | key 为 orderId | `SeckillOrderKafkaProducerTest.usesOrderIdAsKey` | 通过 |
| 3.2 K5 | 多券批次按 voucherId 升序扣库存 | `VoucherOrderPersistenceServiceTest.locksStockRowsInAscendingVoucherOrder` | 通过 |
| 3.3 K5 | 12 个分区 | `kafka-topics.sh --describe`：`PartitionCount: 12` | 通过 |
| 3.4 K6 | 重投间隔配置生效 | `application.yaml`：`sent-recheck-seconds` 默认 300；演练 5 中通过环境变量改为 30 后，抑制计数随之出现 | 通过 |
| 3.5 K6 | 积压计算与失败路径 | `SeckillOrderConsumerLagMonitorTest.sumsAllTopicPartitionsIncludingUncommittedOnes`、`queryFailureMakesLagUnknown` | 通过 |
| 3.6 K6 | 积压期间不重投，恢复后无重复 | `SeckillOrderOutboxResendIntegrationTest.defersSentWhileLagIsHighThenResendsWithoutDuplicateOrders`；演练 5：12000/12000 无重复 | 通过 |
| 3.7 K6 | 达到上限转人工，未达上限发送并计数 | `SeckillOrderOutboxRelayTest.movesExhaustedSentRowsToReviewEvenDuringHighLag`、`resendsBelowLimitWhenLagIsUnknown`、`suppressesOnlySentRowsWhenLagIsHigh` | 通过 |
| 3.8 / 5.4 | `promtool check rules` | 17 条规则，SUCCESS | 通过 |
| 3.9 | 库存一致，死锁 0，TPS 高于基线 | `stage3-scalability.md`：1220 TPS（2.16 倍，满足已定的 2 倍目标），死锁 0，库存一致 | 通过 |
| 4A.1 / 4A.2 | 全量测试与新测试通过 | 254/254 通过，其中包括 `SeckillLuaClusterCompatibilityTest`、`SeckillOrderReceiptServiceTest.terminalAndCleanupUseVoucherScopedKeys` | 通过 |
| 4A.3 R3 | 两个脚本写入的 key 集合相同，`autoIssued` 正确 | `SeckillAcceptanceScriptsIntegrationTest.manualAndAutomaticCreateSameAcceptanceKeys`；`SeckillAcceptedOrderAuditServiceTest.auditsEachVoucherAndPreservesAutoIssued` | 通过 |
| 4A.4 | 状态查询的三种情况（MySQL 优先、新 key、旧 hash） | `VoucherOrderSeckillTimeTest.returnsCompletedOrderFromMysql`、`mysqlMissChecksVoucherReceiptThenLegacyReceipt`、`mysqlMissWithoutVoucherIdDoesNotReadEitherReceipt` 等；`VoucherOrderStatusControllerTest.forwardsOptionalVoucherId` | 通过 |
| 4A.5 | 两张券各自的审计 ZSet 都被处理 | `SeckillAcceptedOrderAuditServiceTest.auditsEachVoucherAndPreservesAutoIssued`；`SeckillReceiptVoucherRegistryTest` | 通过 |
| 4B.1 R1 | `min-replicas-to-write` 为 1 | 三个节点 `CONFIG GET` 均返回 1 | 通过 |
| 4B.2 R1 | WAIT 三种分支；告警写入规则 | `SeckillAcceptanceRedisExecutorTest`（3 个）；`VoucherOrderSeckillTimeTest.insufficientReplicasReturnsUnknownAndCountsIt`、`noReplicasWriteRejectionIsUnconfirmed`；`SeckillReplicaUnconfirmed` 已写入规则并在演练 4 中触发 | 通过 |
| 4B.3 | `mysql-outbox` 券走同步 Outbox | `VoucherOrderSeckillTimeTest.mysqlOutboxVoucherUsesSynchronousOutbox`、`redisHandoffModeDoesNotCallOutboxOnRequestThread` | 通过 |
| 4C.1 | 正向迁移逐项相等、幂等，反向迁移可恢复，期间闸门生效 | `SeckillRedisKeyMigrationIntegrationTest.forwardIsReentrantAndReverseRestoresEverything`；dev Redis 已实际迁移，标记为 1 | 通过 |
| 4C.2 | 初始化器与 4B 一致 | `git diff d0f31c5 HEAD` 中该文件只新增了 `@Order(HIGHEST_PRECEDENCE + 1)` 及其 import；`SeckillVoucherStockInitializerTest` 通过 | 通过 |
| 4C.3 | 迁移工具单元测试 | `SeckillRedisKeyMigrationRunnerTest`（4 个） | 通过 |
| 5.1 A1 | 并发对账结果一致 | `SeckillOrderReconciliationIntegrationTest.concurrentConsumerProducesConsistentRebuild`；`SeckillOrderReconciliationServiceTest`（9 个） | 通过 |
| 5.2 A2 | 审计按券隔离；第 3 次推迟时 ERROR 且 gauge 为 3 | `SeckillInventoryAuditServiceTest.deferralsAreIsolatedLoggedAndReset`；演练 5 告警触发 | 通过 |
| 5.3 A2 | 数量一致时不 SSCAN，不一致时找出差异 | `SeckillInventoryAuditServiceTest.equalCountsAvoidScanAndUserQuery`、`differingCountsReportMissingAndExtra` | 通过 |
| F1 | 单元测试；规则检查；演练触发 | `SeckillConsumerMetricsTest`；promtool；`SeckillDeadLetterRetrying` 现场触发 | 通过 |
| F2 | 全量测试不影响 dev 消费组 | 最终全量运行后：不存在测试消费组 `hmdp-batch-mapper-integration-test`；`hmdp-seckill-order` 和 `hmdp-seckill-order-dlt` 的积压均为 0 | 通过 |
| F3 | `EXPIRE` 失败时请求继续 | `RefreshTokenInterceptorTest.continuesWithUserWhenTtlRefreshFails`；演练 3 中无 500 | 通过 |
| F4 | `bash -n`；演练 3 按此执行 | `bash -n` 通过；演练 3 使用了 `--prefetch-tokens` | 通过 |
| F5 | 两个序列预注册为 0；首条毒消息触发告警 | `SeckillConsumerMetricsTest.deadLetterCountersExistAtZeroBeforeAnyDeadLetters`；重启后首条毒消息即触发 `SeckillOrderDeadLettered` | 通过 |
| F6 | 第 1 次投递不计数；垃圾 DLT 记录不误报 | `SeckillConsumerMetricsTest.dltRetriesCountTheUnwrappedExceptionWithoutCountingDeadLetters`；现场注入垃圾记录后没有出现重试序列 | 通过 |
| F7 | `promtool test rules` | SUCCESS；变异检查（阈值改成 500）后用例失败 | 通过 |
| F8 | 控制器与服务测试；现场返回 `ABORTED` 并触发告警 | `SeckillManualReviewControllerTest`（5 个）；`SeckillOrderReconciliationServiceTest.alreadyRunningWhenRecoveryGateIsNotAcquired` 等；演练 5 | 通过 |
| F9 | 403/404 保留，其它异常行为不变；现场错误令牌返回 403 | `WebExceptionAdviceTest`（3 个）；现场 403、401、404 | 通过 |
| F10 | 规则目录只含规则文件；promtool 检查与测试通过；Prometheus 重启后加载全部规则 | `rules/` 下只有 `hm-dianping.yml`；`check rules` 17 条 SUCCESS，`test rules` SUCCESS；重启后 ready，`/api/v1/rules` 返回 17 条告警规则 | 通过 |

## 告警验证

| 告警 | 现场触发 | 规则单元测试 | 触发方式 |
| --- | --- | --- | --- |
| `SeckillOrderDeadLettered` | 是 | 是 | 向主 topic 写入一条非法 JSON；依赖 F5 的预注册，重启后的第一条也能看到 |
| `SeckillDeadLetterUnrecoverable` | 是 | 是 | 向 DLT 写入一条垃圾记录 |
| `SeckillDeadLetterRetrying` | 是 | 是 | DLT 中滞留的旧测试消息（`DatabaseStockMismatchException`）原地重试时触发；F6 修复后，垃圾记录不再误触发 |
| `SeckillConsumerRetrying` | 是 | 是 | 演练 1d：MySQL 停止 180 s |
| `SeckillReplicaUnconfirmed` | 是 | 是 | 演练 4：副本间歇暂停。演练 3 中写入在 `WAIT` 之前就被拒绝，不触发属于预期 |
| `SeckillOutboxResendSuppressed` | 是 | 是 | 演练 5：消费积压超过 1 万条且持续 10 分钟 |
| `SeckillAuditDeferred` | 是 | 是 | 演练 5：凭证滞留，审计连续推迟 |
| `SeckillReconcileAborted` | 是 | 是 | 演练 5：handoff 租约被假死实例占住，对账等待暂停超时 |

规则单元测试 `docker/monitoring/rule-tests/hm-dianping.test.yml` 为每条告警各写了触发和不触发两类用例，`promtool test rules` 全部通过。做过一次变异检查：把 `SeckillConsumerRetrying` 的阈值改成 500 后，对应用例会失败。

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
| F7 | 告警表达式缺少回归保护 | promtool 规则单元测试 |
| F8 | 对账重建没有任何触发入口 | `reconcileVoucher` 返回结果，运维接口 `POST /internal/seckill-orders/vouchers/{v}/reconcile` |
| F9 | 全局异常兜底吞掉 `ResponseStatusException`，运维接口的 404/403/401 实际都返回 200 | 按异常自带的状态码返回 |
| F10 | F7 的规则测试文件放在 Prometheus 规则目录中，Prometheus 重启后加载失败并反复重启 | 测试文件移到 `docker/monitoring/rule-tests/` |

人工处理记录：DLT 消费组 `hmdp-seckill-order-dlt` 被旧测试消息卡住（这些消息来自已删除的压测券，不对应真实订单）。停止应用后，把该消费组的 offset 重置到最新，并删除测试消费组 `hmdp-batch-mapper-integration-test`。

## 清理

- 已删除演练券 9200000001–9200000005 和 10896892958–10896892962 在 MySQL 中的数据（券、秒杀券、订单、outbox）。
- 已删除这些券的 Redis key 和活动券注册表成员，以及全部 `login:token:drill-*` 临时登录态（共 7160 个）。
- 已删除演练临时目录（其中包含令牌和响应文件）。
- 演练结束后，应用已恢复为不带 override 的普通配置，Redis 为一主两从。
