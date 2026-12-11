# 秒杀链路修复 Spec

> 导出自 Claude Docs 在线版（https://claude.ai/artifact/FngVBHEqq9Rx8rNgxh3Xji），导出时间 2026-12-10。

## 背景、范围与目标

本 Spec 定义 hm-dianping 秒杀链路的修复目标：**已向用户确认受理的订单不丢、单条异常不扩散、热点券可水平扩展**，并分 5 个阶段落地。基线为分支 `chore/upgrade-spring-boot-3`（Spring Boot 3.5.15、spring-kafka 3.3.16、kafka-clients 3.9.2、MySQL 8.0.46、Kafka Broker 3.9.2、Redis 6.2 Sentinel）。

### 当前链路

1. **入口**：`VoucherOrderController` 先做 Redis 令牌桶限流（IP + 用户，失败即拒绝），再调用 `VoucherOrderServiceImpl.seckillVoucher`。
2. **Lua 预扣**（`seckill.lua`）：校验活动时间、状态、库存、一人一单和资格令牌，原子地扣 Redis 库存、写购买集合、写 Handoff ZSet、写受理凭证（`seckill:order:accepted`）和审计 ZSet，返回 0 即告诉用户“资格已锁定”。
3. **Handoff Relay**：全局单租约线程，按券轮询 Handoff ZSet，批量 `INSERT IGNORE` 到 `tb_seckill_order_outbox`，成功后从 ZSet 删除。
4. **Outbox Relay**：各实例每 100 ms 抢占 MySQL 租约，批量发送到 `hmdp.seckill-order.v1`（key = voucherId），成功标记 `SENT`；`SENT` 超过 60 s 未完成会重投。
5. **Kafka 消费**：批量监听，单事务内按券分组 `batchInsertIgnore` 订单并条件扣减 MySQL 库存，标记 Outbox `COMPLETED`；失败由 `DefaultErrorHandler` 整批重试 3 次后整批进 DLT，DLT 消费者把订单置为 `MANUAL_REVIEW`。
6. **兜底**：受理审计按 orderId 推进卡住的订单；库存审计每天 4 次只读比对；对账重建只能人工触发。

### 目标

- **G1 不丢单**：用户收到 `PROCESSING` 的订单，在 Redis 主节点故障、Kafka 重建、MySQL 短暂不可用时都能最终落库或进入可追溯的人工核对。
- **G2 故障隔离**：一条坏消息只影响它自己；临时故障只造成延迟，不产生人工核对工单。
- **G3 可扩展**：单张爆款券的落库吞吐随分区数和实例数增长。
- **G4 Redis Cluster 就绪**：所有秒杀 Lua 的 key 都通过 `KEYS` 传入且同券同槽。
- **G5 可观测**：每类异常都有指标和告警，审计不会被单个卡单无限推迟。

### 非目标

- 不改变“一人一券一单、取消后可再购”的业务规则。
- 不引入新的中间件（如 RocketMQ、Seata）；不做支付链路。
- 不在本期迁移到 Redis Cluster，只保证脚本与 key 设计可直接迁移。
- 不处理营销侧的 `RDelayedQueue` 废弃提示（`SeckillReminderServiceImpl`），单列后续任务。

## 问题清单

共 15 个问题：P0 有 5 个，会导致丢单、整批误判或分区停摆；P1 有 6 个，影响扩展性与兜底的可信度；P2 有 4 个，属于效率与一致性改进。行号以 `chore/upgrade-spring-boot-3` 分支为准。

| ID | 级别 | 问题 | 位置 | 故障场景 |
| --- | --- | --- | --- | --- |
| K1 | P0 | 批内一条失败拖垮整批 | `SeckillOrderKafkaConfig` 批量错误处理器；`SeckillOrderKafkaConsumer.onMessage` | 100 条里 1 条 `OrderIdConflictException`，整批重试 3 次后全部进 DLT，99 个正常订单被置为 `MANUAL_REVIEW` |
| K2 | P0 | 临时故障也进人工核对 | 同上，`FixedBackOff(1000, 3)` | MySQL 不可用约 3 s，期间消费的批次全部进 `MANUAL_REVIEW` |
| K3 | P0 | 毒消息卡死分区 | 三个 Kafka 配置类直接使用 `JsonDeserializer` | 一条非法 JSON，或生产端改了消息类包名导致 `__TypeId__` 无法解析，`poll()` 循环抛异常，该分区后续订单全部停止 |
| K4 | P0 | DLT 处理失败会自我循环 | DLT 监听器与主监听器共用 `seckillOrderKafkaListenerContainerFactory` | DLT 消息找不到 Outbox 记录时抛异常，恢复器把它再发回 DLT，无限循环 |
| R1 | P0 | 已确认的受理只存在于 Redis | 默认 `acceptance-mode: redis-handoff`；`docker/redis/master.conf` 为 `appendfsync everysec` 且未配置 `min-replicas-to-write` | 主节点在异步复制前宕机，Sentinel 切主后 Handoff、受理凭证、审计 ZSet 一起丢失，用户已看到“资格已锁定” |
| K5 | P1 | 热点券只能单线程消费 | `SeckillOrderKafkaProducer.send` 以 voucherId 为 key | 爆款券的全部订单落在一个分区，6 个分区、6 个并发线程不起作用 |
| K6 | P1 | `SENT` 重投放大积压 | `outbox.sent-recheck-seconds: 60` | 热点分区积压超过 60 s 后，Relay 把未完成的订单再投一遍，同一分区积压进一步加重 |
| R2 | P1 | Lua 不兼容 Redis Cluster，且有全局大 key | `seckill.lua` 在脚本内拼 key；`seckill:order:accepted` 为全局 Hash，保留 7 天 | 迁移 Cluster 时报 CROSSSLOT；所有券的受理凭证集中在一个 key，单分片成为热点 |
| R3 | P1 | 自动发券缺受理凭证 | `lua/seckill_auto_issue.lua` | 自动发券订单不进受理审计；审计补写 Outbox 时 `autoIssued` 固定为 `false`，与 Handoff 的 `\|1` 成员冲突后被隔离 |
| H1 | P1 | 新建的券最多 60 s 后才开始落库 | `SeckillOrderHandoffRelay`，`voucher-refresh-seconds: 60` | 2026-12-10 验证时，活动开始后的首单在 Handoff 中等待约 60 s 才进入 Outbox |
| A1 | P1 | 对账重建存在竞态，可能超卖 | `SeckillOrderReconciliationService.reconcileVoucher` | 库存取自加锁前的快照，重建期间 Relay 与消费者仍在运行，算出的 `expectedStock` 偏大 |
| A2 | P2 | 库存审计可能长期被推迟 | `SeckillInventoryAuditService.auditVoucher` | 全局审计 ZSet 里只要有一笔卡在 `MANUAL_REVIEW` 的订单，所有券的审计都被推迟；`SMEMBERS` 读大集合会阻塞 Redis |
| H2 | P2 | Handoff Relay 单线程遍历全部券 | `loadVoucherIds()` 加载包括已结束券在内的全部券；租约只在每轮开始时续期 | 券数增多后一轮耗时变长；超过 15 s 时两个实例同时执行（幂等，但浪费资源） |
| O1 | P2 | Outbox Relay 多实例争抢同一批行 | `findDispatchable` 不使用 `SKIP LOCKED` | 多个实例取到相同的前 N 行，依赖条件更新与死锁重试兜底 |
| I1 | P2 | Kafka 数据未持久化 | `compose.yaml` 未设置 `KAFKA_LOG_DIRS`，数据写在容器内 `/tmp/kafka-logs` | 容器重建后 topic 与未消费消息全部丢失，只能依靠 Outbox 重投恢复 |

另有一项低优先级问题：Lua 用应用服务器时钟（`System.currentTimeMillis()`）判断活动起止时间，多实例时钟偏差时边界不一致，在 R2 中一并修复。

## 目标设计一：Kafka 消费端（K1–K6）

消费端改为“逐条定位、按异常分类、坏消息单独隔离”：永久错误的那一条进 DLT，临时故障原地重试直到恢复，DLT 独立消费且不会回流。全部基于 spring-kafka 3.3 的 `DefaultErrorHandler`。

### 3.1 批内失败定位（K1）

- 监听方法签名改为 `List<ConsumerRecord<String, SeckillOrderMessage>>`，以便拿到消息头和每条记录的下标。
- 正常路径不变：整批在一个事务里调用 `SeckillOrderConsumerService.createOrders`。
- 整批抛异常时，改为逐条调用 `createOrder`（每条一个独立事务）。遇到第一条失败，先对已成功的订单执行落库后处理，再抛出 `BatchListenerFailedException(message, cause, index)`。
- `DefaultErrorHandler` 收到该异常后，提交 `index` 之前的 offset，从 `index` 开始重新投递；重试耗尽后只把这一条交给恢复器。`index` 之后在逐条处理中已经成功的记录会被重新投递，由 `batchInsertIgnore` 与 `verifyIgnoredOrdersExist` 保证幂等。

```java
public void onMessage(List<ConsumerRecord<String, SeckillOrderMessage>> records, Acknowledgment ack) {
    int poison = firstUndeserializable(records);          // 3.3 节
    List<ConsumerRecord<String, SeckillOrderMessage>> head =
            poison < 0 ? records : records.subList(0, poison);
    List<VoucherOrder> created = persist(head);             // 整批事务，失败时逐条定位并抛 BatchListenerFailedException
    created.forEach(this::afterOrderCreated);
    if (poison >= 0) {
        throw new BatchListenerFailedException("undeserializable seckill message",
                deserializationException(records.get(poison)), poison);
    }
    ack.acknowledge();
}
```

### 3.2 异常分类与退避（K2）

| 类别 | 异常 | 处理 |
| --- | --- | --- |
| 永久错误 | `IllegalArgumentException`（字段缺失）、`OrderIdConflictException`、`DatabaseStockMismatchException`、身份冲突的 `IllegalStateException`（改为专用异常 `OrderIdentityConflictException`）、`DeserializationException` | `addNotRetryableException` 注册，不重试，直接进 DLT |
| 临时故障 | `TransientDataAccessException`、`CannotGetJdbcConnectionException`、`DataAccessResourceFailureException`、`QueryTimeoutException` 及其他未列出的异常 | 无限次重试，`ExponentialBackOff` 初始 1 s、倍数 2、单次上限 10 s |

- 单次退避上限必须远小于 `max.poll.interval.ms`（默认 300 s），避免消费者被踢出消费组。
- 无限重试会让该分区停住，这是预期行为：MySQL 不可用时本来就无法落库。通过 `DefaultErrorHandler.setRetryListeners` 上报重试次数指标，并配置告警（第 8 节）。
- 异常分类会沿异常的 cause 链查找，所以 `BatchListenerFailedException` 包装后的原始异常仍能被正确识别。实现时需用集成测试确认。

### 3.3 毒消息（K3）

- 三个监听工厂的值反序列化器都包一层 `ErrorHandlingDeserializer`，委托给原 `JsonDeserializer`。
- 只用 setter 配置：调用 `setUseTypeHeaders(false)` 和 `addTrustedPackages(...)`，不在 yaml 中写任何 `spring.json.*` 属性（spring-kafka 3.x 禁止两种方式混用）。
- 生产端在 yaml 中设置 `spring.json.add.type.headers: false`，不再写入 `__TypeId__`，消息类改名或换包不再导致消费失败。
- 批量监听中，解析失败的记录 `value()` 为 `null`，异常从消息头取出：`SerializationUtils.getExceptionFromHeader(record, SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, logger)`。按 3.1 节在该下标抛 `BatchListenerFailedException`。
- `DeserializationException` 默认不可重试，直接进 DLT。
- `DeadLetterPublishingRecoverer` 改用按值类型选择模板的构造器：`byte[]` 值走 `ByteArraySerializer` 模板，原始字节原样写入 DLT；`SeckillOrderMessage` 仍走 JSON 模板。

### 3.4 DLT 隔离（K4）

- 新增 `seckillOrderDltListenerContainerFactory`：逐条消费，`DefaultErrorHandler` 不配恢复器，指数退避上限 30 s、无限重试，DLT 消息永不回流到 DLT。
- DLT 消费者同样使用 `ErrorHandlingDeserializer`。值为 `null`（无法反序列化）或缺少 `orderId` 时，记录 ERROR 日志（含原始字节的 Base64 与分区、offset）、计数指标加一，然后确认消费。订单本身不会丢：Outbox 中仍为 `SENT`，到期后 Relay 会用合法 JSON 重投。
- 找不到 Outbox 记录或身份冲突：保留现有抛异常逻辑，由 DLT 工厂原地重试并告警，人工介入。

### 3.5 分区 key 与库存行锁（K5）

- `SeckillOrderKafkaProducer.send` 的 key 从 `voucherId` 改为 `orderId`。落库是幂等的，库存按条件扣减，不依赖消息顺序。
- `VoucherOrderPersistenceServiceImpl.createVoucherOrders` 中的 `LinkedHashMap` 改为按 voucherId 升序的 `TreeMap`。原因：改 key 后多个消费者会并发更新同一组库存行，加锁顺序必须一致，否则会死锁。
- `hmdp.kafka.seckill-order.partitions` 默认值从 6 提到 12；`consumer-concurrency` 保持 6，多实例部署时可用满 12 个分区。已有 topic 的分区数由 `KafkaAdmin` 自动扩容。
- 代价：热点从“单个分区的消费线程”转移到“`tb_seckill_voucher` 单行的行锁”。每个事务只对该行执行一次 `UPDATE`，持锁时间短，预期吞吐明显高于单线程。提升幅度以第 7 节的压测结果为准。

### 3.6 SENT 重投（K6）

- `sent-recheck-seconds` 默认值从 60 提到 300。
- 重投前先查看该消费组的总积压：由 `AdminClient` 每 10 s 刷新一次，结果缓存。积压超过 `hmdp.kafka.seckill-order.outbox.resend-max-lag`（默认 10000）时暂停重投，只把下次检查时间顺延，并打点。
- `retry_count` 超过 `hmdp.kafka.seckill-order.outbox.resend-max-attempts`（默认 20）时，把事件转为 `MANUAL_REVIEW` 并告警，避免无限重投。

## 目标设计二：受理持久性与 Redis 设计（R1–R3）

用户看到“资格已锁定”之前，受理记录至少已复制到一个 Redis 副本；所有秒杀 Lua 的 key 按券分槽并经 `KEYS` 传入；自动发券与手动下单写入同一组受理记录。

### 4.1 受理持久性（R1）

**Redis 配置**：`docker/redis/master.conf` 与 `replica.conf` 都加入 `min-replicas-to-write 1` 和 `min-replicas-max-lag 10`。副本也要配，因为它可能被提升为主节点。效果是没有健康副本时，主节点拒绝写入，Lua 返回错误，用户得到“结果未确认”，而不是假的成功。

**WAIT 确认**：

- 新增专用的 `seckillRedisTemplate`，底层是 `shareNativeConnection=false` 的连接池工厂。原因是 `WAIT` 只等待“当前连接”之前的写入，而且会阻塞连接，不能放在共享连接上执行。
- 在同一个 `RedisCallback` 中先执行 `EVALSHA`，再执行 `WAIT 1 50`（至少 1 个副本，最多等 50 ms）。
- `WAIT` 返回值 ≥ 1：返回 `PROCESSING`。
- 返回 0：受理记录仍在主节点上，但没有副本确认。返回 `UNKNOWN`（“结果确认中，请按订单号查询”），带上 orderId，指标 `seckill.accept.replica_unconfirmed` 加一。后续由状态查询和受理审计给出最终结果。

**仍然存在的边界**：WAIT 不能让 Redis 变成强一致。在 1 主 2 从的部署下，Sentinel 会优先提升复制偏移最大的副本，通常就是已确认的那个，但不能绝对保证。需要绝对不丢的活动，使用现有的 `acceptance-mode: mysql-outbox` 模式：同步组提交写入 Outbox，代价是受理延迟上升，并受 MySQL 写入吞吐限制。默认使用 `redis-handoff + WAIT`；高价值活动按券切换为 `mysql-outbox`。为此在 `tb_seckill_voucher` 新增 `acceptance_mode` 列（Flyway V13，默认 `redis-handoff`），随活动元数据同步到 `seckill:{<v>}:meta`，`VoucherOrderServiceImpl` 按券读取，不再使用全局的 `hmdp.seckill.acceptance-mode`。

### 4.2 Lua key 设计（R2）

每张券的 key 统一使用 `{voucherId}` 作为 hashtag，全部通过 `KEYS` 传入：

| 用途 | 现 key | 新 key |
| --- | --- | --- |
| 库存 | `seckill:stock:<v>` | `seckill:{<v>}:stock` |
| 购买用户集合 | `seckill:order:<v>` | `seckill:{<v>}:buyers` |
| 活动元数据 | `seckill:meta:<v>` | `seckill:{<v>}:meta` |
| 恢复闸门 | `seckill:recovery:<v>` | `seckill:{<v>}:recovery` |
| 资格令牌 | `seckill:access:token:{<v>}:<userId>` | `seckill:{<v>}:access:<userId>` |
| Handoff 队列 | `seckill:order:handoff:{<v>}` | `seckill:{<v>}:handoff` |
| 受理凭证 | `seckill:order:accepted`（全局 Hash） | `seckill:{<v>}:accepted` |
| 用户受理索引 | `seckill:order:accepted:user:<v>` | `seckill:{<v>}:accepted:user` |
| 受理审计 | `seckill:order:accepted:audit`（全局 ZSet） | `seckill:{<v>}:accepted:audit` |
| 凭证过期索引 | `seckill:order:accepted:expire`（全局 ZSet） | `seckill:{<v>}:accepted:expire` |

- **时间来源**：脚本内用 `redis.call('TIME')` 判断活动起止，不再传入应用服务器时间。Redis 6.2 默认按效果复制，脚本中调用 `TIME` 是允许的。
- **状态查询**：受理凭证按券分片后，按 orderId 查询需要知道 voucherId。下单响应增加 `voucherId` 字段，状态接口改为 `GET /voucher-order/seckill/status/{orderId}?voucherId=`。不带 `voucherId` 时只查 MySQL 订单与 Outbox。
- **受理审计**：`SeckillAcceptedOrderAuditService` 改为遍历“进行中 + 结束不足 7 天”的券，逐个认领各券的审计 ZSet。凭证清理同理。
- **迁移**：见第 6 节。新增一次性的 `SeckillRedisKeyMigrationRunner`：对每张券先设置恢复闸门，用 `RENAME` 把旧 key 迁到新 key（当前为 Sentinel 部署，跨槽 RENAME 可用），再释放闸门。旧的全局受理 Hash 保留只读兜底 7 天，即凭证的保留期。

### 4.3 自动发券补齐受理记录（R3）

- `seckill_auto_issue.lua` 与 `seckill.lua` 写入同一组 key：受理凭证、用户受理索引、受理审计。
- 受理凭证的值扩展为 5 段：`userId|voucherId|acceptedAt|status|autoIssued`。解析方同时兼容 4 段（视为 `autoIssued=0`）和 2 段的旧格式。
- 审计通过凭证补写 Outbox 时，`autoIssued` 取自凭证，不再固定为 `false`。
- 新增测试：对两个脚本执行后的 key 集合做对比，保证两条路径写入的 key 不会再次出现分歧。

## 目标设计三：Relay、对账、审计与基础设施（H1、H2、A1、A2、O1、I1）

新券在活动开始后 1 秒内就能被 Relay 处理；对账重建基于一致性快照；审计按券独立推进；Outbox 抢占改用 `SKIP LOCKED`；Kafka 数据落到数据卷。

### 5.1 Handoff Relay（H1、H2）

- **活跃券注册表**：新增 ZSet `seckill:active-vouchers`，member 为 voucherId，score 为 `endTime + 10 分钟`。`SeckillVoucherRedisSynchronizer` 在秒杀券创建、修改、重建时写入。Relay 每轮执行 `ZRANGEBYSCORE seckill:active-vouchers <now> +inf` 获取待处理的券。这个 key 只由 Relay 和同步器读写，不进入下单 Lua，不影响 Redis Cluster 兼容性。
- **兜底刷新**：保留每 60 s 从 MySQL 加载一次“进行中 + 结束不足 10 分钟”的券，用于修复注册表丢失；不再加载已结束的券。
- **按券租约**：全局租约改为每张券一个租约 `seckill:{<v>}:handoff:lease`，多个实例可以并行处理不同的券。处理每张券前续租一次，单张券处理时间不会再拖累其他券。
- **恢复闸门**：Relay 遇到 `seckill:{<v>}:recovery` 存在时跳过该券，并写入 `seckill:{<v>}:relay:paused`（TTL 30 s）作为暂停确认，供 5.2 节使用。

### 5.2 对账重建（A1）

重建顺序改为“先停流，再取快照，最后计算”：

1. 设置恢复闸门 `seckill:{<v>}:recovery`，新的下单 Lua 立即返回 8。
2. 等待 Relay 写入 `relay:paused` 确认，最多 30 s。超时则放弃本次重建并告警。
3. 在一个只读事务（REPEATABLE READ）中读取：MySQL 库存、该券未落库的 Outbox 事件、有效订单的用户。消费者扣减库存与标记 `COMPLETED` 在同一个事务内提交，因此快照中两者一致，消费者无需暂停。
4. 读取 Handoff 队列，扣除快照中已有 Outbox 记录的成员。
5. 按 `expectedStock = 快照库存 − 未落库 Outbox 数 − 仅存在于 Handoff 的数` 计算，并用现有 `seckill_rebuild.lua` 原子替换。
6. 删除闸门，Relay 自动恢复。

入参不再接收外部传入的 `SeckillVoucher` 对象，统一在步骤 3 的事务内读取，消除快照过期问题。

触发方式：人工调用运维接口；阶段 6 起，Redis 主从切换后由 S2 对进行中的券自动触发，见 6.2 节。

### 5.3 库存审计（A2）

- 改为按券判断是否推迟：只检查本券的 `seckill:{<v>}:accepted:audit` 和 `seckill:{<v>}:handoff`，其他券的卡单不再影响本券。
- 某张券连续 3 次被推迟时打 ERROR 日志并告警，不再无限期静默推迟。
- 购买用户集合比较改为先比 `SCARD` 与 MySQL 有效订单数。只有数量不一致时，才用 `SSCAN`（每批 500）逐批找出差异，不再使用 `SMEMBERS`。

### 5.4 Outbox Relay（O1）

- `findDispatchable` 与 `claimRelayBatch` 合并为一个短事务：`SELECT … FOR UPDATE SKIP LOCKED LIMIT ?`，接着更新租约字段，然后提交。MySQL 8.0 支持 `SKIP LOCKED`，多个实例自然各取一批，不再互相抢同一批行。
- `markSentWithDeadlockRetry` 保留，作为兜底。
- **加锁范围**（实现中验证得出）：认领查询不能带 `ORDER BY id`。`idx_seckill_order_outbox_dispatch` 是 `(status, next_retry_time, id)`，`IN ('PENDING','SENT')` 加 `ORDER BY id` 会走 filesort，InnoDB 在排序前就锁住全部匹配行，第二个实例 `SKIP LOCKED` 后一行都拿不到。改为不排序，按索引顺序扫描、到 LIMIT 即停；认领事务使用 `READ COMMITTED`，不匹配的行扫描后立即释放锁。代价是投递顺序只大致按 `status, next_retry_time`，落库不依赖顺序，可以接受。

### 5.5 Kafka 数据持久化（I1）

- `compose.yaml` 的 kafka 服务增加 `KAFKA_LOG_DIRS: /var/lib/kafka/data`，使已挂载的 `kafka-data` 卷真正生效。
- 切换后 Broker 以空数据启动一次，等同于本次升级时的状态；未完成的订单由 Outbox 重投补齐。
- 切换后执行 `kafka-features.sh describe`，确认 `metadata.version` 为 `3.9-IV0`。

## 目标设计四：库存不足判失败与 Redis 切换后自动重建（S1、S2）

背景：MySQL 为单机且 `innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`，已提交的 Outbox 不会丢。Redis 与 MySQL 之间唯一已知的不一致成因是 Redis 主从切换：订单已被 Handoff Relay 搬进 Outbox，但这次 Lua 写入没有到达被提升的副本，新主节点上库存**虚高**、购买人集合缺这个用户。此时以 MySQL 为准重建 Redis 即可，不需要人工；虚高库存在重建前被多卖出去的订单，落库时 MySQL 条件扣减失败，按“抢券失败”处理即可。“受理中”只表示已排队，不是抢购成功的承诺。

现状：单条扣减失败抛 `DatabaseStockMismatchException`（不可重试）→ DLT → `MANUAL_REVIEW`，等人处理；对账重建只有人工入口。批量扣减失败已有逐条降级（`SeckillOrderKafkaConsumer.persistOneByOne`，每条独立事务），库存剩 99、批内 100 单时，前 99 单照常成功，只有第 100 单失败，**批量扣减本身不需要改**。

### 6.1 库存不足自动判失败（S1）

**判定条件**：只在逐条降级路径（单条事务）中，`createOrder` 因 `DatabaseStockMismatchException` 回滚后，用新的只读查询确认 `tb_seckill_voucher` 中该券的行**存在**且 `stock < 1`，才判失败。券行不存在等其他情况保持现有行为（抛出 → DLT → `MANUAL_REVIEW`）。

**判失败**（新服务，如 `SeckillOrderFailureService.failForInsufficientStock(message)`，独立事务）：

1. 订单表中已有该 orderId → 不判失败，按已落库处理（返回“已创建”，交由现有后处理）。
2. `UPDATE tb_seckill_order_outbox SET status = 'FAILED', completed_time = NOW()`，原因字段沿用 `markManualReview` 使用的字段，值为 `INSUFFICIENT_STOCK`；条件 `order_id = ? AND status IN ('PENDING', 'SENT')`。影响 0 行时：已是 `FAILED` 视为幂等成功；是 `COMPLETED` 或 `MANUAL_REVIEW` 则抛 `IllegalStateException`（不可重试，走现有 DLT 路径）。`status` 列为 `varchar(32)`，不需要迁移。
3. 计数 `seckill.order.failed{reason="insufficient_stock"}` 加一（启动时以 0 预注册，避免 F5 的首次增长不可见问题），WARN 日志带 orderId、userId、voucherId、MySQL 库存。

`persistOneByOne` 对判失败的消息**不抛异常**，继续处理后面的消息；整批照常 ack。失败订单与成功订单一样，在 ack 之后做 Redis 后处理（见下）。

**Redis 后处理**（`SeckillOrderReceiptService.markFailed`，尽力而为，失败只打 ERROR，由受理审计补齐）：新 Lua 原子执行：

- 受理凭证存在、userId 和 voucherId 一致、当前状态为 `PROCESSING` 时：改为 `FAILED`，`ZADD` 过期 ZSet，`ZREM` 审计 ZSet。凭证已是 `SUCCESS` 或 `CANCELLED` 时不覆盖，返回 0。归属不一致返回 -1（与 `seckill_receipt_terminal.lua` 一致）。
- 用户受理索引指向本 orderId 时 `HDEL`；同时从购买人集合 `SREM` 该用户，使其可以重新参加（例如之后有人取消、库存释放）。
- **不得**增加 Redis 库存：这件库存本来就是虚高出来的。

**重复投递保护**：已判 `FAILED` 的订单若再次被投递（例如判失败前已在途的重复消息），不得再落库。`SeckillOrderConsumerService.createOrders` 在插入前用一条查询（`SELECT order_id … WHERE order_id IN (…) AND status = 'FAILED'`）找出本批中已失败的订单，从插入和标记完成中排除。同一 orderId 的消息按 key 进入同一分区、由同一线程串行处理，判失败与重复消息之间没有并发竞态，普通查询即可。

**配套改动**：

- 状态查询：MySQL 无订单、Outbox 为 `FAILED` → 返回 `FAILED`，提示“库存不足，抢券失败”；MySQL 不可用时凭证为 `FAILED` → 同样返回 `FAILED`。
- 受理审计：MySQL 无订单且 Outbox 为 `FAILED` → 调用 `markFailed` 收尾，不打 ERROR。
- 对账重建、积压指标：`FAILED` 不在 `findUnpersistedEvents`（`PENDING/SENT/MANUAL_REVIEW`）与 `OutboxBacklogMetrics` 的状态列表中，行为不变；补测试固定这一点。
- `DatabaseStockMismatchException` 的注释（“必须保留 Pending 等待恢复或补偿”）改为说明新语义。人工审核接口仍然不判 `FAILED`，S1 是唯一的自动失败路径。

**告警** `SeckillOrderFailedAtPersist`：`increase(seckill_order_failed_total{reason="insufficient_stock"}[10m]) > 0`，warning。说明 Redis 库存曾经虚高：若刚发生主从切换，确认 S2 已完成重建；若没有切换，说明存在 bug 或人工改数，需要排查根因。用户侧已自动处理，不需要人工补偿。

### 6.2 Redis 主从切换后自动重建（S2）

目标：切换后立即以 MySQL 为准重建所有进行中的券，尽早收回虚高库存，而不是等每天 4 次的库存审计。重建前已被多卖的订单由 S1 兜底。

**检测方式**：轮询主节点的 `master_replid`，不订阅 Sentinel 的 `+switch-master`。原因：pub/sub 消息不持久，应用与 Sentinel 断连期间的事件会丢失；轮询用应用现有的主节点连接（未配置 `ReadFrom`，读写都走主节点），不需要额外的 Sentinel 连接与凭据。副本被提升时会生成新的 `master_replid`。

**流程**（新组件，如 `SeckillRedisFailoverWatcher`，每个实例都运行）：

1. 每 5 s（`hmdp.seckill.failover.check-delay-ms`，默认 5000；开关 `hmdp.seckill.failover.auto-reconcile`，默认 true）执行 `INFO replication`。`role` 不是 `master`（连接尚未切到新主）时跳过本轮。
2. 读取 `seckill:redis:master-replid`。与当前 `master_replid` 相同则结束。key 不存在也视为变化（新主节点上该 key 丢失本身说明发生过数据丢失；首次上线时会对进行中的券执行一次重建，结果无害）。
3. `SET seckill:redis:failover-reconcile:<master_replid> <实例 token> NX EX 600`。抢不到说明其他实例在处理，结束。
4. 取活跃券注册表 `seckill:active-vouchers` 中 score ≥ 当前时间的券，逐张调用 `reconcileVoucher`。`COMPLETED`、`ALREADY_RUNNING` 视为成功；`ABORTED` 或异常每张最多重试 6 次、间隔 10 s（切换后副本重新挂上之前，`min-replicas-to-write` 会拒写）。仍失败的券打 ERROR，计数 `seckill.reconcile.failover{outcome="failed"}`。
5. 全部处理完后 `SET seckill:redis:master-replid <master_replid>`（无过期），计数 `seckill.reconcile.failover{outcome="completed"}` 加一（按一次切换计）。写入失败时不处理，锁过期（10 分钟）后由下一轮重新执行。

两个 outcome 启动时以 0 预注册。告警 `SeckillFailoverReconcileFailed`：`increase(seckill_reconcile_failover_total{outcome="failed"}[10m]) > 0`，critical，提示对失败的券人工执行对账接口。

**不变的部分**：对账重建的步骤、闸门、租约、`seckill_rebuild.lua` 不变；人工对账接口保留；库存审计仍只读报警。

## 发布与迁移顺序

修复分 5 个阶段、5 个 PR 依次合并，每个阶段过了验收关口才进入下一阶段。顺序按“风险最低、收益最高的先做”排列：阶段 1 只改消费端，不涉及数据；阶段 4 涉及 Redis key 迁移，需要在没有进行中的活动时发布；阶段 5 依赖阶段 4 的新 key 布局。

### 实施进度

| 阶段 | 状态 | 分支 / 提交 | 验证结果 |
| --- | --- | --- | --- |
| 1 消费端隔离（K1–K4） | 已完成，未推送 | `feat/seckill-consumer-isolation` / `c556633` | 192 个测试全部通过；5 个集成用例在 compose Kafka 3.9.2 上通过（批内冲突、临时故障、毒消息、无类型头、DLT 失败）；端到端下单 PROCESSING → SUCCESS，积压为 0。`pause mysql` 30 s 演练在全部阶段合入后补做并通过（见演练报告） |
| 2 Relay 与基础设施（I1、O1、H1、H2） | 已完成，未推送 | `feat/seckill-relay-infra` / `40e0e9b`、`7c34cb5`（排空压测工具） | 198 个测试通过；排空基线 N=100000：单实例 6 分区 177 s、565 TPS，无死锁（`load-tests/jmeter/results/stage2-baseline.md`） |
| 3 扩展性（K5、K6） | 已完成，未推送 | `feat/seckill-scalability` / `b25e6ec`、`29277ef`（压测结果） | 206 个测试通过；3 实例 12 分区 82 s、1220 TPS（基线的 2.16 倍），无死锁，库存与订单一致（`stage3-scalability.md`） |
| 4 Redis key 与受理持久性（R1–R3） | 已完成，未推送 | `feat/seckill-redis-durability` / `a2c1c6a`（4A）、`d0f31c5`（4B）、`5401a0e`（4C） | 240 个测试通过；dev Redis 已实际迁移（标记为 1，无旧 key 残留）；三节点 `min-replicas-to-write` 为 1；演练 2、3 通过 |
| 5 对账与审计（A1、A2） | 已完成，未推送 | `feat/seckill-reconcile-audit` / `075bd40`、`7d5de03` | 245 个测试通过 |
| 补充修复 F1–F10 | 已完成，未推送 | `feat/seckill-reconcile-audit` / `64a144e`（F1–F5）、`8e30a53`（F6、F7）、后续提交（F8、F9、告警演练）、`753cfa0`（F10） | 254 个测试通过；`promtool check rules`（17 条）与 `promtool test rules` 通过；演练 1/1b/1c/1d/2/3/4/5 通过，8 条新告警全部现场触发；2026-12-11 在最终代码上把全部演练、告警和 1/3 实例压测重跑一遍，全部通过（3 实例 1235 TPS，基线的 2.18 倍），见 [演练报告](drills/seckill-chain-fix-drills.md) |
| 补充修复 F11、F12 | 已完成，已推送 | `master` / `5538ed9`（F11）、`70cd295`（F12） | 259 个测试中 258 个通过，唯一失败为已知不稳定的 `SeckillOrderOutboxClaimIntegrationTest`（与改动无关，单独重跑 5 次 4 次通过） |
| 6 库存不足判失败与切换后自动重建（S1、S2） | 已完成，未推送 | `feat/seckill-fail-and-failover-reconcile` / `6e6f6f4`（S1）、后续提交（S2） | 286 个测试全部通过；`promtool check rules`（19 条）与 `promtool test rules` 通过；演练 6.9 通过：压测中 kill 主节点后约 6 s 检测到切换、0.6 s 重建完成，1974 单全部落库，`MANUAL_REVIEW` 增量 0，库存一致，见 [演练报告](drills/seckill-chain-fix-drills.md)。该次切换未丢 Redis 写入，S1 判失败路径仅由集成测试覆盖 |

阶段 1 与 Spec 的差异：DLT 工厂配了一个只记日志、打点的恢复器，用于处理容器在调用监听器前抛出的反序列化异常；其他异常仍在原地无限重试，不回流 DLT。

```text
阶段 1 消费端隔离 (K1–K4) ─▶ ◆ 验收
  ─▶ 阶段 2 Relay 与基础设施 (I1、O1、H1、H2) ─▶ ◆ 验收（测出单券落库基线）
  ─▶ 阶段 3 扩展性 (K5、K6) ─▶ ◆ 验收（压测对比基线）
  ─▶ 阶段 4 Redis key 与受理持久性 (R1–R3，需发布窗口) ─▶ ◆ 验收
  ─▶ 阶段 5 对账与审计 (A1、A2) ─▶ ◆ 验收
```

菱形为验收关口；阶段 4 涉及 Redis key 迁移，是唯一需要发布窗口的阶段。

| 阶段 | 包含问题 | 兼容性 | 回滚方式 |
| --- | --- | --- | --- |
| 1 消费端隔离 | K1、K2、K3、K4 | 新消费者能读旧消息；生产端停写 `__TypeId__` 后，旧版本消费者构造时已指定目标类型，仍可解析 | 回退代码即可，无数据变更 |
| 2 Relay 与基础设施 | I1、O1、H1、H2 | 活跃券注册表为新增 key；按券租约与全局租约可短暂并存，写入幂等 | 回退代码；注册表 key 可保留 |
| 3 扩展性 | K5、K6 | 新旧 key 的消息混在同一 topic 中，落库幂等且不依赖顺序 | 回退代码；分区数只能增不能减，保留 12 个分区 |
| 4 Redis key 与受理持久性 | R1、R2、R3 | 迁移期间对每张券设置恢复闸门，下单返回“正在恢复”；状态查询 7 天内兼容旧的全局受理 Hash | 迁移工具支持反向 `RENAME`；`min-replicas-to-write` 可在线用 `CONFIG SET` 关闭 |
| 5 对账与审计 | A1、A2 | 对账为人工触发；审计只读 | 回退代码即可 |
| 6 判失败与切换后重建 | S1、S2 | `FAILED` 为新的 Outbox 状态值，旧代码的认领与积压查询都按状态白名单过滤，不会误处理 | 回退代码；已有 `FAILED` 记录保持终态，旧版本状态查询会把它显示为“处理中”，可接受 |

阶段 4 的发布步骤：

1. 确认没有进行中的秒杀活动，并且所有券的 Handoff 队列为空、Outbox 没有 `PENDING` 或 `SENT` 记录。
2. 部署新版本；新版本启动时先运行 `SeckillRedisKeyMigrationRunner`，完成后才开放下单。
3. 运行库存审计一次，确认每张券的 Redis 库存、购买集合与 MySQL 一致。
4. 对 Redis 主从节点执行 `CONFIG SET min-replicas-to-write 1`，并同步写入配置文件。

## 测试计划与验收标准

每个阶段都必须保持现有 183 个测试全部通过，并新增下表中对应的用例。集成测试与故障注入使用 compose 环境：MySQL 8.0、Kafka 3.9.2、Redis 一主二从三哨兵。

| 用例 | 阶段 | 层级 | 方法 | 通过标准 |
| --- | --- | --- | --- | --- |
| 批内一条冲突 | 1 | 集成 | 一批 100 条消息中混入 1 条 `orderId` 冲突的消息 | 99 条落库；DLT 只有 1 条；`MANUAL_REVIEW` 只增加 1 条 |
| 数据库短暂中断 | 1 | 故障注入 | 消费过程中 `docker compose pause mysql` 30 s 后恢复 | 恢复后全部落库；`MANUAL_REVIEW` 不增加；重试次数指标有记录 |
| 毒消息 | 1 | 集成 | 向主 topic 写入 1 条非法 JSON | 该条进入 DLT 且字节原样保留；同一分区后续消息正常消费 |
| 去掉类型头 | 1 | 集成 | 生产端不写 `__TypeId__`，消费端关闭类型头 | 正常消费 |
| DLT 处理失败 | 1 | 集成 | DLT 收到 Outbox 中不存在的 orderId | 原地重试并告警；DLT topic 不出现重复消息 |
| 分区与死锁 | 3 | 压测 | 单张券 10 万库存，12 个分区，3 个实例并发消费 | 无死锁；MySQL 库存与订单数一致；落库吞吐高于阶段 2 的基线 |
| 积压时的重投控制 | 3 | 集成 | 暂停消费者使积压超过 `resend-max-lag` | 积压期间 Outbox 不重投；恢复后不产生重复订单 |
| 主节点故障 | 4 | 故障注入 | 下单压测中 `docker compose kill redis-node-1` | 返回 `PROCESSING` 的订单全部最终落库；切主期间只出现 `UNKNOWN` 或失败，不出现虚假成功 |
| 无副本拒写 | 4 | 故障注入 | 停掉两个副本后下单 | 下单返回“结果未确认”；Redis 库存不变 |
| Cluster 兼容 | 4 | 单元 | 检查所有秒杀 Lua 的调用参数 | 每个脚本访问的 key 都通过 `KEYS` 传入，且 hashtag 相同 |
| key 迁移 | 4 | 集成 | 在有存量数据的 Redis 上运行迁移工具 | 迁移前后库存、购买集合、受理凭证逐项相等；反向迁移可恢复 |
| 自动发券一致性 | 4 | 单元 | 分别执行两个下单脚本 | 两者写入的 key 集合相同；凭证中 `autoIssued` 正确 |
| 新券可见性 | 2 | 集成 | 应用启动后创建新券并立即下单 | 订单 1 s 内进入 Outbox |
| 并发对账 | 5 | 集成 | 消费者持续落库时执行对账重建 | 重建后 Redis 库存 = MySQL 库存 − 未落库数，无超卖 |
| 审计隔离 | 5 | 单元 | A 券有一笔 `MANUAL_REVIEW` 订单 | B 券的库存审计照常执行；A 券连续 3 次被推迟后触发告警 |

### 整体验收标准

- [x] 上表全部用例通过，现有测试全部通过（逐项证据见演练报告“测试计划逐项追溯”和“附录步骤逐项验证”：[seckill-chain-fix-drills.md](drills/seckill-chain-fix-drills.md)）。
- [x] 在故障注入期间，凡是返回 `PROCESSING` 的订单，100% 最终落库或进入 `MANUAL_REVIEW`，且不存在只在 Redis 中有记录的订单（演练 2：1978/1978 落库，LOST 0，仅 Redis 0）。
- [x] 一次数据库中断 30 s 的演练中，新增 `MANUAL_REVIEW` 数为 0（`pause` 和 `stop` 两种变体，外加 90 s `stop`）。
- [x] 单张券落库吞吐的压测结果记录在 `load-tests/jmeter/results`，并与阶段 2 的基线对比。
- [x] 第 8 节列出的告警全部配置完成，并在演练中至少触发一次：本 spec 新增的 8 条秒杀告警全部在演练中现场触发，另有 promtool 规则单元测试（F7）作回归保护。各告警的触发方式见演练报告的“告警验证”一节。

## 监控告警、风险与待决策问题

新增 6 个指标和 6 条告警，统一使用现有的 `seckill.` 前缀，告警规则写入 `docker/monitoring/rules/hm-dianping.yml`，并沿用已有的 `SeckillOutboxBacklog`、`SeckillOutboxManualReview`、`SeckillUnconfirmedResults`、`KafkaConsumerLagHigh`。

### 新增指标与告警

| 指标 | 类型 | 标签 | 告警条件 |
| --- | --- | --- | --- |
| `seckill.consumer.retries` | Counter | `exception` | 5 分钟内增加超过 50 次：消费端持续重试，分区可能已停住 |
| `seckill.consumer.dlt` | Counter | `reason`（`poison` / `permanent`） | 任何增长：有订单进入 DLT |
| `seckill.dlt.unrecoverable` | Counter | — | 任何增长：DLT 中有无法识别订单的消息 |
| `seckill.accept.replica_unconfirmed` | Counter | — | 1 分钟内占下单成功数的 1% 以上：Redis 复制异常 |
| `seckill.outbox.resend_suppressed` | Counter | — | 10 分钟内持续增长：消费积压长期超过阈值 |
| `seckill.audit.deferred` | Gauge | `voucherId` | 任一券连续 3 次被推迟 |
| `seckill.order.failed`（阶段 6） | Counter | `reason`（`insufficient_stock`） | 10 分钟内有增长：Redis 库存曾经虚高，订单已自动判失败（`SeckillOrderFailedAtPersist`，warning） |
| `seckill.reconcile.failover`（阶段 6） | Counter | `outcome`（`completed` / `failed`） | `failed` 10 分钟内有增长：切换后自动重建失败（`SeckillFailoverReconcileFailed`，critical） |

### 风险

| 风险 | 影响 | 应对 |
| --- | --- | --- |
| 把永久错误误判为临时故障 | 该分区无限重试、停住 | `seckill.consumer.retries` 告警；按 `exception` 标签排查后补进不可重试列表 |
| 改 key 后库存行锁竞争 | 单券落库吞吐不升反降 | 阶段 3 压测把关；不达标则回退 key，保留其余改动 |
| `WAIT` 增加受理延迟 | 下单 P99 上升 | `WAIT` 超时上限 50 ms；压测对比 P99 |
| `min-replicas-to-write` 在副本全部故障时拒绝写入 | 秒杀暂停 | 这是预期行为，宁可拒绝也不给假成功；可在线用 `CONFIG SET` 关闭 |
| key 迁移中断 | 部分券停在恢复闸门 | 迁移工具可重入、可反向；闸门带 TTL，并有人工解除接口 |

### 已定决策

- **默认受理模式**：默认使用 `redis-handoff + WAIT`；高价值活动按券切换为 `mysql-outbox`。受理模式从全局配置改为按券配置，实现见 4.1 节。
- **状态查询接口**：前端查询时带上 `voucherId`，不保留 orderId → voucherId 的全局索引，实现见 4.2 节。
- **阶段 3 的压测目标值**（2026-12-10 确定）：3 实例落库吞吐至少达到单实例基线的 2 倍，即 1130 TPS 以上（基线 565 TPS）。实测 1220 TPS（2.16 倍），达标。以后压测回退到 2 倍以下即视为不通过。
- **MySQL 8.4**（2026-12-10 确定）：不升级，继续使用 8.0.46，不列入后续计划。
- **JDBC socket 超时**（2026-12-10 确定）：不配置 `socketTimeout`，保持现状。数据库假死（`pause`）时消费者调用会挂起而不是重试，这一点已知并被接受；连接拒绝类中断（`stop`）仍按重试路径处理，并由 `SeckillConsumerRetrying` 告警。
- **“受理中”的语义**（2026-12-11 确定）：只表示已排队，不是抢购成功的承诺。落库时 MySQL 库存不足的订单自动判为“抢券失败”，移出购买人集合，不转人工、不做补偿，实现见 6.1 节。
- **对账重建的触发**（2026-12-11 确定）：Redis 主从切换后对进行中的券自动重建，见 6.2 节；人工接口保留。库存审计仍只读报警，本次不做自动修复。

### 待决策问题

无。原有三项已全部决定，见上文“已定决策”。

## 附录：分阶段实施细则

本附录把各阶段拆成可交给实现方的步骤。每一步都列出改动点与验收标准；设计依据见正文对应小节。

### 阶段 2：Relay 与基础设施（I1、O1、H1、H2）

分支：从 `feat/seckill-consumer-isolation` 切出 `feat/seckill-relay-infra`。

| 步骤 | 内容 | 验收标准 |
| --- | --- | --- |
| 2.1 I1 | `compose.yaml` 的 kafka 服务加 `KAFKA_LOG_DIRS: /var/lib/kafka/data`（5.5 节） | `docker compose config` 通过；重建 kafka 容器后 `kafka-features.sh describe` 显示 `metadata.version` 为 `3.9-IV0`；容器内 `/var/lib/kafka/data` 下有分区目录 |
| 2.2 O1 | `SeckillOrderOutboxMapper` 新增 `lockDispatchable(limit)`：与 `findDispatchable` 同条件，去掉 `ORDER BY`，追加 `FOR UPDATE SKIP LOCKED`（原因见 5.4 节“加锁范围”）；认领事务隔离级别为 `READ COMMITTED`。新增一个事务方法（放在独立 bean 中，保证 `@Transactional` 生效），在同一短事务中 `lockDispatchable` + `claimRelayBatch` 后提交，返回已认领的事件。`SeckillOrderOutboxRelay` 改用它；`markSentWithDeadlockRetry` 保留 | 单元测试覆盖认领流程；集成测试（compose MySQL，运行时不能有其他 Relay 连同一库）：40 行可投递、两个线程各认领 25，拿到的 id 不相交、两个线程都拿到行（25 + 15），并集等于全部 40 行 |
| 2.3 H1 注册表 | `RedisConstants` 新增 `SECKILL_ACTIVE_VOUCHERS_KEY = "seckill:active-vouchers"`。`SeckillVoucherRedisSynchronizer` 在 `synchronizeNewVoucher`、`initializeVoucher`、`synchronizeMetadata` 中 `ZADD` voucherId，score = `endTime + 10 分钟`（epoch ms）；`deleteVoucher` 时 `ZREM` | 同步器单元测试断言 ZADD 的 member 与 score |
| 2.4 H1 Relay 读注册表 | Relay 每轮用 `ZRANGEBYSCORE seckill:active-vouchers <now> +inf` 取券；每 60 s（`voucher-refresh-seconds`）兜底从 MySQL 只加载 `end_time > now − 10 分钟` 的券并 ZADD 回注册表；顺带 `ZREMRANGEBYSCORE -inf <now>` 清理过期成员。不再 `voucherService.list()` 全表加载 | 集成测试“新券可见性”：应用（或 Relay + 同步器）运行中创建新券并立即下单，1 s 内该订单进入 `tb_seckill_order_outbox` |
| 2.5 H2 按券租约 | 删除全局租约 `SECKILL_ORDER_HANDOFF_RELAY_LEASE_KEY` 的使用；每张券处理前对 `seckill:{<v>}:handoff:lease` 执行“SET NX PX 或同 owner 续期”（复用 `compare_expire.lua`），失败则跳过该券；线程退出时释放本实例持有的全部券租约 | 单元测试：租约被他人持有的券被跳过；两个 Relay 实例并发运行时同一券同一时刻只有一个实例处理 |
| 2.6 恢复闸门暂停确认 | 处理某券前若恢复闸门存在则跳过该券，并 `SET seckill:{<v>}:relay:paused 1 EX 30`。阶段 2 中恢复闸门仍是现有 key `SECKILL_RECOVERY_KEY + voucherId`（`seckill:recovery:<v>`），阶段 4 统一改名为 `seckill:{<v>}:recovery` | 单元测试：闸门存在时不调用 `findFirst`，且写入 paused key |
| 2.7 基线压测 | 新增排空压测脚本 `load-tests/drain/seckill-drain-bench.sh`（见下方“排空压测”），对单张券 N=100000 测落库吞吐，结果写入 `load-tests/jmeter/results/stage2-baseline.md` | 结果包含：分区数、消费实例数与并发、N、耗时、TPS、死锁次数、库存一致性 |

通用要求：保留现有空闲指数退避与失败退避逻辑；不改变 `persistWithIsolation` 的二分隔离；`mvn test` 全部通过。

#### 排空压测（阶段 2 基线、阶段 3 对比共用）

只测“Outbox → Kafka → 消费落库”这一段，绕开入口限流与 Lua，避免入口瓶颈掩盖落库吞吐：

1. 在 MySQL 中新建一张秒杀券，库存 N。
2. 一次性向 `tb_seckill_order_outbox` 插入 N 条该券的 `PENDING` 事件（不同 userId、不同 orderId）。
3. 记录开始时间，轮询直到 N 条全部 `COMPLETED`（或超时），记录结束时间。
4. 输出：耗时、TPS = N / 耗时、`information_schema.INNODB_METRICS` 中 `lock_deadlocks` 的增量、`tb_seckill_voucher.stock` 是否等于 0、有效订单数是否等于 N。
5. 清理本次插入的券、订单与 Outbox 行。

脚本参数：N、券 id、超时秒数。实例数由压测者用 compose 控制，脚本只负责数据与计时。

### 阶段 3：扩展性（K5、K6）

分支：从 `feat/seckill-relay-infra` 切出 `feat/seckill-scalability`。

| 步骤 | 内容 | 验收标准 |
| --- | --- | --- |
| 3.1 K5 分区 key | `SeckillOrderKafkaProducer.send` 的 key 改为 `orderId` | 单元测试断言 key 为 orderId |
| 3.2 K5 加锁顺序 | `VoucherOrderPersistenceServiceImpl.createVoucherOrders` 按 voucherId 升序分组（`TreeMap`） | 单元测试：乱序输入的多券批次按 voucherId 升序扣库存 |
| 3.3 K5 分区数 | `hmdp.kafka.seckill-order.partitions` 默认 12；`consumer-concurrency` 保持 6；确认 `NewTopic` bean 在已有 topic 上会扩容 | 启动后 `kafka-topics.sh --describe` 显示 12 个分区 |
| 3.4 K6 重投间隔 | `sent-recheck-seconds` 默认 300 | 配置生效 |
| 3.5 K6 积压感知 | 新增 `SeckillOrderConsumerLagMonitor`：用 `AdminClient`（取自 `KafkaAdmin` 配置）每 10 s 计算主消费组在主 topic 上的总积压（各分区 end offset − committed offset 之和），缓存结果；查询失败时返回“未知” | 单元测试覆盖计算与失败路径 |
| 3.6 K6 重投抑制 | Relay 认领到的事件中 `status = SENT` 的是重投。积压已知且超过 `outbox.resend-max-lag`（默认 10000）时：这些事件不发送，`next_retry_time` 顺延 `sent-recheck-seconds` 并释放租约，`seckill.outbox.resend_suppressed` 加上抑制条数。积压未知时不抑制（重投是兜底）。`PENDING` 事件不受影响 | 集成测试“积压时的重投控制”：暂停消费制造积压超过阈值（测试中把阈值调小），期间 SENT 事件不被重投；恢复后全部落库且无重复订单 |
| 3.7 K6 重投上限 | 重投时 `retry_count + 1`；`retry_count` 达到 `outbox.resend-max-attempts`（默认 20）的 SENT 事件不再发送，改为 `MANUAL_REVIEW`（`last_error` 写明原因），由已有 `SeckillOutboxManualReview` 告警覆盖 | 单元测试：达到上限的转 `MANUAL_REVIEW`；未达上限的被发送且计数加一 |
| 3.8 告警 | `docker/monitoring/rules/hm-dianping.yml` 新增 `SeckillOutboxResendSuppressed`：10 分钟内 `seckill_outbox_resend_suppressed_total` 持续增长 | `promtool check rules` 通过 |
| 3.9 压测对比 | 12 分区、多消费实例下运行排空压测，结果写入 `load-tests/jmeter/results/stage3-scalability.md` 并与阶段 2 基线对比 | 库存与订单数一致；死锁为 0 或均被重试吸收；TPS 高于基线 |

### 阶段 4：Redis key 与受理持久性（R1、R2、R3）

分支：从 `feat/seckill-scalability` 切出 `feat/seckill-redis-durability`。阶段 4 改动面大，拆成 4A（key 布局与自动发券）、4B（受理持久性）、4C（迁移工具）三次交付，依次进行。

**补充设计（正文未写明的细节）**

- **key 集中管理**：新增 `com.hmdp.utils.SeckillKeys`，用静态方法生成第 4.2 节表格中的全部新 key，另加 `handoffLease(v)`、`relayPaused(v)`、`handoffQuarantine(v)`（`seckill:{<v>}:handoff:quarantine`，原全局隔离 ZSet 与 Handoff 不同槽，一并按券拆分）。旧 key 常量改名为 `LEGACY_*`，只供迁移工具和 7 天只读兜底使用。
- **Lua 约束**：秒杀相关脚本（`seckill.lua`、`seckill_auto_issue.lua`、`seckill_rebuild.lua`、`seckill_recovery_*`、`seckill_receipt_*`、`seckill_handoff_*`、`seckill_cancel*`、`seckill_access_token_*`）内不得再拼接 key，全部经 `KEYS` 传入，且一次调用传入的 key 都带同一个 `{<v>}`。需要时间的脚本用 `redis.call('TIME')`。
- **受理凭证格式**：5 段 `userId|voucherId|acceptedAt|status|autoIssued`；解析兼容 4 段（`autoIssued=0`）与 2 段旧格式。
- **单节点环境**：`WAIT` 在没有副本的单节点 Redis 上永远返回 0，所以副本确认数可配置：`hmdp.seckill.accept.wait-replicas`（默认 1，0 表示不执行 `WAIT`）、`hmdp.seckill.accept.wait-timeout-ms`（默认 50）。`compose.redis-single.yaml` 设为 0。
- **按券受理模式**：Flyway `V13__seckill_voucher_acceptance_mode.sql` 给 `tb_seckill_voucher` 加 `acceptance_mode VARCHAR(32) NOT NULL DEFAULT 'redis-handoff'`；实体、L1 缓存 DTO、`seckill:{<v>}:meta` 都带上该字段；`VoucherOrderServiceImpl` 按券读取，缺失时按 `redis-handoff` 处理；删除全局配置 `hmdp.seckill.acceptance-mode`。

| 步骤 | 内容 | 验收标准 |
| --- | --- | --- |
| 4A.1 | 新增 `SeckillKeys`，全部 Java 调用方与 Lua 脚本改用新 key 布局（见上） | `mvn test` 全部通过 |
| 4A.2 | Cluster 兼容测试：①静态扫描上述 Lua 文件，断言没有 `'seckill:` 字符串字面量拼 key；②对每个调用秒杀脚本的 Java 方法（mock `StringRedisTemplate` 捕获 `execute` 参数），断言所有 KEYS 含同一个 `{<v>}` | 新测试通过 |
| 4A.3 R3 | `seckill_auto_issue.lua` 写入与 `seckill.lua` 相同的 key（受理凭证、用户受理索引、受理审计），`autoIssued=1`；审计补写 Outbox 时 `autoIssued` 取自凭证 | 嵌入式或 compose Redis 上分别执行两个脚本，写入的 key 集合（去掉 voucherId/userId 差异后）相同；凭证 `autoIssued` 正确 |
| 4A.4 | 状态查询：下单响应带 `voucherId`；`GET /voucher-order/seckill/status/{orderId}?voucherId=` 的查询顺序保持“MySQL 优先”不变：先查 MySQL 订单与 Outbox（权威结果）；MySQL 没有记录或不可用时，带 `voucherId` 才查 Redis 受理凭证，先查新 key、再查 7 天只读的旧全局 Hash；不带 `voucherId` 只查 MySQL | 控制器与服务单元测试覆盖三种情况 |
| 4A.5 | `SeckillAcceptedOrderAuditService`、凭证清理：遍历“进行中 + 结束不足 7 天”的券（来自 `seckill:active-vouchers` 与 MySQL），逐券认领各自的审计 ZSet | 单元测试：两张券各自的审计 ZSet 都被处理 |
| 4B.1 R1 配置 | `docker/redis/master.conf`、`replica.conf` 加 `min-replicas-to-write 1`、`min-replicas-max-lag 10` | 重建 Redis 后 `CONFIG GET min-replicas-to-write` 为 1 |
| 4B.2 R1 WAIT | 专用 `seckillRedisTemplate`（`LettuceConnectionFactory`，`shareNativeConnection=false`，连接池；Sentinel/单机沿用现有配置来源）；同一个 `RedisCallback` 中 `EVALSHA`（`NOSCRIPT` 时回退 `EVAL`）后 `WAIT <wait-replicas> <wait-timeout-ms>`；脚本返回 0 且 WAIT ≥ wait-replicas → `PROCESSING`；否则 → `UNKNOWN`（带 orderId、voucherId），`seckill.accept.replica_unconfirmed` 加一；Redis 返回 `NOREPLICAS` 错误 → “结果未确认”，库存不变 | 单元测试覆盖三种分支；告警 `SeckillReplicaUnconfirmed`（1 分钟内 replica_unconfirmed 占下单成功数 1% 以上）写入规则文件 |
| 4B.3 | 按券受理模式（见上），Flyway V13 | 单元测试：`mysql-outbox` 券走同步 Outbox，其他券走 Redis |
| 4C.1 | `SeckillRedisKeyMigrationRunner`（`ApplicationRunner`，`@Order(Ordered.HIGHEST_PRECEDENCE)`；`hmdp.seckill.key-migration.mode=forward\|reverse\|off`，默认 `forward`）。流程见下方“迁移流程” | 集成测试（compose Redis，测试专用 voucherId）：构造旧布局数据 → forward 后逐项相等 → 再 forward 幂等 → reverse 后与原数据逐项相等；forward 期间新代码路径看到闸门（Lua 返回 8） |
| 4C.2 | 库存初始化器 `SeckillVoucherStockInitializer` **保持原行为**：只刷新元数据与本地缓存，不补建库存与购买集合（这两项只能由对账重建，用 MySQL 库存补建会在有在途订单时超卖）。因为它不写库存 key，迁移前运行也不会与迁移冲突；迁移工具排在它之前执行即可（`HIGHEST_PRECEDENCE`），不需要标记判断 | 初始化器代码与阶段 4B 一致；迁移集成测试覆盖元数据被 RENAME 覆盖的情况 |
| 4C.3 | 发布前检查：迁移开始前若任一券 Handoff 非空或 Outbox 有 `PENDING/SENT` 记录，记录 WARN 并继续（Handoff 会被一并迁移，不丢） | 单元测试 |

**迁移流程（4C.1）**

启动顺序上的约束：Web 服务在 `ApplicationRunner` 之前已开始接收请求，Handoff Relay（`SmartLifecycle`）也已启动，所以迁移不能逐券“加闸—迁移—放闸”，否则尚未轮到的券会读到空的新 key。

1. 若标记 `seckill:key-migration:v2` 已存在，直接结束（forward）。
2. 用 `SET seckill:key-migration:lock <owner> NX PX 600000` 抢迁移锁；抢不到的实例轮询等待标记出现（最多 10 分钟，超时 ERROR 并让应用启动失败）。
3. 读取 MySQL 中全部秒杀券，**先**为每张券设置新旧两个恢复闸门（`seckill:{<v>}:recovery` 与 `seckill:recovery:<v>`，TTL 600 s）。新旧代码的下单 Lua 都会返回 8（正在恢复），Relay 跳过这些券。
4. 逐券迁移，旧 key 一律视为权威（标记写入前新代码没有在这些 key 上下单；启动初始化器只会在新 key 上写元数据，被 RENAME 覆盖无害）：
   - 库存、购买集合、元数据、Handoff、用户受理索引、订阅用户集合、订阅队列、订阅状态：旧 key 存在则 `RENAME` 到新 key（覆盖新 key，保留 TTL）；
   - 资格令牌：`SCAN MATCH seckill:access:token:{<v>}:*` 逐个 `RENAME` 到 `seckill:{<v>}:access:<userId>`；
   - 受理凭证：`HSCAN` 旧全局 Hash，按值中的 voucherId 分组 `HSET` 到各券新 Hash；旧全局 Hash 保留（7 天只读兜底）；
   - 受理审计、凭证过期 ZSet：`ZSCAN` 旧全局 ZSet，按 orderId 查受理凭证得到 voucherId，`ZADD` 到各券新 ZSet 后从旧 ZSet `ZREM`；找不到凭证的成员留在旧 ZSet 并 WARN；
   - 旧全局隔离 ZSet（`seckill:order:handoff:quarantine`）是人工核对数据，原样保留不迁移；
   - 该券迁移完成后删除它的两个闸门。
5. 全部券完成后写标记、释放锁。不补建库存：迁移后仍缺库存 key 的券由对账重建处理。
6. `reverse`：同样先加全部闸门，再按相反方向 `RENAME`，受理凭证与审计/过期 ZSet 从各券新 key 合并回旧全局 key 后删除新 key，最后删除标记。
7. 迁移中途失败：已迁移的券已放闸，未迁移的券闸门在 TTL 后自动过期；重新启动会再次执行（RENAME 只在旧 key 存在时进行，天然可重入）。

故障演练（主节点故障、无副本拒写）在全部阶段完成后统一执行，见“故障演练”。

### 阶段 5：对账与审计（A1、A2）

分支：从 `feat/seckill-redis-durability` 切出 `feat/seckill-reconcile-audit`。

| 步骤 | 内容 | 验收标准 |
| --- | --- | --- |
| 5.1 A1 | `SeckillOrderReconciliationService.reconcileVoucher(voucherId)` 按 5.2 节 6 步重写：先删除残留的 `relay:paused`（避免把上一次的确认当成本次的），再设置闸门 → 等待新的 `relay:paused`（最多 30 s，超时放弃、释放闸门、ERROR 日志并计数 `seckill.reconcile.aborted`）→ REPEATABLE READ 只读事务读取库存、未落库 Outbox、有效订单用户 → 读 Handoff 扣除已有 Outbox 的成员 → 计算 `expectedStock` 并调用 `seckill_rebuild.lua` → 删除闸门（`finally`）。入参只收 voucherId | 集成测试“并发对账”：消费者持续落库时执行重建，结束后 Redis 库存 = MySQL 库存 − 未落库数，购买集合 = 有效订单用户 ∪ 未落库用户 |
| 5.2 A2 推迟 | `SeckillInventoryAuditService.auditVoucher` 只看本券的 `accepted:audit` 与 `handoff`；连续被推迟次数按券记在内存，达到 3 次打 ERROR；Gauge `seckill.audit.deferred{voucherId}` 暴露当前连续推迟次数，审计成功后归零 | 单元测试“审计隔离”：A 券有卡单时 B 券照常审计；A 券第 3 次推迟时 ERROR 且 gauge = 3 |
| 5.3 A2 比较 | 购买集合先比 `SCARD` 与 MySQL 有效订单数；不一致时 `SSCAN COUNT 500` 分批找差异，不再 `SMEMBERS` | 单元测试：数量一致时不调用 SSCAN；不一致时找出差异 |
| 5.4 告警 | 规则文件新增 `SeckillAuditDeferred`：`max(seckill_audit_deferred) >= 3` | `promtool check rules` 通过 |

### 阶段 6：库存不足判失败与切换后自动重建（S1、S2）

分支：从 `master` 切出 `feat/seckill-fail-and-failover-reconcile`。S1 与 S2 可分两次提交，S1 先做。

| 步骤 | 内容 | 验收标准 |
| --- | --- | --- |
| 6.1 S1 判失败 | 按 6.1 节实现判定条件、`failForInsufficientStock`、`persistOneByOne` 不抛异常继续处理、`seckill.order.failed{reason}` 预注册 | 单元测试：① 券行存在且库存为 0 → Outbox 为 `FAILED`，不抛 `BatchListenerFailedException`，后续消息照常落库，整批 ack；② 券行不存在 → 保持原行为（抛出，下标正确）；③ Outbox 已是 `COMPLETED` / `MANUAL_REVIEW` → 抛 `IllegalStateException`；④ 订单已存在 → 不判失败；⑤ 计数器启动即为 0 |
| 6.2 S1 Redis | 新 Lua 与 `markFailed`，按 6.1 节规则改凭证、索引、购买人集合，不动库存 | 嵌入式或 compose Redis 测试：`PROCESSING` → `FAILED`，审计 ZSet 移除、过期 ZSet 写入、用户索引删除、购买人移除，库存不变；`SUCCESS` / `CANCELLED` 不被覆盖；归属不一致返回 -1 |
| 6.3 S1 重复保护 | `createOrders` 插入前排除本批中已 `FAILED` 的订单 | 单元测试：批内含已失败订单时不插入、不标记完成，其余订单正常；集成测试见 6.6 |
| 6.4 S1 配套 | 状态查询、受理审计、`DatabaseStockMismatchException` 注释按 6.1 节修改 | 单元测试：Outbox `FAILED` 与凭证 `FAILED` 两条路径都返回 `FAILED`；审计遇到 `FAILED` 调 `markFailed` 且不打 ERROR；对账快照不把 `FAILED` 计为未落库；积压指标不含 `FAILED` |
| 6.5 S2 | 按 6.2 节实现 `SeckillRedisFailoverWatcher`、两个计数器 | 单元测试：replid 不变 → 不重建；变化或 key 缺失 → 抢锁后只重建活跃券，完成后写入新 replid；抢锁失败 → 不重建；`role` 非 master → 跳过；`ABORTED` 重试 6 次后记 `failed` 且仍写入 replid；开关关闭 → 不运行 |
| 6.6 集成 | compose MySQL + Redis + Kafka | 券库存 1、两个订单（模拟 Redis 虚高）→ 一单 `COMPLETED`、一单 `FAILED`，`MANUAL_REVIEW` 与 DLT 增量为 0；失败订单的重复消息再投递一次 → 订单数仍为 1 |
| 6.7 告警 | 规则文件新增 `SeckillOrderFailedAtPersist`、`SeckillFailoverReconcileFailed`，规则测试同步补用例 | `promtool check rules`（19 条）与 `test rules` 通过；中文注释无乱码（UTF-8，无 BOM） |
| 6.8 全量 | 停掉 dev 应用后跑全量测试 | 全部通过（已知不稳定的 `SeckillOrderOutboxClaimIntegrationTest` 若失败，单独重跑通过即可） |
| 6.9 演练 | 重跑演练 2（下单压测中 kill Redis 主节点） | 切换后 30 s 内日志出现切换检测与活跃券重建 `COMPLETED`；`seckill_reconcile_failover_total{outcome="completed"}` 加一；压测结束后库存审计一致；所有返回 `PROCESSING` 的订单最终为 `COMPLETED` 或 `FAILED`，`MANUAL_REVIEW` 增量为 0。结果写入演练报告 |

### 故障演练（全部阶段合入后统一执行）

在最终分支构建镜像、`docker compose up -d --build app` 后执行，结果写入 `docs/drills/seckill-chain-fix-drills.md`：

1. **数据库中断 30 s**（阶段 1）：持续下单期间 `docker compose pause mysql`，30 s 后 `unpause`。通过：全部 `PROCESSING` 订单最终落库，`MANUAL_REVIEW` 增量为 0，`seckill_consumer_retries_total` 有增长，`SeckillConsumerRetrying` 告警触发。
2. **主节点故障**（阶段 4）：下单压测中 `docker compose kill redis-node-1`。通过：返回 `PROCESSING` 的订单全部最终落库或 `MANUAL_REVIEW`；切主期间只出现 `UNKNOWN` 或失败。
3. **无副本拒写**（阶段 4）：停掉两个副本后下单。通过：返回“结果未确认”，Redis 库存不变。演练后恢复副本。
4. **积压重投抑制**（阶段 3）：已由集成测试覆盖，演练中观察 `SeckillOutboxResendSuppressed` 告警。

### 演练中发现的补充修复

全部阶段合入后的演练暴露了以下问题，作为补充修复一并交付（分支 `feat/seckill-reconcile-audit`）：

| 步骤 | 问题 | 修复 | 验收标准 |
| --- | --- | --- | --- |
| F1 | DLT 消费者原地无限重试时没有任何指标或告警（3.4 节要求“原地重试并告警”），DLT 分区卡住只能从 INFO 日志看出 | DLT 工厂的 `DefaultErrorHandler` 挂重试监听器，计数 `seckill.dlt.retries{exception}`；告警 `SeckillDeadLetterRetrying`：`sum(increase(seckill_dlt_retries_total[10m])) > 0` | 单元测试；`promtool check rules` 通过；演练中触发 |
| F2 | 启动完整上下文的集成测试会消费 dev 环境的真实主 topic（`SeckillOrderOutboxMapperBatchIntegrationTest` 用独立消费组从头消费，把已清理券的旧消息打进 DLT，且该测试消费组在主 topic 上留下 19 万积压，使 `KafkaConsumerLagHigh` 持续误报；另两个全上下文测试与 dev 应用共用消费组抢分区） | 三个秒杀/缓存失效监听工厂读取 `hmdp.kafka.listeners.auto-startup`（默认 true）设置 `autoStartup`；全上下文测试将其设为 false | 全量测试后主 topic 与 DLT 的 dev 消费组 offset 不受测试影响 |
| F3 | `RefreshTokenInterceptor` 每次请求都 `EXPIRE` 登录态；Redis 因 `min-replicas-to-write` 拒写时，所有登录请求 500，影响面超出“秒杀暂停” | TTL 刷新改为尽力而为：捕获 Redis 写异常，限频 WARN 后继续处理请求（读取登录态失败仍按未登录处理） | 单元测试：`EXPIRE` 抛异常时请求继续且用户已设置 |
| F4 | 演练 3 需要在停副本前拿到资格令牌，否则请求在签发令牌时就失败，无法验证下单路径 | 演练脚本增加 `--prefetch-tokens`：故障注入前为全部用户签发资格令牌 | `bash -n` 通过；演练 3 按此执行 |
| F5 | `seckill.consumer.dlt{reason}` 按需注册，首次出现时值已是 1，Prometheus 的 `increase()` 看不到这次增长，重启后第一条进 DLT 的消息不会触发 `SeckillOrderDeadLettered` | 启动时以 0 预注册 `reason=poison` 与 `reason=permanent` 两个序列（`seckill.dlt.unrecoverable` 已是预注册的） | 单元测试：未发生任何 DLT 时两个序列已存在且为 0；演练中首条毒消息即触发告警 |
| F6 | F1 的重试监听器在**每次**失败投递时计数，包括第一次。spring-kafka 对不可重试异常（如 DLT 中的反序列化失败）也会以 `deliveryAttempt=1` 回调一次后立即走恢复器，因此每条 `unrecoverable` 消息都会让 `SeckillDeadLetterRetrying` 误报（演练中注入一条垃圾 DLT 记录即复现：`seckill_dlt_retries_total{exception="SerializationException"}` 增长） | 监听器只在 `deliveryAttempt >= 2` 时计数并打 WARN，即只统计真正的原地重试；`deliveryAttempt == 1` 不计数（可打 DEBUG） | 单元测试：`deliveryAttempt=1` 不计数，`2`、`3` 各计 1；演练：注入垃圾 DLT 记录只触发 `SeckillDeadLetterUnrecoverable`，不触发 `SeckillDeadLetterRetrying` |
| F7 | 部分告警难以在演练中现场触发（审计推迟、重投抑制、对账放弃需要构造特定状态；`SeckillConsumerRetrying` 的阈值需要约 2 分钟以上的数据库中断），告警表达式本身缺少回归保护 | 新增 promtool 规则单元测试（F10 后位于 `docker/monitoring/rule-tests/hm-dianping.test.yml`），覆盖本 spec 新增的全部秒杀告警：`SeckillConsumerRetrying`、`SeckillOrderDeadLettered`、`SeckillDeadLetterRetrying`、`SeckillDeadLetterUnrecoverable`、`SeckillOutboxResendSuppressed`、`SeckillReplicaUnconfirmed`、`SeckillAuditDeferred`、`SeckillReconcileAborted`。每个告警至少一个应触发用例和一个不应触发用例（低于阈值或无增长） | `promtool test rules docker/monitoring/rule-tests/hm-dianping.test.yml` 全部通过 |
| F8 | 对账重建“只能人工触发”，但代码里没有任何触发入口：`reconcileAll` / `reconcileVoucher` 没有调用方（定时任务在 `a3e6102` 中移除后未补入口）。运维无法执行 4C 所说的“迁移后缺库存 key 的券由对账重建处理”，`SeckillReconcileAborted` 也无法在现场出现 | ① `reconcileVoucher(Long)` 返回结果枚举 `SeckillReconcileOutcome { COMPLETED, ALREADY_RUNNING, ABORTED }`：拿不到闸门（`SET NX` 失败）为 `ALREADY_RUNNING`；等待暂停超时为 `ABORTED`（行为与计数不变）；正常完成为 `COMPLETED`。`reconcileAll` 行为不变（返回值可忽略）。② 在 `SeckillManualReviewController`（`/internal/seckill-orders`）新增 `POST /vouchers/{voucherId}/reconcile`，鉴权与现有接口完全相同（复用 `requireOperator`：未配置运维令牌 404，令牌错误 403，未登录 401）。同步执行，响应 `Result.ok(outcome.name())`，INFO 日志记录 operatorUserId、voucherId 和结果。不提供“全部重建”接口 | 控制器单元测试：未配置令牌 404、令牌错误 403、通过时调用服务并返回结果名；服务单元测试覆盖三种结果；现有对账测试全部通过；演练：占住 handoff 租约后调用接口返回 `ABORTED` 并触发 `SeckillReconcileAborted` |
| F9 | `WebExceptionAdvice` 的 `RuntimeException` 兜底处理器把 `ResponseStatusException` 也吞掉，返回 HTTP 200 “服务器异常”并打 ERROR 日志。`/internal/seckill-orders` 全部运维接口的 404/403/401 因此从未生效（鉴权本身有效：请求不会执行），控制器单元测试直接调用方法所以没有发现。演练中用错误令牌调用对账接口复现 | `WebExceptionAdvice` 增加 `ResponseStatusException` 处理器：按异常自带的状态码返回 `ResponseEntity<Result>`，body 为 `Result.fail(reason 或状态码短语)`，不打 ERROR 日志（4xx 不记日志，5xx 打 WARN） | 单元测试：`ResponseStatusException(FORBIDDEN)` 得到 403，`NOT_FOUND` 得到 404，其它 `RuntimeException` 仍为 200 “服务器异常”；演练：错误令牌调用返回 403 |
| F10 | F7 把规则单元测试文件放进了 `docker/monitoring/rules/`，而 `prometheus.yml` 用 `rule_files: /etc/prometheus/rules/*.yml` 加载该目录。测试文件不是规则组格式，Prometheus 重启后加载失败并反复重启，所有告警失效（此前运行中的实例没有重载，因此未暴露；HEAD 复验期间 Docker 重启后复现） | 把测试文件移到规则目录之外：`docker/monitoring/rule-tests/hm-dianping.test.yml`，其中 `rule_files` 改为指向 `../rules/hm-dianping.yml`；同步更新文件头注释与 `scripts/drills/README.md` 等文档里的 promtool 命令（挂载 `docker/monitoring` 整个目录） | `docker/monitoring/rules/` 下只剩规则文件；`promtool check rules` 17 条 SUCCESS；新路径 `promtool test rules` SUCCESS；`docker compose restart prometheus` 后 Prometheus ready，`/api/v1/rules` 含全部 17 条规则 |
| F11 | `SeckillAuditDeferred` 与 `SeckillReconcileAborted` 的 `summary`、`description` 在规则文件和规则测试文件中都是字面的 `?`（阶段 5 写入时中文丢失），告警能触发但内容不可读；规则测试把乱码当作期望值，所以未被发现 | 两个文件中这两条告警的注解统一改为：`SeckillAuditDeferred` summary `秒杀库存审计连续推迟达到 3 次`，description `有秒杀券仍存在未落库的 Handoff 记录或受理凭证，库存审计无法进行，请按日志中的 voucherId 排查卡住的订单`；`SeckillReconcileAborted` summary `秒杀对账重建已放弃`，description `过去 10 分钟内有对账等待 Handoff Relay 暂停确认超时，请检查持有该券租约的 Relay 实例是否假死，确认后重新调用对账接口`。文件以 UTF-8（无 BOM）保存，其它内容不变 | 两个文件中不再有连续的 `?`；`promtool check rules` 17 条 SUCCESS；`promtool test rules` SUCCESS；重启 Prometheus 后 `/api/v1/rules` 中两条告警的注解为上述中文 |
| F12 | 对账重建的竞态：`SeckillReconciliationSnapshotReader.read` 在 REPEATABLE READ 快照中读取库存与未落库 Outbox，但 `mergeHandoffReservations` 在事务**外**用 `outboxMapper.findByOrderId` 判断 Handoff 成员是否已有 Outbox。受理审计不受恢复闸门约束，若它在快照之后、该检查之前为一个仅存在于 Handoff 的订单补写 Outbox，该订单既不在快照的未落库集合里，也不被计为“仅 Handoff”，`expectedStock` 多 1（Redis 可能多受理一单，MySQL 条件扣减兜底后进入人工核对） | ① 对账先读取 Handoff 全部成员（闸门与 Relay 暂停后该集合不变）并解析出 orderId 列表，再调用快照读取。② `SeckillReconciliationSnapshotReader.read(voucherId, handoffOrderIds)` 在同一个 REPEATABLE READ 只读事务内，额外查询这些 orderId 中**任意状态**已存在 Outbox 记录的集合（新增 mapper 方法，如 `selectExistingOrderIds(List<Long>)`，按每批 500 个分批 `IN` 查询），作为 `Snapshot` 的新字段返回。③ `mergeHandoffReservations` 改用快照内的这个集合判断，删除事务外的 `findByOrderId` 调用；“仅 Handoff”= 未出现在快照 Outbox 中的成员。Handoff 用户仍全部加入购买人集合。其余逻辑、闸门、租约、`seckill_rebuild.lua` 不变 | 单元测试：快照报告某 Handoff 订单当时不在 Outbox，而事务外查询会返回该记录（模拟审计在快照后补写）时，`expectedStock = stock − 未落库数 − 1`；快照中已存在（任意状态，含 COMPLETED）的 Handoff 成员不计入仅 Handoff；超过 500 个 orderId 时分批查询。快照读取器单元测试：空列表不查库。现有对账单元测试与 `SeckillOrderReconciliationIntegrationTest` 通过；全量测试通过 |

另记录一条演练结论（不改代码）：`docker compose pause mysql` 冻结进程但不断开 TCP 连接，消费者的 JDBC 调用会挂起而不是抛异常，重试路径不会被触发；因此“数据库中断”演练同时执行 `pause`（挂起）与 `stop`（连接拒绝）两种变体。
