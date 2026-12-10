# 秒杀订单排空压测

仅测 Outbox → Kafka → 消费落库；准备数据不计时。请先由操作者启动并确认 MySQL、Kafka、Redis 和应用正常，使用已完成 Flyway 迁移的测试数据库。测试会写入券、订单和 Outbox；请勿与其他负载混跑，死锁计数是整个 MySQL 实例的增量。

在仓库根目录使用 Git Bash 或 Linux Bash：

```bash
# 单个 app：由操作者先启动基础服务和 app
docker compose -p hm-dianping-dev up -d
bash load-tests/drain/seckill-drain-bench.sh -n 100000 -o load-tests/jmeter/results/stage2-baseline.md

# app + 2 个 worker（需要 Docker Compose v2.24+，支持 !reset）
docker compose -p hm-dianping-dev -f compose.yaml -f load-tests/drain/compose.workers.yaml up -d --scale app-worker=2 app-worker
bash load-tests/drain/seckill-drain-bench.sh -n 100000 -o load-tests/jmeter/results/stage3-scalability.md
```

参数：`-n` 指定条数（默认 100000），`-v` 指定未使用的券 ID（默认 9100000000 + 当前 epoch 秒），`-t` 指定超时秒数（默认 900），`-o` 将 Markdown 结果追加到已有目录下的文件，`--keep` 保留数据。可用环境变量 `MYSQL_CONTAINER`、`KAFKA_CONTAINER` 和 `HMDP_SECKILL_ORDER_TOPIC` 覆盖容器名及 topic；topic 默认 `hmdp.seckill-order.v1`，应用若使用其他配置需同步设置。记录实际的消费者并发（默认每实例 6，可由 `HMDP_SECKILL_ORDER_CONSUMER_CONCURRENCY` 修改），以及实际应用实例数和分区数，便于比较。

结果按实际完成数计算 TPS，超时返回 FAIL；所有事件完成、库存为 0 且有效订单数等于 N 才返回 PASS。脚本默认清理本次数据，`--keep` 便于排查。超时或中断后可能仍有 Kafka 消息在途，清理后消费者可能继续重试；应在隔离的测试环境运行并由操作者处理残留消息。数据在单个事务提交后立即可供消费，计时在提交及基线读取完成后开始，可能漏计提交后的短暂处理时间；小 N 的秒级计时精度尤其有限。
