# Redis 秒杀故障演练

在仓库根目录的 Git Bash 中执行。先构建并启动最终分支的 Compose 环境，确认 MySQL、Kafka、Redis 主从和 Sentinel 健康，应用可通过 `http://127.0.0.1:18081` 访问。以下命令只关闭应用的秒杀固定限流及自适应限流；压力反馈使用同一自适应配置。恢复普通配置时去掉 override 并重建 app。

```bash
docker compose -p hm-dianping-dev -f compose.yaml -f scripts/drills/compose.drill.yaml up -d --no-deps app
```

脚本依赖 Git Bash 常用工具、`curl` 和 `docker`，不需要 jq 或容器内 Python。默认项目名为 `hm-dianping-dev`；若不同，设置 `COMPOSE_PROJECT` 并同步修改故障命令。演练使用 shopId 1、临时登录态和新建秒杀券，结束时默认删除该券、订单、outbox 和 Redis 数据；TSV、原始响应、命令日志和报告保留在启动时打印的临时目录。若要调查故障，请使用 `--keep`，并在调查后自行清理。请仅在隔离的演练环境执行，确保没有其他人操作演练券。

脚本先创建券和登录态，并在故障注入前并发预取每个用户的资格令牌；使用 `--prefetch-tokens` 时，还会确认每个用户均已取得令牌，失败则终止演练。令牌有效期默认 30 秒；演练 override 将其放宽到 600 秒（Git Bash 下逐用户 curl 较慢，2000 用户的预取与下单会超过 30 秒）。`--fault-at 0` 是特殊屏障：先执行完故障命令再发送 POST；其他偏移的故障和恢复命令都在后台按下单开始时间执行。脚本等待这两个命令结束后再检查队列。可用 `-u`、`-c`、`-s`、`-b`、`--drain-timeout` 调整用户数、并发、库存、服务地址和排空超时；`-o` 追加 Markdown 报告。故障或恢复命令必须自行在需要时恢复服务。

## 演练 2：主节点故障

下例假设当前主节点是 `redis-node-1`，开始前应先确认；切主完成后恢复旧节点。应根据实际负载调整用户数和并发，使故障确实发生在下单期间。可检查临时目录中的 `fault.log`、`recover.log` 和逐用户结果。

```bash
bash scripts/drills/seckill-order-drill.sh -u 2000 -c 20 -o docs/drills/seckill-chain-fix-drills.md \
  --fault-at 5 --fault-cmd "docker compose -p hm-dianping-dev kill redis-node-1" \
  --recover-at 30 --recover-cmd "docker compose -p hm-dianping-dev start redis-node-1"
```

检查报告：所有 `PROCESSING` 必须落库或进入 `MANUAL_REVIEW`，`LOST` 和仅存 Redis 数量均为零，库存差额为零。切主期间应只有 `UNKNOWN` 或失败，不能出现虚假成功；结合记录时间和故障日志人工核实故障窗口。脚本的 PASS 只覆盖报告中的自动核对条件和故障命令成功，不能单独证明故障确实发生在流量期间。

## 演练 3：无副本拒写

先确认当前主节点以及两个副本；若发生过切主，替换命令中的节点名称。以下示例假设主节点为 node 1。脚本预取令牌后停止两个副本，60 秒时恢复副本，以便检查和清理。应确认令牌在下单时仍有效，必要时减少用户数。若脚本被中断或恢复命令失败，立即手动启动两个副本。

```bash
bash scripts/drills/seckill-order-drill.sh -u 100 -c 20 -o docs/drills/seckill-chain-fix-drills.md \
  --prefetch-tokens --expect-unchanged-stock --fault-at 0 --fault-cmd "docker compose -p hm-dianping-dev stop redis-node-2 redis-node-3" \
  --recover-at 60 --recover-cmd "docker compose -p hm-dianping-dev start redis-node-2 redis-node-3"
```

预期所有下单返回“抢购结果未确认”（`UNKNOWN`），没有 `PROCESSING`，Redis 库存保持不变。报告列出初始和最终 Redis 库存；`--expect-unchanged-stock` 要求两者都等于配置的 `STOCK` 且所有响应为 `UNKNOWN`，并保留通用核对条件。

## 报告与清理

脚本等待本券 outbox 的 `PENDING`/`SENT` 清空且 handoff ZSet 为空，然后按订单 ID 核对持久订单、人工核对和 Redis 受理凭证。`UNKNOWN` 不存在允许但会计数；人工核对库存计数排除已存在的有效订单，避免重复计算。排空超时、故障命令失败、`LOST`、仅在 Redis 中的订单或库存差额会使通用结果为 FAIL。报告还包含逐用户 TSV 路径；敏感的临时令牌及响应文件应在调查结束后删除。

默认清理可能在失败或超时后删除测试证据和未处理数据；调查演练时应加 `--keep`。若 Redis 或 MySQL 不可用导致清理失败，脚本会打印 runId 和 voucherId，恢复服务后按这些标识人工清理。故障注入对环境有影响，务必确认节点均已恢复。

## 告警演练：积压、凭证滞留与对账放弃

`compose.alerts.yaml` 叠加在 `compose.drill.yaml` 之上，用于现场触发 `SeckillOutboxResendSuppressed`、`SeckillAuditDeferred` 和 `SeckillReconcileAborted`。它关闭全部 Kafka 消费者，把 SENT 复查周期改为 30 秒，把库存审计改为每 20 秒一次，并从环境变量读取运维令牌。演练结束后必须以普通配置重建 app，否则消费者不会启动。

```bash
export HMDP_SECKILL_OPERATOR_TOKEN=$(openssl rand -hex 16)
docker compose -p hm-dianping-dev -f compose.yaml -f scripts/drills/compose.drill.yaml -f scripts/drills/compose.alerts.yaml up -d --no-deps app
bash load-tests/drain/seckill-drain-bench.sh -n 12000 -v <新券ID> -t 60 --keep   # 积压超过 resend-max-lag
bash scripts/drills/seckill-order-drill.sh -u 50 -c 10 --keep --drain-timeout 20  # 未闭环凭证；该次结果预期为 FAIL
# 模拟持有租约的实例假死，然后触发对账：预期等待 30 秒后返回 ABORTED
redis-cli SET "seckill:{<券ID>}:handoff:lease" drill-hung-instance PX 600000
curl -X POST -H "authorization: <演练 admin 登录态>" -H "X-Seckill-Operator-Token: $HMDP_SECKILL_OPERATOR_TOKEN" \
  http://127.0.0.1:18081/internal/seckill-orders/vouchers/<券ID>/reconcile
```

`SeckillOutboxResendSuppressed` 需要持续 10 分钟才会触发。恢复步骤：先删除伪造的租约，再执行 `docker compose -p hm-dianping-dev -f compose.yaml up -d --no-deps app`，确认积压清零且订单无重复，最后按演练报告中的方式清理演练数据。
