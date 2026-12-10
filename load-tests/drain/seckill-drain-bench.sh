#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "Usage: $0 [-n N] [-v VOUCHER_ID] [-t TIMEOUT_SECONDS] [-o FILE] [--keep]"
}

n=100000
voucher_id=$((9100000000 + $(date +%s)))
timeout=900
output_file=
keep=0
while (($#)); do
  case "$1" in
    -n|-v|-t|-o)
      (($# >= 2)) || { usage >&2; exit 2; }
      case "$1" in
        -n) n=$2 ;; -v) voucher_id=$2 ;; -t) timeout=$2 ;; -o) output_file=$2 ;;
      esac
      shift 2 ;;
    --keep) keep=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done

# The order ID namespace is -(voucher_id * 100000000 + sequence).
for value in "$n" "$voucher_id" "$timeout"; do
  [[ $value =~ ^[1-9][0-9]*$ && ${#value} -le 11 ]] || {
    echo 'N, voucher ID and timeout must be positive decimal integers without leading zeroes.' >&2; exit 2;
  }
done
((n <= 100000000 && voucher_id <= 92233720367 && timeout <= 2147483647)) || {
  echo 'Limits: N <= 100000000, voucher ID <= 92233720367, timeout <= 2147483647.' >&2; exit 2;
}

mysql_container=${MYSQL_CONTAINER:-hm-dianping-dev-mysql-1}
kafka_container=${KAFKA_CONTAINER:-hm-dianping-dev-kafka-1}
topic=${HMDP_SECKILL_ORDER_TOPIC:-hmdp.seckill-order.v1}
mysql_exec() {
  MSYS_NO_PATHCONV=1 docker exec -i "$mysql_container" mysql -uroot -p123456 hmdp --batch --skip-column-names "$@"
}
query() { mysql_exec -e "$1"; }

owned=0
cleanup() {
  local rc=$?
  trap - EXIT
  if ((owned && !keep)); then
    echo "Cleaning up voucher $voucher_id..." >&2
    # Lock stock first so an already-running consumer completes before deletion.
    if ! query "START TRANSACTION;
      SELECT stock FROM tb_seckill_voucher WHERE voucher_id = $voucher_id FOR UPDATE;
      DELETE FROM tb_seckill_order_outbox WHERE voucher_id = $voucher_id;
      DELETE FROM tb_voucher_order WHERE voucher_id = $voucher_id;
      DELETE FROM tb_seckill_voucher WHERE voucher_id = $voucher_id;
      DELETE FROM tb_voucher WHERE id = $voucher_id;
      COMMIT;" >/dev/null; then
      echo "Cleanup failed; inspect voucher $voucher_id manually." >&2
      rc=1
    fi
  elif ((owned)); then
    echo "Keeping benchmark data for voucher $voucher_id." >&2
  fi
  exit "$rc"
}
trap cleanup EXIT

low_order=$((-(voucher_id * 100000000 + n)))
high_order=$((-(voucher_id * 100000000 + 1)))
existing=$(query "SELECT (SELECT COUNT(*) FROM tb_voucher WHERE id=$voucher_id) +
  (SELECT COUNT(*) FROM tb_seckill_voucher WHERE voucher_id=$voucher_id) +
  (SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=$voucher_id OR id BETWEEN $low_order AND $high_order) +
  (SELECT COUNT(*) FROM tb_seckill_order_outbox WHERE voucher_id=$voucher_id OR order_id BETWEEN $low_order AND $high_order OR event_id LIKE 'drain-$voucher_id-%');")
[[ $existing == 0 ]] || { echo 'Voucher or benchmark IDs already exist; choose another voucher ID.' >&2; exit 1; }
query "SET GLOBAL innodb_monitor_enable='lock_deadlocks';" >/dev/null

echo "Inserting $n events for voucher $voucher_id (not timed)..." >&2
# One transaction makes all batches visible together. Cross-joined digits avoid
# depending on the server's recursive CTE depth setting.
deadlocks_before=$({
  printf '%s\n' 'START TRANSACTION;'
  printf "INSERT INTO tb_voucher (id,title,pay_value,actual_value,type,status) VALUES (%s,'Drain benchmark',1,1,1,1);\n" "$voucher_id"
  printf "INSERT INTO tb_seckill_voucher (voucher_id,stock,begin_time,end_time) VALUES (%s,%s,NOW() - INTERVAL 1 DAY,NOW() + INTERVAL 1 DAY);\n" "$voucher_id" "$n"
  offset=0
  while ((offset < n)); do
    batch=$((n - offset)); ((batch > 5000)) && batch=5000
    cat <<SQL
INSERT INTO tb_seckill_order_outbox
  (event_id,order_id,voucher_id,user_id,auto_issued,status,retry_count,next_retry_time,created_time,updated_time)
SELECT CONCAT('drain-$voucher_id-', $offset + seq + 1),
  -($voucher_id * 100000000 + $offset + seq + 1), $voucher_id, $offset + seq + 1,
  0, 'PENDING', 0, NOW() - INTERVAL 1 SECOND, NOW(), NOW()
FROM (SELECT a.d + 10*b.d + 100*c.d + 1000*d.d AS seq
      FROM (SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
      CROSS JOIN (SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b
      CROSS JOIN (SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) c
      CROSS JOIN (SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) d) numbers
WHERE seq < $batch;
SQL
    offset=$((offset + batch))
  done
  printf '%s\n' "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks';" 'COMMIT;'
} | mysql_exec)
owned=1
[[ $deadlocks_before =~ ^[0-9]+$ ]] || { echo 'Cannot read lock_deadlocks metric.' >&2; exit 1; }
start=$(date +%s)
completed=0
last_progress=0
while :; do
  completed=$(query "SELECT COUNT(*) FROM tb_seckill_order_outbox WHERE voucher_id=$voucher_id AND status='COMPLETED';")
  now=$(date +%s)
  elapsed=$((now - start))
  ((completed == n || elapsed >= timeout)) && break
  if ((elapsed >= last_progress + 10)); then
    echo "Progress: $completed/$n completed after ${elapsed}s" >&2
    last_progress=$elapsed
  fi
  sleep 1
done

deadlocks_after=$(query "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks';")
stock=$(query "SELECT stock FROM tb_seckill_voucher WHERE voucher_id=$voucher_id;")
orders=$(query "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=$voucher_id AND status <> 4;")
statuses=$(query "SELECT status, COUNT(*) FROM tb_seckill_order_outbox WHERE voucher_id=$voucher_id GROUP BY status ORDER BY status;" | awk -F '\t' '{printf "%s%s=%s", sep, $1, $2; sep=", "}')
partitions=$(MSYS_NO_PATHCONV=1 docker exec "$kafka_container" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic "$topic" 2>/dev/null | awk '{for (i=1;i<=NF;i++) if ($i == "PartitionCount:") {print $(i+1); exit}}' || true)
partitions=${partitions:-unknown}
app_containers=$(docker ps --filter 'name=hm-dianping-dev-app' --format '{{.ID}}' | awk 'END {print NR}')
tps=$(awk -v count="$completed" -v seconds="$elapsed" 'BEGIN {if (seconds > 0) printf "%.2f", count / seconds; else print "N/A (<1 s)"}')
result=FAIL
[[ $completed == "$n" && $stock == 0 && $orders == "$n" ]] && result=PASS
report=$(printf '### Seckill drain benchmark\n\n- Voucher ID: %s\n- N: %s\n- Elapsed seconds: %s\n- TPS (completed / elapsed): %s\n- Deadlock delta: %s\n- Final stock: %s (expected 0)\n- Valid orders: %s (expected %s)\n- Outbox statuses: %s\n- Topic: %s; partitions: %s\n- Running app containers: %s\n- Result: **%s**\n' \
  "$voucher_id" "$n" "$elapsed" "$tps" "$((deadlocks_after - deadlocks_before))" "$stock" "$orders" "$n" "${statuses:-none}" "$topic" "$partitions" "$app_containers" "$result")
printf '%s\n' "$report"
if [[ -n $output_file ]]; then printf '%s\n\n' "$report" >> "$output_file"; fi
[[ $result == PASS ]]
