#!/usr/bin/env bash
# Redis fault drill. Run from the repository root in Git Bash or Linux Bash.
set -uo pipefail

users=2000 concurrency=20 stock='' base_url=http://127.0.0.1:18081 result_md=''
fault_at='' fault_cmd='' recover_at='' recover_cmd='' drain_timeout=300 keep=0 prefetch_tokens=0 expect_unchanged_stock=0
project=${COMPOSE_PROJECT:-hm-dianping-dev}
mysql_container=${project}-mysql-1
usage() {
  echo 'Usage: seckill-order-drill.sh [-u USERS] [-c CONCURRENCY] [-s STOCK] [-b BASE_URL] [-o RESULT_MD] [--fault-at SEC --fault-cmd CMD] [--recover-at SEC --recover-cmd CMD] [--drain-timeout SEC] [--prefetch-tokens] [--expect-unchanged-stock] [--keep]'
}
while (($#)); do
  case "$1" in
    -u|-c|-s|-b|-o|--fault-at|--fault-cmd|--recover-at|--recover-cmd|--drain-timeout)
      (($# >= 2)) || { usage >&2; exit 2; }
      case "$1" in
        -u) users=$2;; -c) concurrency=$2;; -s) stock=$2;; -b) base_url=${2%/};; -o) result_md=$2;;
        --fault-at) fault_at=$2;; --fault-cmd) fault_cmd=$2;; --recover-at) recover_at=$2;;
        --recover-cmd) recover_cmd=$2;; --drain-timeout) drain_timeout=$2;;
      esac; shift 2;;
    --prefetch-tokens) prefetch_tokens=1; shift;; --expect-unchanged-stock) expect_unchanged_stock=1; shift;;
    --keep) keep=1; shift;; -h|--help) usage; exit 0;; *) usage >&2; exit 2;;
  esac
done
stock=${stock:-$users}
for n in "$users" "$concurrency" "$stock" "$drain_timeout"; do
  [[ $n =~ ^[0-9]+$ ]] || { echo 'Numeric options must be non-negative integers' >&2; exit 2; }
done
((users > 0 && concurrency > 0 && stock <= 2147483647 && users <= 1000000)) || { echo 'Invalid users, concurrency or stock' >&2; exit 2; }
for n in "$fault_at" "$recover_at"; do [[ -z $n || $n =~ ^[0-9]+$ ]] || { echo 'Offsets must be non-negative integers' >&2; exit 2; }; done
[[ -z $fault_at && -z $fault_cmd || -n $fault_at && -n $fault_cmd ]] || { echo 'Specify both fault options' >&2; exit 2; }
[[ -z $recover_at && -z $recover_cmd || -n $recover_at && -n $recover_cmd ]] || { echo 'Specify both recovery options' >&2; exit 2; }

run_id="$(date +%s)-$$-${RANDOM}"
user_base=$((9500000000 + $(date +%s) * 100000 + RANDOM))
run_dir=$(mktemp -d "${TMPDIR:-/tmp}/seckill-drill-${run_id}.XXXXXX") || exit 1
voucher_id='' master='' admin_token="drill-${run_id}-admin" cleanup_needed=0
echo "Run directory: $run_dir"

# Sentinel has no client password in docker/redis/sentinel.conf; its auth-pass is
# for connections to Redis. Validate ROLE even when an address maps correctly.
discover_master() {
  local s addr host node ips role attempt
  for ((attempt=0; attempt<30; attempt++)); do
    for s in 1 2 3; do
      addr=$(MSYS_NO_PATHCONV=1 docker exec "${project}-redis-sentinel-${s}-1" redis-cli --raw -p 26379 SENTINEL get-master-addr-by-name hmdp-master 2>/dev/null | tr -d '\r') || continue
      host=${addr%%$'\n'*}; [[ -n $host ]] || continue
      for node in 1 2 3; do
        local container="${project}-redis-node-${node}-1"
        ips=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$container" 2>/dev/null) || continue
        if [[ $host == "redis-node-$node" || $host == "$container" || " $ips " == *" $host "* ]]; then
          role=$(MSYS_NO_PATHCONV=1 docker exec "$container" redis-cli --raw -a 123456 ROLE 2>/dev/null | tr -d '\r') || continue
          if [[ ${role%%$'\n'*} == master ]]; then master=$container; return 0; fi
        fi
      done
    done
    sleep 1
  done
  echo 'Unable to discover a Sentinel-confirmed Redis master' >&2; return 1
}
redis() {
  local out attempt
  for ((attempt=0; attempt<3; attempt++)); do
    [[ -n $master ]] || discover_master || return 1
    if out=$(MSYS_NO_PATHCONV=1 docker exec "$master" redis-cli --raw -a 123456 "$@" 2>/dev/null) &&
       [[ ! $out =~ ^(\(error\)|ERR|READONLY|NOREPLICAS|MASTERDOWN|LOADING|NOAUTH|MOVED|ASK|CLUSTERDOWN|TRYAGAIN|WRONGTYPE|BUSY|OOM)([[:space:]]|$) ]]; then
      printf '%s\n' "$out"; return 0
    fi
    master=''; discover_master || return 1; sleep 1
  done
  echo "Redis command failed: $1" >&2; return 1
}
mysql() { MSYS_NO_PATHCONV=1 docker exec "$mysql_container" mysql -N -B -uroot -p123456 hmdp -e "$1" 2>/dev/null | tr -d '\r'; }

# Extract primitive fields from the known compact Result payload. Escaped quotes
# in messages are retained; tabs/newlines are removed before writing TSV.
json_string() { printf '%s' "$1" | sed -nE "s/.*\"$2\"[[:space:]]*:[[:space:]]*\"(([^\"\\\\]|\\\\.)*)\".*/\1/p"; }
json_data() { printf '%s' "$1" | sed -nE 's/.*"data"[[:space:]]*:[[:space:]]*"?([A-Za-z0-9_-]+)"?.*/\1/p'; }
json_bool() { printf '%s' "$1" | sed -nE 's/.*"success"[[:space:]]*:[[:space:]]*(true|false).*/\1/p'; }
http() {
  local output=$1; shift
  HTTP_CODE=$(curl -sS --connect-timeout 5 --max-time 30 -o "$output" -w '%{http_code}' "$@") || HTTP_CODE=000
}
export base_url voucher_id run_id run_dir prefetch_tokens
export -f json_string json_data json_bool http
prefetch() {
  local i=$1 body token success
  http "$run_dir/token-$i.json" -H "authorization: drill-${run_id}-${i}" "$base_url/voucher-order/seckill/token/$voucher_id"
  printf '%s' "$HTTP_CODE" > "$run_dir/token-http-$i"
  body=$(cat "$run_dir/token-$i.json"); token=$(json_data "$body"); success=$(json_bool "$body")
  if [[ $HTTP_CODE == 200 && $success == true && -n $token ]]; then printf '%s' "$token" > "$run_dir/access-$i"; fi
}
order() {
  local i=$1 body success status id error token code
  if [[ -s $run_dir/access-$i ]]; then
    token=$(cat "$run_dir/access-$i")
    http "$run_dir/order-$i.json" -X POST -H "authorization: drill-${run_id}-${i}" --get --data-urlencode "accessToken=$token" "$base_url/voucher-order/seckill/$voucher_id"
    body=$(cat "$run_dir/order-$i.json"); code=$HTTP_CODE
  else
    body=$(cat "$run_dir/token-$i.json"); code=$(cat "$run_dir/token-http-$i"); [[ $code != 200 ]] || code=TOKEN_ERROR
  fi
  success=$(json_bool "$body"); status=$(json_string "$body" status); id=$(json_string "$body" orderId); error=$(json_string "$body" errorMsg)
  error=$(printf '%s' "$error" | tr '\t\r\n' '   ')
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$i" "$code" "${success:--}" "${status:--}" "${id:--}" "${error:--}" "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" > "$run_dir/record-$i"
}
export -f prefetch order
parallel_users() { seq 1 "$users" | xargs -n 1 -P "$concurrency" bash -c "$1 \"\$1\"" _; }

cleanup() {
  local key cursor batch reply token_script
  ((keep)) && { echo "Kept voucher $voucher_id, login keys and $run_dir"; return 0; }
  echo 'Cleaning up drill data...'
  token_script='for i=0,tonumber(ARGV[2]) do redis.call("DEL", "login:token:drill-"..ARGV[1].."-"..i) end; redis.call("DEL", "login:token:drill-"..ARGV[1].."-admin"); return 1'
  if ! redis EVAL "$token_script" 0 "$run_id" "$users" >/dev/null; then echo 'WARNING: login token cleanup failed' >&2; return 1; fi
  if [[ -n $voucher_id ]]; then
    # Scan repeatedly from cursor zero after deletion, to avoid skipping keys.
    while :; do
      reply=$(redis SCAN 0 MATCH "seckill:{$voucher_id}:*" COUNT 500) || return 1
      cursor=${reply%%$'\n'*}; batch=${reply#*$'\n'}
      if [[ $reply == "$cursor" ]]; then batch=''; fi
      if [[ -n $batch ]]; then
        while IFS= read -r key; do [[ -z $key ]] || redis DEL "$key" >/dev/null || return 1; done <<< "$batch"
      elif [[ $cursor == 0 ]]; then break
      else
        # Sparse SCAN pages require cursor advancement without deleting.
        while [[ $cursor != 0 && -z $batch ]]; do
          reply=$(redis SCAN "$cursor" MATCH "seckill:{$voucher_id}:*" COUNT 500) || return 1
          cursor=${reply%%$'\n'*}; batch=${reply#*$'\n'}; [[ $reply != "$cursor" ]] || batch=''
        done
        if [[ -n $batch ]]; then while IFS= read -r key; do [[ -z $key ]] || redis DEL "$key" >/dev/null || return 1; done <<< "$batch"; else break; fi
      fi
    done
    mysql "DELETE FROM tb_seckill_order_outbox WHERE voucher_id=$voucher_id; DELETE FROM tb_voucher_order WHERE voucher_id=$voucher_id; DELETE FROM tb_seckill_voucher WHERE voucher_id=$voucher_id; DELETE FROM tb_voucher WHERE id=$voucher_id;" || return 1
  fi
}
on_exit() {
  local rc=$?
  trap - EXIT
  if ((cleanup_needed)); then cleanup || { echo "WARNING: cleanup incomplete; voucher=$voucher_id run=$run_id" >&2; rc=1; }; fi
  exit "$rc"
}
trap on_exit EXIT

discover_master || exit 1
cleanup_needed=1
setup_script='for i=0,tonumber(ARGV[2]) do local k="login:token:drill-"..ARGV[1].."-"..i; redis.call("HSET",k,"id",string.format("%.0f",tonumber(ARGV[3])+i),"nickName","drill-"..i,"credits","0","level","0"); redis.call("EXPIRE",k,3600) end; local k="login:token:drill-"..ARGV[1].."-admin"; redis.call("HSET",k,"id",ARGV[3],"nickName","drill-admin","credits","0","level","0"); redis.call("EXPIRE",k,3600); return 1'
redis EVAL "$setup_script" 0 "$run_id" "$users" "$user_base" >/dev/null || exit 1
begin=$(date -d '1 minute ago' '+%Y-%m-%dT%H:%M:%S'); end=$(date -d '1 hour' '+%Y-%m-%dT%H:%M:%S')
body="{\"shopId\":1,\"title\":\"Redis drill $run_id\",\"subTitle\":\"fault drill\",\"rules\":\"test only\",\"payValue\":100,\"actualValue\":100,\"type\":1,\"status\":1,\"stock\":$stock,\"beginTime\":\"$begin\",\"endTime\":\"$end\",\"acceptanceMode\":\"redis-handoff\"}"
http "$run_dir/voucher.json" -X POST -H 'Content-Type: application/json' -H "authorization: $admin_token" --data "$body" "$base_url/voucher/seckill"
response=$(cat "$run_dir/voucher.json"); voucher_id=$(json_data "$response")
[[ $HTTP_CODE == 200 && $(json_bool "$response") == true && $voucher_id =~ ^[0-9]+$ ]] || { echo "Voucher creation failed: HTTP $HTTP_CODE $response" >&2; voucher_id=''; exit 1; }
export voucher_id
initial_redis_stock=$(redis GET "seckill:{$voucher_id}:stock") || exit 1
[[ $initial_redis_stock =~ ^[0-9]+$ && $initial_redis_stock -eq $stock ]] || { echo 'Initial Redis stock does not match configured stock' >&2; exit 1; }
echo "Voucher: $voucher_id; initial Redis stock: $initial_redis_stock"
echo 'Preparing access tokens before fault injection'
parallel_users prefetch || { echo 'Access-token workers failed' >&2; exit 1; }
if ((prefetch_tokens)); then
  for ((i=1; i<=users; i++)); do
    [[ -s $run_dir/access-$i ]] || { echo "Access-token prefetch failed for user $i" >&2; exit 1; }
  done
fi

# Fault offsets start immediately before POST traffic. Offset zero is a barrier:
# wait for that fault command before sending orders (useful for no-replica drills).
fault_pid='' recover_pid='' fault_failed=0
if [[ -n $recover_at ]]; then ( sleep "$recover_at"; bash -c "$recover_cmd" ) >"$run_dir/recover.log" 2>&1 & recover_pid=$!; fi
if [[ -n $fault_at ]]; then
  ( sleep "$fault_at"; bash -c "$fault_cmd" ) >"$run_dir/fault.log" 2>&1 & fault_pid=$!
  if ((fault_at == 0)); then wait "$fault_pid" || fault_failed=1; fault_pid=''; fi
fi
parallel_users order || fault_failed=1
[[ -z $fault_pid ]] || wait "$fault_pid" || fault_failed=1
[[ -z $recover_pid ]] || wait "$recover_pid" || fault_failed=1
for ((i=1; i<=users; i++)); do
  if [[ -f $run_dir/record-$i ]]; then cat "$run_dir/record-$i"; else printf '%s\tWORKER_ERROR\t-\t-\t-\t-\t%s\n' "$i" "$(date -u '+%Y-%m-%dT%H:%M:%SZ')"; fault_failed=1; fi
done > "$run_dir/records.tsv"

echo 'Waiting for outbox and handoff to drain...'
deadline=$((SECONDS + drain_timeout)); drained=0
while :; do
  pending=$(mysql "SELECT COUNT(*) FROM tb_seckill_order_outbox WHERE voucher_id=$voucher_id AND status IN ('PENDING','SENT');") || pending=''
  handoff=$(redis ZCARD "seckill:{$voucher_id}:handoff") || handoff=''
  if [[ $pending == 0 && $handoff == 0 ]]; then drained=1; break; fi
  ((SECONDS >= deadline)) && break
  sleep 2
done

# Snapshot IDs as text: order IDs can exceed awk's exact numeric range.
mysql "SELECT id FROM tb_voucher_order WHERE voucher_id=$voucher_id;" > "$run_dir/orders" || exit 1
mysql "SELECT order_id, status FROM tb_seckill_order_outbox WHERE voucher_id=$voucher_id;" > "$run_dir/outbox" || exit 1
active=$(mysql "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=$voucher_id AND status <> 4;") || exit 1
manual=$(mysql "SELECT COUNT(*) FROM tb_seckill_order_outbox o WHERE o.voucher_id=$voucher_id AND o.status='MANUAL_REVIEW' AND NOT EXISTS (SELECT 1 FROM tb_voucher_order v WHERE v.id=o.order_id AND v.voucher_id=o.voucher_id AND v.status <> 4);") || exit 1
redis_stock=$(redis GET "seckill:{$voucher_id}:stock") || exit 1
redis HKEYS "seckill:{$voucher_id}:accepted" > "$run_dir/accepted" || exit 1
[[ $active =~ ^[0-9]+$ && $manual =~ ^[0-9]+$ && $redis_stock =~ ^[0-9]+$ ]] || { echo 'Invalid inventory snapshot' >&2; exit 1; }
diff=$((redis_stock + active + manual - stock))
awk -F '\t' 'FILENAME==ARGV[1] {if ($1 != "") orders["x"$1]=1; next} {outbox["x"$1]=$2} END {for (id in orders) print id "\tPERSISTED"; for (id in outbox) if (!(id in orders)) print id "\t" outbox[id]}' "$run_dir/orders" "$run_dir/outbox" > "$run_dir/states"
awk -F '\t' 'FILENAME==ARGV[1] {state[$1]=$2; next} $4=="PROCESSING" || $4=="UNKNOWN" {id=$5; s=state["x"id]; if (id !~ /^[0-9]+$/) s="MISSING_ORDER_ID"; else if (s=="PERSISTED") s="persisted"; else if (s=="MANUAL_REVIEW") s="manual review"; else s="absent"; print $4 "\t" id "\t" s}' "$run_dir/states" "$run_dir/records.tsv" > "$run_dir/classified"
awk -F '\t' 'FILENAME==ARGV[1] {known[$1]=1; next} $1 != "" && !("x"$1 in known) {print $1}' "$run_dir/states" "$run_dir/accepted" > "$run_dir/only-redis"
lost=$(awk -F '\t' '$1=="PROCESSING" && $3!="persisted" && $3!="manual review" {n++} END {print n+0}' "$run_dir/classified")
only=$(awk 'END {print NR+0}' "$run_dir/only-redis")
classified=$(awk 'END {print NR+0}' "$run_dir/classified")
verdict=PASS
((drained && !fault_failed && classified > 0 && lost == 0 && only == 0 && diff == 0)) || verdict=FAIL
if ((expect_unchanged_stock)); then
  unknown=$(awk -F '\t' '$2=="200" && $4=="UNKNOWN" {n++} END {print n+0}' "$run_dir/records.tsv")
  ((redis_stock == stock && initial_redis_stock == stock && unknown == users)) || verdict=FAIL
fi
{
  printf '\n## Redis 秒杀故障演练 %s\n\n' "$run_id"
  printf -- '- voucherId: %s; users: %s; concurrency: %s; initial stock: %s\n' "$voucher_id" "$users" "$concurrency" "$stock"
  printf -- '- records: `%s/records.tsv` (user, HTTP, success, status, orderId, errorMsg, UTC timestamp)\n' "$run_dir"
  printf -- '- drain: %s (PENDING/SENT=%s, handoff=%s); command/worker failure: %s\n' "$drained" "${pending:-unavailable}" "${handoff:-unavailable}" "$fault_failed"
  printf '\n### Responses\n\n```text\n'
  awk -F '\t' '{if ($2 != "200") k="HTTP/transport " $2; else if ($4=="PROCESSING" || $4=="UNKNOWN") k=$4; else if ($3=="false") k="business failure: " $6; else k="other: " $4; count[k]++} END {for(k in count) print k ": " count[k]}' "$run_dir/records.tsv" | sort
  printf '\n### Final states\n'
  awk -F '\t' '{count[$1 " / " $3]++} END {for(k in count) print k ": " count[k]}' "$run_dir/classified" | sort
  printf 'PROCESSING or UNKNOWN responses: %s\n' "$classified"
  printf 'PROCESSING LOST: %s\n' "$lost"
  awk -F '\t' '$1=="PROCESSING" && $3!="persisted" && $3!="manual review" {print "LOST: " $2 " (" $3 ")"}' "$run_dir/classified"
  printf 'Only in Redis: %s\n' "$only"; sed 's/^/  /' "$run_dir/only-redis"
  printf 'Redis stock: initial %s, final %s, configured STOCK %s\n' "$initial_redis_stock" "$redis_stock" "$stock"
  if ((expect_unchanged_stock)); then printf 'No-replica check: UNKNOWN %s/%s; Redis stock unchanged == STOCK: %s\n' "$unknown" "$users" "$([[ $redis_stock -eq $stock && $initial_redis_stock -eq $stock ]] && echo PASS || echo FAIL)"; fi
  printf 'Stock: Redis %s + active orders %s + manual review (excluding active orders) %s - initial %s = %s\n' "$redis_stock" "$active" "$manual" "$stock" "$diff"
  printf '```\n\n**%s**\n' "$verdict"
} | tee "$run_dir/report.md"
if [[ -n $result_md ]]; then cat "$run_dir/report.md" >> "$result_md" || exit 1; fi
[[ $verdict == PASS ]]
