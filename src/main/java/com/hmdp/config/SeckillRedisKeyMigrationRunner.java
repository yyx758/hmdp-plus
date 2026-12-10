package com.hmdp.config;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.SeckillKeys;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.scripting.support.ResourceScriptSource;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.*;

/** One-time Sentinel key layout migration. The lock and gates expire after ten minutes. */
@Slf4j
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class SeckillRedisKeyMigrationRunner implements ApplicationRunner {
    public static final String MARKER_KEY = "seckill:key-migration:v2";
    public static final String LOCK_KEY = "seckill:key-migration:lock";
    private static final Duration LEASE = Duration.ofMinutes(10);
    private static final ScanOptions SCAN = ScanOptions.scanOptions().count(500).build();
    private static final DefaultRedisScript<Long> RELEASE = new DefaultRedisScript<>();
    static {
        RELEASE.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/compare_delete.lua")));
        RELEASE.setResultType(Long.class);
    }

    public enum Mode { FORWARD, REVERSE, OFF }

    private final StringRedisTemplate redis;
    private final ISeckillVoucherService vouchers;
    private final SeckillOrderOutboxMapper outbox;
    private final Mode mode;

    public SeckillRedisKeyMigrationRunner(StringRedisTemplate redis, ISeckillVoucherService vouchers,
            SeckillOrderOutboxMapper outbox,
            @Value("${hmdp.seckill.key-migration.mode:forward}") String mode) {
        this.redis = redis;
        this.vouchers = vouchers;
        this.outbox = outbox;
        this.mode = Mode.valueOf(mode.trim().toUpperCase(Locale.ROOT));
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (mode == Mode.OFF || (mode == Mode.FORWARD && markerPresent())) return;
        String owner = UUID.randomUUID().toString();
        if (!Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(LOCK_KEY, owner, LEASE))) {
            waitForCompletion();
            return;
        }
        try {
            // Another instance may have completed between the first check and acquiring the lock.
            if (mode == Mode.FORWARD && markerPresent()) return;
            List<Long> ids = vouchers.list().stream().map(SeckillVoucher::getVoucherId)
                    .filter(Objects::nonNull).distinct().collect(Collectors.toList());
            if (mode == Mode.FORWARD) warnBacklog(ids);
            migrateVouchers(ids, mode);
            if (mode == Mode.FORWARD) {
                redis.opsForValue().set(MARKER_KEY, "1");
            } else {
                redis.delete(MARKER_KEY);
            }
        } finally {
            redis.execute(RELEASE, Collections.singletonList(LOCK_KEY), owner);
        }
    }

    private boolean markerPresent() { return Boolean.TRUE.equals(redis.hasKey(MARKER_KEY)); }

    private void waitForCompletion() throws InterruptedException {
        long deadline = System.nanoTime() + LEASE.toNanos();
        while (true) {
            if (markerPresent() == (mode == Mode.FORWARD)) return;
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                log.error("Timed out waiting for seckill key migration, mode={}", mode);
                throw new IllegalStateException("Timed out waiting for seckill key migration");
            }
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.SECONDS.toNanos(1)));
        }
    }

    private void warnBacklog(List<Long> ids) {
        for (Long id : ids) {
            Long count = redis.opsForZSet().zCard(legacyHandoff(id));
            if (count != null && count > 0) log.warn("Legacy handoff backlog: voucherId={}, count={}", id, count);
        }
        long count = outbox.countBacklog();
        if (count > 0) log.warn("Pending or sent seckill outbox backlog: count={}", count);
    }

    /** Gates all supplied vouchers before migrating any of them; leaves unfinished gates to expire on failure. */
    public void migrateVouchers(List<Long> voucherIds, Mode direction) {
        if (direction == Mode.OFF) return;
        List<Long> ids = voucherIds.stream().filter(Objects::nonNull).distinct().collect(Collectors.toList());
        for (Long id : ids) {
            redis.opsForValue().set(SeckillKeys.recovery(id), "key-migration", LEASE);
            redis.opsForValue().set(LEGACY_SECKILL_RECOVERY_KEY + id, "key-migration", LEASE);
        }
        Set<Long> idSet = new HashSet<>(ids);
        Map<Long, List<String>> accessTokens = scanAccessTokens(idSet, direction);
        Map<Long, Map<String, String>> receipts = new HashMap<>();
        Map<Long, Map<String, Double>> audit = new HashMap<>();
        Map<Long, Map<String, Double>> expire = new HashMap<>();
        if (direction == Mode.FORWARD) {
            Map<String, Long> orderVouchers = readLegacyReceipts(idSet, receipts);
            readLegacyZSet(LEGACY_SECKILL_ORDER_ACCEPTED_AUDIT_KEY, orderVouchers, audit);
            readLegacyZSet(LEGACY_SECKILL_ORDER_ACCEPTED_EXPIRE_KEY, orderVouchers, expire);
        }
        for (Long id : ids) {
            migrateKeys(id, direction, accessTokens.getOrDefault(id, Collections.emptyList()));
            if (direction == Mode.FORWARD) {
                Map<String, String> entries = receipts.get(id);
                if (entries != null && !entries.isEmpty()) redis.opsForHash().putAll(SeckillKeys.accepted(id), entries);
                moveForwardZSet(LEGACY_SECKILL_ORDER_ACCEPTED_AUDIT_KEY, SeckillKeys.acceptedAudit(id), audit.get(id));
                moveForwardZSet(LEGACY_SECKILL_ORDER_ACCEPTED_EXPIRE_KEY, SeckillKeys.acceptedExpire(id), expire.get(id));
            } else {
                mergeHash(SeckillKeys.accepted(id), LEGACY_SECKILL_ORDER_ACCEPTED_KEY);
                mergeZSet(SeckillKeys.acceptedAudit(id), LEGACY_SECKILL_ORDER_ACCEPTED_AUDIT_KEY);
                mergeZSet(SeckillKeys.acceptedExpire(id), LEGACY_SECKILL_ORDER_ACCEPTED_EXPIRE_KEY);
            }
            redis.delete(SeckillKeys.recovery(id));
            redis.delete(LEGACY_SECKILL_RECOVERY_KEY + id);
        }
    }

    private Map<String, Long> readLegacyReceipts(Set<Long> ids, Map<Long, Map<String, String>> grouped) {
        Map<String, Long> index = new HashMap<>();
        try (Cursor<Map.Entry<Object, Object>> cursor = redis.opsForHash().scan(LEGACY_SECKILL_ORDER_ACCEPTED_KEY, SCAN)) {
            while (cursor.hasNext()) {
                Map.Entry<Object, Object> e = cursor.next();
                String order = e.getKey().toString(), value = e.getValue().toString();
                String[] parts = value.split("\\|", -1);
                Long id = null;
                try {
                    if (parts.length == 2 || parts.length == 4 || parts.length == 5) id = Long.valueOf(parts[1]);
                } catch (NumberFormatException ignored) { }
                if (id == null || !ids.contains(id)) {
                    log.warn("Legacy receipt has invalid or unknown voucher, orderId={}, receipt={}", order, value);
                    continue;
                }
                index.put(order, id);
                grouped.computeIfAbsent(id, k -> new LinkedHashMap<>()).put(order, value);
            }
        }
        return index;
    }

    private void readLegacyZSet(String key, Map<String, Long> index, Map<Long, Map<String, Double>> grouped) {
        try (Cursor<ZSetOperations.TypedTuple<String>> cursor = redis.opsForZSet().scan(key, SCAN)) {
            while (cursor.hasNext()) {
                ZSetOperations.TypedTuple<String> e = cursor.next();
                Long id = index.get(e.getValue());
                if (id == null) { log.warn("Legacy index member has no matching voucher receipt, key={}, orderId={}", key, e.getValue()); continue; }
                grouped.computeIfAbsent(id, k -> new LinkedHashMap<>()).put(e.getValue(), e.getScore());
            }
        }
    }

    private void moveForwardZSet(String source, String target, Map<String, Double> entries) {
        if (entries == null) return;
        entries.forEach((member, score) -> {
            redis.opsForZSet().add(target, member, score);
            redis.opsForZSet().remove(source, member);
        });
    }

    private void mergeHash(String source, String target) {
        try (Cursor<Map.Entry<Object, Object>> cursor = redis.opsForHash().scan(source, SCAN)) {
            while (cursor.hasNext()) {
                Map.Entry<Object, Object> e = cursor.next();
                redis.opsForHash().put(target, e.getKey(), e.getValue());
            }
        }
        redis.delete(source);
    }

    private void mergeZSet(String source, String target) {
        try (Cursor<ZSetOperations.TypedTuple<String>> cursor = redis.opsForZSet().scan(source, SCAN)) {
            while (cursor.hasNext()) {
                ZSetOperations.TypedTuple<String> e = cursor.next();
                redis.opsForZSet().add(target, e.getValue(), e.getScore());
            }
        }
        redis.delete(source);
    }

    private Map<Long, List<String>> scanAccessTokens(Set<Long> ids, Mode direction) {
        String prefix = direction == Mode.FORWARD ? LEGACY_SECKILL_ACCESS_TOKEN_KEY : "seckill:";
        String suffix = direction == Mode.FORWARD ? ":" : ":access:";
        String pattern = direction == Mode.FORWARD
                ? LEGACY_SECKILL_ACCESS_TOKEN_KEY + "*" : "seckill:{*}:access:*";
        Map<Long, List<String>> grouped = new HashMap<>();
        try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(pattern).count(500).build())) {
            while (cursor.hasNext()) {
                String key = cursor.next();
                int start = prefix.length();
                if (!key.startsWith(prefix + "{")) continue;
                int end = key.indexOf('}', start + 1);
                if (end < 0 || !key.startsWith(suffix, end + 1)) continue;
                String tag = key.substring(start + 1, end);
                try {
                    Long id = Long.valueOf(tag);
                    if (ids.contains(id) && id.toString().equals(tag)) {
                        grouped.computeIfAbsent(id, ignored -> new ArrayList<>()).add(key);
                    }
                } catch (NumberFormatException ignored) {
                    // Malformed or non-numeric hashtags do not identify a voucher.
                }
            }
        }
        return grouped;
    }

    private void migrateKeys(Long id, Mode direction, List<String> tokens) {
        List<String> legacy = List.of(LEGACY_SECKILL_STOCK_KEY + id, LEGACY_SECKILL_ORDER_KEY + id,
                LEGACY_SECKILL_VOUCHER_META_KEY + id, legacyHandoff(id), LEGACY_SECKILL_ORDER_ACCEPTED_USER_KEY + id,
                LEGACY_SECKILL_SUBSCRIBE_USER_KEY + id, LEGACY_SECKILL_SUBSCRIBE_QUEUE_KEY + id,
                LEGACY_SECKILL_SUBSCRIBE_STATUS_KEY + id);
        List<String> current = List.of(SeckillKeys.stock(id), SeckillKeys.buyers(id), SeckillKeys.meta(id),
                SeckillKeys.handoff(id), SeckillKeys.acceptedUser(id), SeckillKeys.subscribers(id),
                SeckillKeys.subscribeQueue(id), SeckillKeys.subscribeStatus(id));
        for (int i = 0; i < legacy.size(); i++) {
            renameIfPresent(direction == Mode.FORWARD ? legacy.get(i) : current.get(i),
                    direction == Mode.FORWARD ? current.get(i) : legacy.get(i));
        }
        String oldPrefix = LEGACY_SECKILL_ACCESS_TOKEN_KEY + "{" + id + "}:";
        String newPrefix = "seckill:{" + id + "}:access:";
        String sourcePrefix = direction == Mode.FORWARD ? oldPrefix : newPrefix;
        String targetPrefix = direction == Mode.FORWARD ? newPrefix : oldPrefix;
        for (String token : tokens) renameIfPresent(token, targetPrefix + token.substring(sourcePrefix.length()));
    }

    private void renameIfPresent(String source, String target) {
        if (Boolean.TRUE.equals(redis.hasKey(source))) redis.rename(source, target);
    }
    private static String legacyHandoff(Long id) { return LEGACY_SECKILL_ORDER_HANDOFF_KEY + "{" + id + "}"; }
}
