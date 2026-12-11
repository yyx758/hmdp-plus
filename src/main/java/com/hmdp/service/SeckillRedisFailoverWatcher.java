package com.hmdp.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

import static com.hmdp.utils.RedisConstants.*;

@Slf4j
@Component
public class SeckillRedisFailoverWatcher {
    private static final int MAX_RETRIES = 6;
    private final StringRedisTemplate redis;
    private final SeckillOrderReconciliationService reconciliation;
    private final boolean enabled;
    private final long retryDelayMillis;
    private final LongSupplier clock;
    private final Counter completed;
    private final Counter failed;
    private final Executor executor;
    private final AtomicBoolean inFlight = new AtomicBoolean();

    @Autowired
    public SeckillRedisFailoverWatcher(StringRedisTemplate redis,
                                      SeckillOrderReconciliationService reconciliation,
                                      MeterRegistry registry,
                                      @Value("${hmdp.seckill.failover.auto-reconcile:true}") boolean enabled) {
        this(redis, reconciliation, registry, enabled, 10_000L, System::currentTimeMillis,
                Executors.newSingleThreadExecutor(task -> {
                    Thread thread = new Thread(task, "seckill-failover-reconcile");
                    thread.setDaemon(true);
                    return thread;
                }));
    }

    SeckillRedisFailoverWatcher(StringRedisTemplate redis, SeckillOrderReconciliationService reconciliation,
                                MeterRegistry registry, boolean enabled, long retryDelayMillis, LongSupplier clock,
                                Executor executor) {
        this.redis = redis;
        this.reconciliation = reconciliation;
        this.enabled = enabled;
        this.retryDelayMillis = retryDelayMillis;
        this.clock = clock;
        this.executor = executor;
        this.completed = registry.counter("seckill.reconcile.failover", "outcome", "completed");
        this.failed = registry.counter("seckill.reconcile.failover", "outcome", "failed");
    }

    @Scheduled(fixedDelayString = "${hmdp.seckill.failover.check-delay-ms:5000}")
    public void checkForFailover() {
        if (!enabled || !inFlight.compareAndSet(false, true)) {
            return;
        }
        boolean submitted = false;
        try {
            Properties info = redis.execute((RedisCallback<Properties>) connection ->
                    connection.serverCommands().info("replication"));
            if (info == null || !"master".equals(info.getProperty("role"))) {
                return;
            }
            String replid = info.getProperty("master_replid");
            if (replid == null || replid.isEmpty()) {
                log.warn("Redis master replication info has no master_replid");
                return;
            }
            String oldReplid = redis.opsForValue().get(SECKILL_REDIS_MASTER_REPLID_KEY);
            if (Objects.equals(replid, oldReplid)) {
                return;
            }
            Boolean locked = redis.opsForValue().setIfAbsent(SECKILL_REDIS_FAILOVER_RECONCILE_KEY + replid,
                    UUID.randomUUID().toString(), 600, TimeUnit.SECONDS);
            if (!Boolean.TRUE.equals(locked)) {
                return;
            }
            executor.execute(() -> {
                try {
                    reconcileFailover(oldReplid, replid);
                } catch (Exception e) {
                    log.error("Redis failover reconciliation could not complete, replid={}", replid, e);
                } finally {
                    inFlight.set(false);
                }
            });
            submitted = true;
        } finally {
            if (!submitted) {
                inFlight.set(false);
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        if (executor instanceof ExecutorService) {
            ((ExecutorService) executor).shutdownNow();
        }
    }

    private void reconcileFailover(String oldReplid, String replid) {
        Set<String> vouchers = redis.opsForZSet().rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY,
                clock.getAsLong(), Double.POSITIVE_INFINITY);
        if (vouchers == null) {
            throw new IllegalStateException("Could not read active vouchers for failover reconciliation");
        }
        log.info("Redis master replid changed: old={}, new={}, activeVouchers={}",
                oldReplid, replid, vouchers.size());
        for (String voucher : vouchers) {
            if (Thread.currentThread().isInterrupted() || !reconcileWithRetries(voucher)) {
                // Interruption leaves the marker untouched so a later tick can retry.
                return;
            }
        }
        if (Thread.currentThread().isInterrupted()) {
            return;
        }
        try {
            redis.opsForValue().set(SECKILL_REDIS_MASTER_REPLID_KEY, replid);
            completed.increment();
        } catch (Exception e) {
            log.error("Could not save Redis master replid after failover reconciliation, replid={}", replid, e);
        }
    }

    private boolean reconcileWithRetries(String voucher) {
        for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            try {
                SeckillReconcileOutcome outcome = reconciliation.reconcileVoucher(Long.valueOf(voucher));
                if (outcome == SeckillReconcileOutcome.COMPLETED || outcome == SeckillReconcileOutcome.ALREADY_RUNNING) {
                    return true;
                }
            } catch (Exception e) {
                log.warn("Failover reconciliation attempt failed, voucherId={}, attempt={}", voucher, attempt + 1, e);
            }
            if (attempt < MAX_RETRIES) {
                try {
                    Thread.sleep(retryDelayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("Failover reconciliation interrupted, voucherId={}", voucher, e);
                    return false;
                }
            }
        }
        log.error("Failover reconciliation failed after retries, voucherId={}", voucher);
        failed.increment();
        return true;
    }
}
