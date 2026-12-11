package com.hmdp.service;

import com.hmdp.utils.SeckillKeys;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import lombok.extern.slf4j.Slf4j;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Counter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.SECKILL_ACTIVE_VOUCHERS_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_RECONCILIATION_LEADER_KEY;
/**
 * 仅供人工灾难恢复的 Redis 状态重建工具。
 *
 * <p>定时对账由只读审计服务执行。调用此工具前必须人工核实受理流水完整性，
 * 否则可能覆盖已向用户确认但尚未落库的 Redis 预留。</p>
 */
@Slf4j
@Service
public class SeckillOrderReconciliationService {

    private static final String STAGING_SENTINEL = "__hmdp_rebuild_staging__";
    private static final DefaultRedisScript<Long> REBUILD_SCRIPT =
            loadScript("lua/seckill_rebuild.lua");
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT =
            loadScript("lua/seckill_recovery_unlock.lua");
    private static final DefaultRedisScript<Long> LEADER_UNLOCK_SCRIPT =
            loadScript("lua/compare_delete.lua");
    private static final DefaultRedisScript<Long> RENEW_SCRIPT =
            loadScript("lua/seckill_recovery_renew.lua");

    private final ISeckillVoucherService voucherService;
    private final SeckillReconciliationSnapshotReader snapshotReader;
    private final SeckillOrderHandoffService handoffService;
    private final StringRedisTemplate stringRedisTemplate;
    private final long recoveryLeaseSeconds;
    private final long fullReconciliationLeaseSeconds;
    private final int redisUserBatchSize;
    private final long pauseWaitSeconds;
    private final Counter aborted;

    public SeckillOrderReconciliationService(
            ISeckillVoucherService voucherService,
            SeckillReconciliationSnapshotReader snapshotReader,
            SeckillOrderHandoffService handoffService,
            StringRedisTemplate stringRedisTemplate,
            MeterRegistry meterRegistry,
            @Value("${hmdp.kafka.seckill-order.reconciliation.pause-wait-seconds:30}")
            long pauseWaitSeconds,
            @Value("${hmdp.kafka.seckill-order.reconciliation.recovery-lease-seconds:300}")
            long recoveryLeaseSeconds,
            @Value("${hmdp.kafka.seckill-order.reconciliation.full-lease-seconds:3600}")
            long fullReconciliationLeaseSeconds,
            @Value("${hmdp.kafka.seckill-order.reconciliation.redis-user-batch-size:500}")
            int redisUserBatchSize) {
        this.voucherService = voucherService;
        this.snapshotReader = snapshotReader;
        this.pauseWaitSeconds = Math.max(0, pauseWaitSeconds);
        this.aborted = meterRegistry.counter("seckill.reconcile.aborted");
        this.handoffService = handoffService;
        this.stringRedisTemplate = stringRedisTemplate;
        this.recoveryLeaseSeconds = recoveryLeaseSeconds;
        this.fullReconciliationLeaseSeconds = fullReconciliationLeaseSeconds;
        this.redisUserBatchSize = Math.max(1, redisUserBatchSize);
    }

    /** Manual disaster-recovery operation only; never run on a timer. */
    public void reconcileAll() {
        String token = UUID.randomUUID().toString();
        Boolean locked = stringRedisTemplate.opsForValue().setIfAbsent(
                SECKILL_RECONCILIATION_LEADER_KEY, token,
                fullReconciliationLeaseSeconds, TimeUnit.SECONDS);
        if (!Boolean.TRUE.equals(locked)) {
            return;
        }
        try {
            reconcileAllVouchers();
        } finally {
            stringRedisTemplate.execute(
                    LEADER_UNLOCK_SCRIPT, Collections.singletonList(SECKILL_RECONCILIATION_LEADER_KEY), token);
        }
    }

    private void reconcileAllVouchers() {
        List<SeckillVoucher> vouchers = voucherService.list();
        if (vouchers == null) {
            return;
        }
        for (SeckillVoucher voucher : vouchers) {
            if (voucher.getVoucherId() != null) {
                reconcileVoucher(voucher.getVoucherId());
            }
        }
    }

    public SeckillReconcileOutcome reconcileVoucher(Long voucherId) {
        String token = UUID.randomUUID().toString();
        String recoveryKey = SeckillKeys.recovery(voucherId);
        String stagingOrderKey = SeckillKeys.buyers(voucherId) + ":rebuild:" + token;
        stringRedisTemplate.delete(SeckillKeys.relayPaused(voucherId));
        Boolean locked = stringRedisTemplate.opsForValue().setIfAbsent(
                recoveryKey, token, recoveryLeaseSeconds, TimeUnit.SECONDS);
        if (!Boolean.TRUE.equals(locked)) {
            return SeckillReconcileOutcome.ALREADY_RUNNING;
        }
        try {
            Double activeUntil = stringRedisTemplate.opsForZSet().score(
                    SECKILL_ACTIVE_VOUCHERS_KEY, voucherId.toString());
            if (activeUntil == null || activeUntil < System.currentTimeMillis()) {
                log.debug("Skipping relay pause wait for inactive voucher, voucherId={}, activeUntil={}",
                        voucherId, activeUntil);
            } else if (!awaitRelayPause(voucherId)) {
                stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(recoveryKey), token);
                aborted.increment();
                log.error("Seckill reconciliation aborted: relay pause timed out, voucherId={}", voucherId);
                return SeckillReconcileOutcome.ABORTED;
            }
            List<SeckillOrderOutboxEvent> handoffEvents = new ArrayList<>();
            List<Long> handoffOrderIds = new ArrayList<>();
            Set<String> handoffMembers = handoffService.findAll(voucherId);
            if (handoffMembers != null) {
                for (String member : handoffMembers) {
                    SeckillOrderOutboxEvent event = handoffService.parse(voucherId, member);
                    if (event != null) {
                        handoffEvents.add(event);
                        handoffOrderIds.add(event.getOrderId());
                    }
                }
            }
            SeckillReconciliationSnapshotReader.Snapshot snapshot = snapshotReader.read(voucherId, handoffOrderIds);
            List<SeckillOrderOutboxEvent> unpersisted = snapshot.unpersisted();
            Set<Long> reservedOrderIds = new LinkedHashSet<>();
            Set<Long> purchasedUserIds = new LinkedHashSet<>();
            if (unpersisted != null) {
                for (SeckillOrderOutboxEvent event : unpersisted) {
                    reservedOrderIds.add(event.getOrderId());
                    purchasedUserIds.add(event.getUserId());
                }
            }
            List<Long> activeUsers = snapshot.activeUsers();
            if (activeUsers != null) {
                purchasedUserIds.addAll(activeUsers);
            }

            int handoffOnlyReservations = mergeHandoffReservations(
                    handoffEvents, reservedOrderIds, purchasedUserIds, snapshot.handoffOrderIdsInOutbox());
            int expectedStock = Math.max(0,
                    snapshot.stock() - reservedOrderIds.size() - handoffOnlyReservations);

            renewRecoveryLease(voucherId, token);
            stringRedisTemplate.delete(stagingOrderKey);
            stringRedisTemplate.opsForSet().add(stagingOrderKey, STAGING_SENTINEL);
            stringRedisTemplate.expire(
                    stagingOrderKey, Math.max(60L, recoveryLeaseSeconds * 2L), TimeUnit.SECONDS);
            writeUsersInBatches(voucherId, token, stagingOrderKey, purchasedUserIds);
            Long rebuilt = stringRedisTemplate.execute(
                    REBUILD_SCRIPT, java.util.Arrays.asList(SeckillKeys.stock(voucherId),
                            SeckillKeys.buyers(voucherId), recoveryKey, stagingOrderKey),
                    token, String.valueOf(expectedStock));
            if (!Long.valueOf(1L).equals(rebuilt)) {
                throw new IllegalStateException("Redis 秒杀投影重建租约已失效，voucherId=" + voucherId);
            }
            log.info("秒杀 Redis 对账完成，voucherId={}，mysqlStock={}，reserved={}，stock={}，users={}",
                    voucherId, snapshot.stock(),
                    reservedOrderIds.size() + handoffOnlyReservations,
                    expectedStock, purchasedUserIds.size());
            return SeckillReconcileOutcome.COMPLETED;
        } catch (RuntimeException e) {
            stringRedisTemplate.delete(stagingOrderKey);
            stringRedisTemplate.execute(
                    UNLOCK_SCRIPT, Collections.singletonList(recoveryKey), token);
            throw e;
        }
    }

    private boolean awaitRelayPause(Long voucherId) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(pauseWaitSeconds);
        do {
            if (Boolean.TRUE.equals(stringRedisTemplate.hasKey(SeckillKeys.relayPaused(voucherId)))) {
                return true;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return false;
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for relay pause", e);
            }
        } while (true);
    }

    private void writeUsersInBatches(
            Long voucherId, String token, String stagingKey, Set<Long> userIds) {
        List<String> batch = new ArrayList<>(redisUserBatchSize);
        for (Long userId : userIds) {
            batch.add(userId.toString());
            if (batch.size() == redisUserBatchSize) {
                stringRedisTemplate.opsForSet().add(stagingKey, batch.toArray(new String[0]));
                renewRecoveryLease(voucherId, token);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            stringRedisTemplate.opsForSet().add(stagingKey, batch.toArray(new String[0]));
            renewRecoveryLease(voucherId, token);
        }
    }

    private void renewRecoveryLease(Long voucherId, String token) {
        Long renewed = stringRedisTemplate.execute(
                RENEW_SCRIPT, Collections.singletonList(SeckillKeys.recovery(voucherId)), token,
                String.valueOf(recoveryLeaseSeconds));
        if (!Long.valueOf(1L).equals(renewed)) {
            throw new IllegalStateException(
                    "Redis seckill reconciliation lease expired, voucherId=" + voucherId);
        }
    }

    private int mergeHandoffReservations(
            List<SeckillOrderOutboxEvent> handoffEvents, Set<Long> reservedOrderIds,
            Set<Long> purchasedUserIds, Set<Long> handoffOrderIdsInOutbox) {
        int handoffOnly = 0;
        for (SeckillOrderOutboxEvent event : handoffEvents) {
            purchasedUserIds.add(event.getUserId());
            if (reservedOrderIds.contains(event.getOrderId())) {
                continue;
            }
            // Outbox 已存在但 Handoff 删除失败时不能重复扣减库存。
            if (!handoffOrderIdsInOutbox.contains(event.getOrderId())) {
                handoffOnly++;
            }
        }
        return handoffOnly;
    }

    private static DefaultRedisScript<Long> loadScript(String resource) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource(resource)));
        script.setResultType(Long.class);
        return script;
    }
}
