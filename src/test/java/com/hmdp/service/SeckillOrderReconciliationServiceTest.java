package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static com.hmdp.utils.RedisConstants.SECKILL_ACTIVE_VOUCHERS_KEY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

class SeckillOrderReconciliationServiceTest {

    private ISeckillVoucherService voucherService;
    private SeckillOrderOutboxMapper outboxMapper;
    private SeckillReconciliationSnapshotReader snapshotReader;
    private io.micrometer.core.instrument.simple.SimpleMeterRegistry registry;
    private ValueOperations<String, String> values;
    private SeckillOrderHandoffService handoffService;
    private StringRedisTemplate redisTemplate;
    private SetOperations<String, String> setOperations;
    private ZSetOperations<String, String> zsetOperations;
    private SeckillOrderReconciliationService service;
    private AtomicReference<List<String>> rebuildArguments;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        voucherService = Mockito.mock(ISeckillVoucherService.class);
        outboxMapper = Mockito.mock(SeckillOrderOutboxMapper.class);
        snapshotReader = Mockito.mock(SeckillReconciliationSnapshotReader.class);
        registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        handoffService = Mockito.mock(SeckillOrderHandoffService.class);
        redisTemplate = Mockito.mock(StringRedisTemplate.class);
        values = Mockito.mock(ValueOperations.class);
        setOperations = Mockito.mock(SetOperations.class);
        zsetOperations = Mockito.mock(ZSetOperations.class);
        Mockito.when(redisTemplate.opsForValue()).thenReturn(values);
        Mockito.when(redisTemplate.opsForSet()).thenReturn(setOperations);
        Mockito.when(redisTemplate.opsForZSet()).thenReturn(zsetOperations);
        Mockito.when(zsetOperations.score(SECKILL_ACTIVE_VOUCHERS_KEY, "2"))
                .thenReturn((double) (System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1)));
        Mockito.when(redisTemplate.hasKey("seckill:{2}:relay:paused")).thenReturn(true);
        Mockito.when(snapshotReader.read(eq(2L), Mockito.anyCollection())).thenReturn(new SeckillReconciliationSnapshotReader.Snapshot(10, Collections.emptyList(), Collections.emptyList(), Collections.emptySet()));
        Mockito.when(values.setIfAbsent(
                eq("seckill:{2}:recovery"), any(), eq(30L), eq(TimeUnit.SECONDS)))
                .thenReturn(true);
        rebuildArguments = new AtomicReference<>();
        Mockito.when(redisTemplate.execute(
                any(RedisScript.class), Mockito.anyList(), any(), any()))
                .thenAnswer(invocation -> {
                    Object[] args = invocation.getArguments();
                    if (((java.util.List<?>) args[1]).size() != 4) return 1L;
                    List<String> captured = new java.util.ArrayList<>();
                    captured.addAll((java.util.List<String>) args[1]);
                    for (int index = 2; index < args.length; index++) {
                        Object value = args[index];
                        if (value instanceof String[]) {
                            captured.addAll(Arrays.asList((String[]) value));
                        } else {
                            captured.add(String.valueOf(value));
                        }
                    }
                    rebuildArguments.set(captured);
                    return 1L;
                });
        service = new SeckillOrderReconciliationService(
                voucherService, snapshotReader, handoffService, redisTemplate, registry,
                0, 30, 3600, 2);
    }

    @Test
    void rebuildsStockAndStagesPurchasedUsersInBoundedBatches() {
        Mockito.when(snapshotReader.read(eq(2L), Mockito.anyCollection())).thenReturn(new SeckillReconciliationSnapshotReader.Snapshot(
                10, Collections.singletonList(SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false)),
                Collections.singletonList(6L), Collections.emptySet()));
        Mockito.when(handoffService.findAll(2L)).thenReturn(
                new HashSet<>(Arrays.asList("1001|7|0", "1002|8|0")));
        Mockito.when(handoffService.parse(2L, "1001|7|0")).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false));
        Mockito.when(handoffService.parse(2L, "1002|8|0")).thenReturn(
                SeckillOrderOutboxEvent.pending(1002L, 2L, 8L, false));

        assertEquals(SeckillReconcileOutcome.COMPLETED, service.reconcileVoucher(2L));

        List<String> values = rebuildArguments.get();
        assertEquals("seckill:{2}:stock", values.get(0));
        org.junit.jupiter.api.Assertions.assertTrue(values.subList(0, 4).stream()
                .allMatch(key -> key.contains("{2}")));
        Mockito.verify(redisTemplate, Mockito.atLeastOnce()).execute(any(RedisScript.class),
                eq(Collections.singletonList("seckill:{2}:recovery")), any(), any());
        assertEquals("8", values.get(5));
        String stagingKey = values.get(3);
        Mockito.verify(setOperations).add(stagingKey, "__hmdp_rebuild_staging__");
        Mockito.verify(setOperations).add(stagingKey, "7", "6");
        Mockito.verify(setOperations).add(stagingKey, "8");
    }

    @Test
    void handoffOrderInsertedAfterSnapshotStillReservesStock() {
        SeckillOrderOutboxEvent event = SeckillOrderOutboxEvent.pending(1002L, 2L, 8L, false);
        Mockito.when(handoffService.findAll(2L)).thenReturn(Collections.singleton("1002|8|0"));
        Mockito.when(handoffService.parse(2L, "1002|8|0")).thenReturn(event);
        com.hmdp.mapper.SeckillVoucherMapper vouchers = Mockito.mock(com.hmdp.mapper.SeckillVoucherMapper.class);
        com.hmdp.mapper.VoucherOrderMapper orders = Mockito.mock(com.hmdp.mapper.VoucherOrderMapper.class);
        Mockito.when(vouchers.selectById(2L)).thenReturn(new SeckillVoucher().setVoucherId(2L).setStock(10));
        Mockito.when(outboxMapper.findUnpersistedEvents(2L)).thenReturn(
                Collections.singletonList(SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false)));
        Mockito.when(outboxMapper.selectExistingOrderIds(Collections.singletonList(1002L)))
                .thenReturn(Collections.emptyList());
        Mockito.when(outboxMapper.findByOrderId(1002L)).thenReturn(event);
        SeckillReconciliationSnapshotReader actualReader =
                new SeckillReconciliationSnapshotReader(vouchers, outboxMapper, orders);
        service = new SeckillOrderReconciliationService(
                voucherService, actualReader, handoffService, redisTemplate, registry, 0, 30, 3600, 2);

        assertEquals(SeckillReconcileOutcome.COMPLETED, service.reconcileVoucher(2L));

        assertEquals("8", rebuildArguments.get().get(5));
        Mockito.verify(outboxMapper, Mockito.never()).findByOrderId(Mockito.anyLong());
        org.mockito.InOrder order = Mockito.inOrder(redisTemplate, handoffService, vouchers, outboxMapper);
        order.verify(redisTemplate).hasKey("seckill:{2}:relay:paused");
        order.verify(handoffService).findAll(2L);
        order.verify(handoffService).parse(2L, "1002|8|0");
        order.verify(vouchers).selectById(2L);
        order.verify(outboxMapper).selectExistingOrderIds(Collections.singletonList(1002L));
        Mockito.verify(setOperations).add(rebuildArguments.get().get(3), "7", "8");
    }

    @Test
    void handoffOrderAlreadyInSnapshotOutboxDoesNotReserveAgain() {
        SeckillOrderOutboxEvent event = SeckillOrderOutboxEvent.pending(1002L, 2L, 8L, false);
        event.setStatus("COMPLETED");
        Mockito.when(handoffService.findAll(2L)).thenReturn(Collections.singleton("1002|8|0"));
        Mockito.when(handoffService.parse(2L, "1002|8|0")).thenReturn(event);
        Mockito.when(snapshotReader.read(eq(2L), Mockito.anyCollection())).thenReturn(
                new SeckillReconciliationSnapshotReader.Snapshot(10, Collections.emptyList(),
                        Collections.emptyList(), Collections.singleton(1002L)));

        assertEquals(SeckillReconcileOutcome.COMPLETED, service.reconcileVoucher(2L));

        assertEquals("10", rebuildArguments.get().get(5));
        Mockito.verify(setOperations).add(rebuildArguments.get().get(3), "8");
    }

    @Test
    void scheduledFullReconciliationIncludesCurrentlyActiveVoucher() {
        java.time.LocalDateTime now = java.time.LocalDateTime.now();
        SeckillVoucher active = new SeckillVoucher().setVoucherId(2L).setStock(10)
                .setBeginTime(now.minusMinutes(1)).setEndTime(now.plusMinutes(1));
        Mockito.when(voucherService.list()).thenReturn(Collections.singletonList(active));
        Mockito.when(redisTemplate.opsForValue().setIfAbsent(
                eq("seckill:reconciliation:leader"), any(), eq(3600L), eq(TimeUnit.SECONDS)))
                .thenReturn(true);

        service.reconcileAll();

        Mockito.verify(snapshotReader).read(eq(2L), Mockito.anyCollection());
    }

    @Test
    void scheduledFullReconciliationSkipsScanWithoutGlobalLease() {
        Mockito.when(redisTemplate.opsForValue().setIfAbsent(
                eq("seckill:reconciliation:leader"), any(), eq(3600L), eq(TimeUnit.SECONDS)))
                .thenReturn(false);

        service.reconcileAll();

        Mockito.verifyNoInteractions(voucherService);
    }
    @Test
    void failedRebuildUnlocksOnlyTheVoucherRecoveryKey() {
        Mockito.when(snapshotReader.read(eq(2L), Mockito.anyCollection()))
                .thenThrow(new IllegalStateException("database unavailable"));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> service.reconcileVoucher(2L));
        Mockito.verify(redisTemplate).execute(any(RedisScript.class),
                eq(Collections.singletonList("seckill:{2}:recovery")), any());
    }
    @Test
    void alreadyRunningWhenRecoveryGateIsNotAcquired() {
        Mockito.when(values.setIfAbsent(
                eq("seckill:{2}:recovery"), any(), eq(30L), eq(TimeUnit.SECONDS)))
                .thenReturn(false);

        assertEquals(SeckillReconcileOutcome.ALREADY_RUNNING, service.reconcileVoucher(2L));
        Mockito.verifyNoInteractions(snapshotReader, setOperations, zsetOperations);
        assertEquals(0.0, registry.counter("seckill.reconcile.aborted").count());
    }

    @Test
    void stalePauseIsDeletedBeforeGateAndTimeoutAborts() {
        Mockito.when(redisTemplate.hasKey("seckill:{2}:relay:paused")).thenReturn(false);
        assertEquals(SeckillReconcileOutcome.ABORTED, service.reconcileVoucher(2L));
        org.mockito.InOrder order = Mockito.inOrder(redisTemplate, values, zsetOperations);
        order.verify(redisTemplate).delete("seckill:{2}:relay:paused");
        order.verify(values).setIfAbsent(eq("seckill:{2}:recovery"), any(), eq(30L), eq(TimeUnit.SECONDS));
        order.verify(zsetOperations).score(SECKILL_ACTIVE_VOUCHERS_KEY, "2");
        order.verify(redisTemplate).hasKey("seckill:{2}:relay:paused");
        Mockito.verify(redisTemplate).execute(any(RedisScript.class),
                eq(Collections.singletonList("seckill:{2}:recovery")), any());
        Mockito.verifyNoInteractions(snapshotReader, setOperations);
        org.junit.jupiter.api.Assertions.assertNull(rebuildArguments.get());
        assertEquals(1.0, registry.counter("seckill.reconcile.aborted").count());
    }

    @Test
    void unregisteredVoucherRebuildsWithoutWaitingForRelay() {
        Mockito.when(zsetOperations.score(SECKILL_ACTIVE_VOUCHERS_KEY, "2")).thenReturn(null);
        assertInactiveVoucherRebuilt();
    }

    @Test
    void expiredVoucherRebuildsWithoutWaitingForRelay() {
        Mockito.when(zsetOperations.score(SECKILL_ACTIVE_VOUCHERS_KEY, "2"))
                .thenReturn((double) (System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(1)));
        assertInactiveVoucherRebuilt();
    }

    private void assertInactiveVoucherRebuilt() {
        assertEquals(SeckillReconcileOutcome.COMPLETED, service.reconcileVoucher(2L));
        Mockito.verify(redisTemplate, Mockito.never()).hasKey("seckill:{2}:relay:paused");
        Mockito.verify(snapshotReader).read(eq(2L), Mockito.anyCollection());
        assertNotNull(rebuildArguments.get());
        assertEquals(0.0, registry.counter("seckill.reconcile.aborted").count());
    }

    @Test
    void activeVoucherPollsUntilRelayConfirmsPause() {
        service = new SeckillOrderReconciliationService(
                voucherService, snapshotReader, handoffService, redisTemplate, registry,
                1, 30, 3600, 2);
        Mockito.when(redisTemplate.hasKey("seckill:{2}:relay:paused")).thenReturn(false, true);
        service.reconcileVoucher(2L);
        Mockito.verify(redisTemplate, Mockito.times(2)).hasKey("seckill:{2}:relay:paused");
        Mockito.verify(snapshotReader).read(eq(2L), Mockito.anyCollection());
        assertNotNull(rebuildArguments.get());
        assertEquals(0.0, registry.counter("seckill.reconcile.aborted").count());
    }

}
