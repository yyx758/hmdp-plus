package com.hmdp.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisServerCommands;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.ZSetOperations;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import static com.hmdp.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SeckillRedisFailoverWatcherTest {
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final SeckillOrderReconciliationService reconciliation = mock(SeckillOrderReconciliationService.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final RedisConnection connection = mock(RedisConnection.class);
    private final RedisServerCommands server = mock(RedisServerCommands.class);
    private ValueOperations<String, String> values;
    private ZSetOperations<String, String> zsets;
    private final Properties info = new Properties();
    private SeckillRedisFailoverWatcher watcher;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        values = mock(ValueOperations.class);
        zsets = mock(ZSetOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(redis.opsForZSet()).thenReturn(zsets);
        when(connection.serverCommands()).thenReturn(server);
        when(server.info("replication")).thenReturn(info);
        when(redis.execute(any(RedisCallback.class))).thenAnswer(inv ->
                ((RedisCallback<?>) inv.getArgument(0)).doInRedis(connection));
        info.setProperty("role", "master");
        info.setProperty("master_replid", "new-id");
        when(values.setIfAbsent(eq(SECKILL_REDIS_FAILOVER_RECONCILE_KEY + "new-id"),
                anyString(), eq(600L), eq(TimeUnit.SECONDS))).thenReturn(true);
        when(zsets.rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY, 1000, Double.POSITIVE_INFINITY))
                .thenReturn(Set.of());
        watcher = new SeckillRedisFailoverWatcher(redis, reconciliation, registry, true, 0, () -> 1000, Runnable::run);
    }

    @Test void springCreatesDisabledWatcherAndRegistersCounters() {
        new ApplicationContextRunner()
                .withBean(StringRedisTemplate.class, () -> redis)
                .withBean(SeckillOrderReconciliationService.class, () -> reconciliation)
                .withBean(io.micrometer.core.instrument.MeterRegistry.class, () -> registry)
                .withBean(SeckillRedisFailoverWatcher.class)
                .withPropertyValues("hmdp.seckill.failover.auto-reconcile=false")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    context.getBean(SeckillRedisFailoverWatcher.class).checkForFailover();
                    verify(redis, never()).execute(any(RedisCallback.class));
                    assertEquals(0, counter("completed"));
                    assertEquals(0, counter("failed"));
                });
    }

    @Test void tickSubmitsToDedicatedDaemonAndSkipsWhileRunning() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> worker = new AtomicReference<>();
        when(zsets.rangeByScore(eq(SECKILL_ACTIVE_VOUCHERS_KEY), anyDouble(), eq(Double.POSITIVE_INFINITY)))
                .thenReturn(Set.of("1"));
        when(reconciliation.reconcileVoucher(1L)).thenAnswer(inv -> {
            worker.set(Thread.currentThread());
            entered.countDown();
            if (!release.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for test to release worker");
            }
            return SeckillReconcileOutcome.COMPLETED;
        });
        watcher = new SeckillRedisFailoverWatcher(redis, reconciliation, registry, true);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<?> tick = caller.submit(watcher::checkForFailover);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            tick.get(3, TimeUnit.SECONDS);
            assertEquals("seckill-failover-reconcile", worker.get().getName());
            assertTrue(worker.get().isDaemon());
            watcher.checkForFailover();
            verify(redis, times(1)).execute(any(RedisCallback.class));
            verify(values, times(1)).setIfAbsent(eq(SECKILL_REDIS_FAILOVER_RECONCILE_KEY + "new-id"),
                    anyString(), eq(600L), eq(TimeUnit.SECONDS));
            verify(reconciliation, times(1)).reconcileVoucher(1L);
            release.countDown();
            verify(values, timeout(3000)).set(SECKILL_REDIS_MASTER_REPLID_KEY, "new-id");
        } finally {
            release.countDown();
            watcher.shutdown();
            caller.shutdownNow();
        }
    }

    @Test void shutdownInterruptsRetryWithoutWritingMarker() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        AtomicReference<Thread> worker = new AtomicReference<>();
        when(zsets.rangeByScore(eq(SECKILL_ACTIVE_VOUCHERS_KEY), anyDouble(), eq(Double.POSITIVE_INFINITY)))
                .thenReturn(Set.of("1"));
        when(reconciliation.reconcileVoucher(1L)).thenAnswer(inv -> {
            worker.set(Thread.currentThread());
            entered.countDown();
            return SeckillReconcileOutcome.ABORTED;
        });
        watcher = new SeckillRedisFailoverWatcher(redis, reconciliation, registry, true);
        try {
            watcher.checkForFailover();
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            watcher.shutdown();
            worker.get().join(3000);
            assertFalse(worker.get().isAlive());
            verify(values, never()).set(SECKILL_REDIS_MASTER_REPLID_KEY, "new-id");
            assertEquals(0, counter("completed"));
            assertEquals(0, counter("failed"));
        } finally {
            watcher.shutdown();
        }
    }

    @Test void countersAreRegisteredAtZero() {
        assertEquals(0, counter("completed"));
        assertEquals(0, counter("failed"));
    }

    @Test void unchangedReplidDoesNothing() {
        when(values.get(SECKILL_REDIS_MASTER_REPLID_KEY)).thenReturn("new-id");
        watcher.checkForFailover();
        verify(values, never()).setIfAbsent(anyString(), anyString(), anyLong(), any());
        verifyNoInteractions(reconciliation);
    }

    @Test void changedReplidReconcilesActiveVouchersBeforeWritingMarker() {
        when(values.get(SECKILL_REDIS_MASTER_REPLID_KEY)).thenReturn("old-id");
        when(zsets.rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY, 1000, Double.POSITIVE_INFINITY))
                .thenReturn(Set.of("1", "2"));
        when(reconciliation.reconcileVoucher(1L)).thenReturn(SeckillReconcileOutcome.COMPLETED);
        when(reconciliation.reconcileVoucher(2L)).thenReturn(SeckillReconcileOutcome.ALREADY_RUNNING);
        watcher.checkForFailover();
        InOrder order = inOrder(values, zsets, reconciliation);
        order.verify(values).setIfAbsent(eq(SECKILL_REDIS_FAILOVER_RECONCILE_KEY + "new-id"),
                anyString(), eq(600L), eq(TimeUnit.SECONDS));
        order.verify(zsets).rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY, 1000, Double.POSITIVE_INFINITY);
        order.verify(reconciliation, times(2)).reconcileVoucher(anyLong());
        order.verify(values).set(SECKILL_REDIS_MASTER_REPLID_KEY, "new-id");
        assertEquals(1, counter("completed"));
        assertEquals(0, counter("failed"));
    }

    @Test void missingMarkerTriggersReconciliation() {
        when(zsets.rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY, 1000, Double.POSITIVE_INFINITY)).thenReturn(Set.of("3"));
        when(reconciliation.reconcileVoucher(3L)).thenReturn(SeckillReconcileOutcome.COMPLETED);
        watcher.checkForFailover();
        verify(reconciliation).reconcileVoucher(3L);
        verify(values).set(SECKILL_REDIS_MASTER_REPLID_KEY, "new-id");
    }

    @Test void lockNotAcquiredDoesNothing() {
        when(values.setIfAbsent(anyString(), anyString(), anyLong(), any())).thenReturn(false);
        watcher.checkForFailover();
        verifyNoInteractions(reconciliation);
        verify(zsets, never()).rangeByScore(anyString(), anyDouble(), anyDouble());
        verify(values, never()).set(anyString(), anyString());
    }

    @Test void nonMasterIsSkipped() {
        info.setProperty("role", "slave");
        watcher.checkForFailover();
        verifyNoInteractions(values, zsets, reconciliation);
    }

    @Test void abortedAndExceptionAreRetriedSixTimesAndCountedPerVoucher() {
        when(zsets.rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY, 1000, Double.POSITIVE_INFINITY))
                .thenReturn(Set.of("1", "2"));
        when(reconciliation.reconcileVoucher(1L)).thenReturn(SeckillReconcileOutcome.ABORTED);
        when(reconciliation.reconcileVoucher(2L)).thenThrow(new IllegalStateException("unavailable"));
        watcher.checkForFailover();
        verify(reconciliation, times(7)).reconcileVoucher(1L);
        verify(reconciliation, times(7)).reconcileVoucher(2L);
        verify(values).set(SECKILL_REDIS_MASTER_REPLID_KEY, "new-id");
        assertEquals(2, counter("failed"));
        assertEquals(1, counter("completed"));
    }

    @Test void retryCanRecover() {
        when(zsets.rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY, 1000, Double.POSITIVE_INFINITY)).thenReturn(Set.of("1"));
        when(reconciliation.reconcileVoucher(1L)).thenReturn(SeckillReconcileOutcome.ABORTED, SeckillReconcileOutcome.COMPLETED);
        watcher.checkForFailover();
        verify(reconciliation, times(2)).reconcileVoucher(1L);
        assertEquals(0, counter("failed"));
    }

    @Test void failedMarkerWriteDoesNotCountCompletion() {
        doThrow(new IllegalStateException("write failed")).when(values).set(SECKILL_REDIS_MASTER_REPLID_KEY, "new-id");
        watcher.checkForFailover();
        assertEquals(0, counter("completed"));
    }

    @Test void disabledWatcherDoesNothing() {
        watcher = new SeckillRedisFailoverWatcher(redis, reconciliation, registry, false, 0, () -> 1000, Runnable::run);
        watcher.checkForFailover();
        verify(redis, never()).execute(any(RedisCallback.class));
        verifyNoInteractions(values, zsets, reconciliation);
    }

    private double counter(String outcome) {
        return registry.get("seckill.reconcile.failover").tag("outcome", outcome).counter().count();
    }
}