package com.hmdp.kafka.outbox;

import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.SeckillOrderHandoffService;
import com.hmdp.service.SeckillOrderOutboxBatchWriter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.SeckillKeys.handoffLease;
import static com.hmdp.utils.SeckillKeys.relayPaused;

class SeckillOrderHandoffRelayTest {

    private SeckillOrderHandoffService handoffService;
    private SeckillOrderOutboxBatchWriter batchWriter;
    private SeckillOrderHandoffRelay relay;
    private StringRedisTemplate redis;
    private ValueOperations<String, String> values;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        handoffService = Mockito.mock(SeckillOrderHandoffService.class);
        batchWriter = Mockito.mock(SeckillOrderOutboxBatchWriter.class);
        redis = Mockito.mock(StringRedisTemplate.class);
        values = Mockito.mock(ValueOperations.class);
        Mockito.when(redis.opsForValue()).thenReturn(values);
        Mockito.when(values.setIfAbsent(Mockito.anyString(), Mockito.anyString(),
                Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS))).thenReturn(true);
        relay = new SeckillOrderHandoffRelay(
                Mockito.mock(ISeckillVoucherService.class), handoffService, batchWriter,
                redis, 100, 20, 1000, 100, 5000, 15, 60);
    }

    @Test
    void idleSleepDoublesUpToConfiguredMaximum() {
        long sleep = 20;
        java.util.List<Long> sequence = new java.util.ArrayList<>();
        for (int i = 0; i < 8; i++) {
            sequence.add(sleep);
            sleep = relay.nextIdleSleep(sleep);
        }
        org.junit.jupiter.api.Assertions.assertEquals(
                Arrays.asList(20L, 40L, 80L, 160L, 320L, 640L, 1000L, 1000L), sequence);
    }

    @Test
    void emptyRoundReportsNothingHandledSoLoopBacksOff() {
        Mockito.when(handoffService.findFirst(Mockito.anyLong(), Mockito.anyInt()))
                .thenReturn(Collections.emptySet());

        org.junit.jupiter.api.Assertions.assertFalse(
                relay.relayOneRound(Arrays.asList(2L, 3L)));
        Mockito.verifyNoInteractions(batchWriter);
    }

    @Test
    void leaseHeldByAnotherOwnerSkipsVoucher() {
        Mockito.when(values.setIfAbsent(Mockito.anyString(), Mockito.anyString(),
                Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS))).thenReturn(false);
        relay.relayOneRound(Collections.singletonList(2L));
        Mockito.verify(handoffService, Mockito.never()).findFirst(Mockito.anyLong(), Mockito.anyInt());
        Mockito.verify(values).setIfAbsent(Mockito.eq(handoffLease(2L)),
                Mockito.anyString(), Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS));
    }

    @Test
    void recoveryGatePausesVoucher() {
        Mockito.when(redis.hasKey("seckill:{2}:recovery")).thenReturn(true);
        relay.relayOneRound(Collections.singletonList(2L));
        Mockito.verify(handoffService, Mockito.never()).findFirst(Mockito.anyLong(), Mockito.anyInt());
        Mockito.verify(values).set(relayPaused(2L), "1", 30, TimeUnit.SECONDS);
    }

    @Test
    void twoInstancesDoNotProcessTheSameVoucherConcurrently() throws Exception {
        java.util.concurrent.atomic.AtomicReference<String> owner = new java.util.concurrent.atomic.AtomicReference<>();
        Mockito.when(values.setIfAbsent(Mockito.anyString(), Mockito.anyString(),
                Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS))).thenAnswer(call ->
                owner.compareAndSet(null, call.getArgument(1)));
        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        Mockito.when(handoffService.findFirst(2L, 100)).thenAnswer(call -> {
            entered.countDown();
            if (!release.await(3, TimeUnit.SECONDS)) throw new AssertionError("Timed out");
            return Collections.emptySet();
        });
        SeckillOrderHandoffRelay other = new SeckillOrderHandoffRelay(
                Mockito.mock(ISeckillVoucherService.class), handoffService, batchWriter,
                redis, 100, 20, 1000, 100, 5000, 15, 60);
        Thread first = new Thread(() -> relay.relayOneRound(Collections.singletonList(2L)));
        first.start();
        try {
            org.junit.jupiter.api.Assertions.assertTrue(entered.await(3, TimeUnit.SECONDS));
            other.relayOneRound(Collections.singletonList(2L));
            Mockito.verify(handoffService, Mockito.times(1)).findFirst(2L, 100);
        } finally {
            release.countDown();
            first.join(3000);
        }
    }

    @Test
    void batchIsRemovedOnlyAfterOutboxCommitReturns() {
        LinkedHashSet<String> members = new LinkedHashSet<>(
                Arrays.asList("1001|7|0", "1002|8|0"));
        Mockito.when(handoffService.findFirst(2L, 100)).thenReturn(members);
        Mockito.when(handoffService.parse(2L, "1001|7|0")).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false));
        Mockito.when(handoffService.parse(2L, "1002|8|0")).thenReturn(
                SeckillOrderOutboxEvent.pending(1002L, 2L, 8L, false));

        relay.relayOneRound(Collections.singletonList(2L));

        org.mockito.InOrder order = Mockito.inOrder(batchWriter, handoffService);
        order.verify(batchWriter).insertCommitted(Mockito.argThat(events -> events.size() == 2));
        order.verify(handoffService).completeBatch(
                Mockito.eq(2L),
                Mockito.<java.util.List<SeckillOrderOutboxEvent>>argThat(
                        events -> events.size() == 2),
                Mockito.eq(members));
    }

    @Test
    void transientDatabaseFailureLeavesEntireBatchInRedis() {
        LinkedHashSet<String> members = new LinkedHashSet<>(
                Collections.singletonList("1001|7|0"));
        Mockito.when(handoffService.findFirst(2L, 100)).thenReturn(members);
        Mockito.when(handoffService.parse(2L, "1001|7|0")).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false));
        Mockito.when(batchWriter.insertCommitted(Mockito.anyList()))
                .thenThrow(new IllegalStateException("database unavailable"));

        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> relay.relayOneRound(Collections.singletonList(2L)));
        Mockito.verify(handoffService, Mockito.never())
                .completeBatch(Mockito.anyLong(), Mockito.anyList(), Mockito.anySet());
    }
    @Test
    void malformedHandoffIsQuarantinedInVoucherSlot() {
        Mockito.when(handoffService.buildKey(2L)).thenReturn("seckill:{2}:handoff");
        Mockito.when(handoffService.findFirst(2L, 100)).thenReturn(
                new LinkedHashSet<>(Collections.singletonList("bad-member")));
        relay.relayOneRound(Collections.singletonList(2L));
        Mockito.verify(redis).execute(Mockito.any(org.springframework.data.redis.core.script.RedisScript.class),
                Mockito.eq(Arrays.asList("seckill:{2}:handoff", "seckill:{2}:handoff:quarantine")),
                Mockito.eq("bad-member"), Mockito.anyString(), Mockito.anyString());
    }
}
