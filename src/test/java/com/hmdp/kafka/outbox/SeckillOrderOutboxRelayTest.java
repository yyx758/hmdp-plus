package com.hmdp.kafka.outbox;

import com.hmdp.kafka.SeckillOrderKafkaProducer;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import java.util.concurrent.CompletableFuture;
import org.springframework.dao.DeadlockLoserDataAccessException;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

class SeckillOrderOutboxRelayTest {

    private SeckillOrderOutboxMapper mapper;
    private SeckillOrderKafkaProducer producer;
    private SeckillOrderOutboxRelay relay;
    private SeckillOrderOutboxClaimService claimService;

    @BeforeEach
    void setUp() {
        mapper = Mockito.mock(SeckillOrderOutboxMapper.class);
        producer = Mockito.mock(SeckillOrderKafkaProducer.class);
        claimService = Mockito.mock(SeckillOrderOutboxClaimService.class);
        relay = new SeckillOrderOutboxRelay(
                mapper, producer, claimService, 100, 1, 30, 60, 1, 60);
    }

    @Test
    void sendsWholeBatchBeforeUpdatingSentState() {
        CompletableFuture first = successfulFuture();
        CompletableFuture second = successfulFuture();
        Mockito.when(producer.send(any())).thenReturn(first, second);

        relay.dispatchBatch(Arrays.asList(event(9L, 1001L), event(10L, 1002L)));

        Mockito.verify(producer, Mockito.times(2)).send(any());
        Mockito.verify(mapper).markSentBatch(
                eq(Arrays.asList(9L, 10L)), any(), any(LocalDateTime.class));
        Mockito.verify(mapper, Mockito.never()).scheduleRetryBatch(any(), any(), any(), any());
    }

    @Test
    void updatesSuccessAndFailureSubsetsSeparately() {
        CompletableFuture success = successfulFuture();
        CompletableFuture failure = new CompletableFuture();
        failure.completeExceptionally(new IllegalStateException("broker unavailable"));
        Mockito.when(producer.send(any())).thenReturn(success, failure);

        relay.dispatchBatch(Arrays.asList(event(9L, 1001L), event(10L, 1002L)));

        Mockito.verify(mapper).markSentBatch(
                eq(Collections.singletonList(9L)), any(), any(LocalDateTime.class));
        Mockito.verify(mapper).scheduleRetryBatch(
                eq(Collections.singletonList(10L)), any(), any(LocalDateTime.class), any());
    }

    @Test
    void dispatchesOnlyRowsOwnedByThisRelayLease() {
        Mockito.when(claimService.claim(eq(100), any(), any()))
                .thenReturn(Collections.emptyList());
        relay.relayPending();
        Mockito.verify(claimService).claim(eq(100), any(), any());
        Mockito.verifyNoInteractions(producer);
    }

    @Test
    void dispatchesClaimedEvents() {
        Mockito.when(claimService.claim(eq(100), any(), any()))
                .thenReturn(Collections.singletonList(event(9L, 1001L)));
        Mockito.when(producer.send(any())).thenReturn(successfulFuture());
        relay.relayPending();
        Mockito.verify(producer).send(any());
        Mockito.verify(mapper).markSentBatch(eq(Collections.singletonList(9L)), any(), any());
    }

    @Test
    void retriesBatchStateUpdateAfterDeadlock() {
        Mockito.when(producer.send(any())).thenReturn(successfulFuture());
        Mockito.when(mapper.markSentBatch(any(), any(), any()))
                .thenThrow(new DeadlockLoserDataAccessException("deadlock", null))
                .thenReturn(1);

        relay.dispatchBatch(Collections.singletonList(event(9L, 1001L)));

        Mockito.verify(mapper, Mockito.times(2)).markSentBatch(
                eq(Collections.singletonList(9L)), any(), any(LocalDateTime.class));
    }

    private CompletableFuture successfulFuture() {
        CompletableFuture future = new CompletableFuture();
        future.complete(null);
        return future;
    }

    private SeckillOrderOutboxEvent event(long id, long orderId) {
        return SeckillOrderOutboxEvent.pending(orderId, 2L, orderId, false)
                .setId(id)
                .setCreatedTime(LocalDateTime.now());
    }
}
