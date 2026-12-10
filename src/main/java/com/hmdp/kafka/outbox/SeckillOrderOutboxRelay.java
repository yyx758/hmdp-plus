package com.hmdp.kafka.outbox;

import com.hmdp.kafka.SeckillOrderKafkaProducer;
import com.hmdp.kafka.SeckillOrderConsumerLagMonitor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;

import org.springframework.kafka.support.SendResult;
import org.springframework.dao.DeadlockLoserDataAccessException;
import java.util.concurrent.CompletableFuture;

/**
 * 秒杀订单 Outbox 投递任务。
 *
 * <p>使用 MySQL 租约抢占记录，不依赖 Redis 锁。PENDING 发送失败会重试，SENT 长时间没有变成
 * COMPLETED 也会使用同一 eventId/orderId 重新投递，由消费端幂等兜底。</p>
 */
@Slf4j
@Component
public class SeckillOrderOutboxRelay {

    private static final int DEADLOCK_RETRIES = 3;

    private final SeckillOrderOutboxMapper outboxMapper;
    private final SeckillOrderKafkaProducer producer;
    private final SeckillOrderOutboxClaimService claimService;
    private final SeckillOrderConsumerLagMonitor lagMonitor;
    private final Counter resendSuppressed;
    private final long resendMaxLag;
    private final int resendMaxAttempts;
    private final String relayOwner = UUID.randomUUID().toString();
    private final int batchSize;
    private final long sendTimeoutSeconds;
    private final long relayLeaseSeconds;
    private final long sentRecheckSeconds;
    private final long initialBackoffSeconds;
    private final long maxBackoffSeconds;

    public SeckillOrderOutboxRelay(
            SeckillOrderOutboxMapper outboxMapper,
            SeckillOrderKafkaProducer producer,
            SeckillOrderOutboxClaimService claimService,
            SeckillOrderConsumerLagMonitor lagMonitor,
            MeterRegistry meterRegistry,
            @Value("${hmdp.kafka.seckill-order.outbox.resend-max-lag:10000}") long resendMaxLag,
            @Value("${hmdp.kafka.seckill-order.outbox.resend-max-attempts:20}") int resendMaxAttempts,
            @Value("${hmdp.kafka.seckill-order.outbox.batch-size:100}") int batchSize,
            @Value("${hmdp.kafka.seckill-order.outbox.send-timeout-seconds:10}")
            long sendTimeoutSeconds,
            @Value("${hmdp.kafka.seckill-order.outbox.relay-lease-seconds:30}")
            long relayLeaseSeconds,
            @Value("${hmdp.kafka.seckill-order.outbox.sent-recheck-seconds:300}")
            long sentRecheckSeconds,
            @Value("${hmdp.kafka.seckill-order.outbox.initial-backoff-seconds:1}")
            long initialBackoffSeconds,
            @Value("${hmdp.kafka.seckill-order.outbox.max-backoff-seconds:300}")
            long maxBackoffSeconds) {
        this.outboxMapper = outboxMapper;
        this.producer = producer;
        this.claimService = claimService;
        this.lagMonitor = lagMonitor;
        this.resendSuppressed = meterRegistry.counter("seckill.outbox.resend_suppressed");
        this.resendMaxLag = resendMaxLag;
        this.resendMaxAttempts = resendMaxAttempts;
        this.batchSize = batchSize;
        this.sendTimeoutSeconds = sendTimeoutSeconds;
        this.relayLeaseSeconds = relayLeaseSeconds;
        this.sentRecheckSeconds = sentRecheckSeconds;
        this.initialBackoffSeconds = initialBackoffSeconds;
        this.maxBackoffSeconds = maxBackoffSeconds;
    }

    @Scheduled(fixedDelayString = "${hmdp.kafka.seckill-order.outbox.poll-delay-ms:100}")
    public void relayPending() {
        try {
            List<SeckillOrderOutboxEvent> claimed = claimService.claim(
                    batchSize, relayOwner, LocalDateTime.now().plusSeconds(relayLeaseSeconds));
            if (!claimed.isEmpty()) {
                dispatchBatch(claimed);
            }
        } catch (RuntimeException e) {
            log.error("秒杀订单 Outbox 投递任务异常", e);
        }
    }

    void dispatch(SeckillOrderOutboxEvent event) {
        dispatchBatch(Collections.singletonList(event));
    }

    void dispatchBatch(List<SeckillOrderOutboxEvent> events) {
        List<PendingSend> pending = new ArrayList<>(events.size());
        List<Long> exhausted = new ArrayList<>();
        List<Long> suppressed = new ArrayList<>();
        OptionalLong lag = lagMonitor.currentLag();
        boolean suppressResends = lag.isPresent() && lag.getAsLong() > resendMaxLag;
        for (SeckillOrderOutboxEvent event : events) {
            if (SeckillOrderOutboxEvent.STATUS_SENT.equals(event.getStatus())) {
                int retries = event.getRetryCount() == null ? 0 : event.getRetryCount();
                if (retries >= resendMaxAttempts) {
                    exhausted.add(event.getId());
                    continue;
                }
                if (suppressResends) {
                    suppressed.add(event.getId());
                    continue;
                }
            }
            try {
                pending.add(new PendingSend(event, producer.send(toMessage(event))));
            } catch (RuntimeException e) {
                pending.add(new PendingSend(event, e));
            }
        }

        if (!exhausted.isEmpty()) {
            outboxMapper.markResendExhaustedBatch(exhausted, relayOwner);
        }
        if (!suppressed.isEmpty()) {
            int deferred = outboxMapper.deferSentBatch(suppressed, relayOwner,
                    LocalDateTime.now().plusSeconds(sentRecheckSeconds));
            resendSuppressed.increment(deferred);
        }

        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(sendTimeoutSeconds);
        List<Long> sentIds = new ArrayList<>();
        Map<Long, List<Long>> failedIdsByBackoff = new LinkedHashMap<>();
        String lastError = null;
        for (PendingSend send : pending) {
            Exception failure = send.immediateFailure;
            if (failure == null) {
                try {
                    long remaining = deadlineNanos - System.nanoTime();
                    if (remaining <= 0) {
                        throw new TimeoutException("Kafka batch send timed out");
                    }
                    send.future.get(remaining, TimeUnit.NANOSECONDS);
                    sentIds.add(send.event.getId());
                    continue;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failure = e;
                } catch (ExecutionException | TimeoutException e) {
                    failure = e;
                }
            }
            long backoff = backoffSeconds(send.event);
            failedIdsByBackoff.computeIfAbsent(backoff, ignored -> new ArrayList<>())
                    .add(send.event.getId());
            lastError = truncate(failure.getClass().getSimpleName() + ": " + failure.getMessage());
        }

        if (!sentIds.isEmpty()) {
            Collections.sort(sentIds);
            markSentWithDeadlockRetry(sentIds,
                    LocalDateTime.now().plusSeconds(sentRecheckSeconds));
        }
        for (Map.Entry<Long, List<Long>> failed : failedIdsByBackoff.entrySet()) {
            outboxMapper.scheduleRetryBatch(failed.getValue(), relayOwner,
                    LocalDateTime.now().plusSeconds(failed.getKey()), lastError);
        }
    }

    private void markSentWithDeadlockRetry(List<Long> ids, LocalDateTime nextCheckTime) {
        for (int attempt = 1; ; attempt++) {
            try {
                outboxMapper.markSentBatch(ids, relayOwner, nextCheckTime);
                return;
            } catch (DeadlockLoserDataAccessException e) {
                if (attempt >= DEADLOCK_RETRIES) {
                    throw e;
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(10L * attempt);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    private SeckillOrderMessage toMessage(SeckillOrderOutboxEvent event) {
        return new SeckillOrderMessage(
                event.getEventId(), event.getId(), event.getOrderId(),
                event.getVoucherId(), event.getUserId(),
                event.getAutoIssued(), event.getCreatedTime().atZone(ZoneId.systemDefault())
                        .toInstant().toEpochMilli());
    }

    private long backoffSeconds(SeckillOrderOutboxEvent event) {
        int retry = event.getRetryCount() == null ? 0 : event.getRetryCount();
        return Math.min(maxBackoffSeconds,
                initialBackoffSeconds * (1L << Math.min(retry, 20)));
    }

    private String truncate(String value) {
        return value == null || value.length() <= 500 ? value : value.substring(0, 500);
    }

    private static final class PendingSend {
        private final SeckillOrderOutboxEvent event;
        private final CompletableFuture<SendResult<String, SeckillOrderMessage>> future;
        private final Exception immediateFailure;

        private PendingSend(
                SeckillOrderOutboxEvent event,
                CompletableFuture<SendResult<String, SeckillOrderMessage>> future) {
            this.event = event;
            this.future = future;
            this.immediateFailure = null;
        }

        private PendingSend(SeckillOrderOutboxEvent event, Exception immediateFailure) {
            this.event = event;
            this.future = null;
            this.immediateFailure = immediateFailure;
        }
    }
}
