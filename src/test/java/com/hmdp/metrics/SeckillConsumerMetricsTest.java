package com.hmdp.metrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.RetryListener;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class SeckillConsumerMetricsTest {
    @Test
    void deadLetterCountersExistAtZeroBeforeAnyDeadLetters() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new SeckillConsumerMetrics(registry);

        assertEquals(0.0, registry.get("seckill.consumer.dlt").tag("reason", "poison").counter().count());
        assertEquals(0.0, registry.get("seckill.consumer.dlt").tag("reason", "permanent").counter().count());
    }

    @Test
    void dltRetriesCountTheUnwrappedExceptionWithoutCountingDeadLetters() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RetryListener listener = new SeckillConsumerMetrics(registry).dltRetryListener();
        ConsumerRecord<String, String> record = new ConsumerRecord<>("dlt", 2, 42L, "key", "value");
        Exception failure = new KafkaException("listener failed", new IllegalStateException("missing outbox"));

        listener.failedDelivery(record, failure, 1);
        assertNull(registry.find("seckill.dlt.retries").tag("exception", "IllegalStateException").counter());

        listener.failedDelivery(record, failure, 2);
        assertEquals(1.0, registry.get("seckill.dlt.retries").tag("exception", "IllegalStateException").counter().count());

        listener.failedDelivery(record, failure, 3);

        assertEquals(2.0, registry.get("seckill.dlt.retries").tag("exception", "IllegalStateException").counter().count());
        assertNull(registry.find("seckill.consumer.retries").counter());
        assertEquals(0.0, registry.get("seckill.consumer.dlt").tag("reason", "poison").counter().count());
        assertEquals(0.0, registry.get("seckill.consumer.dlt").tag("reason", "permanent").counter().count());
    }
}
