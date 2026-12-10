package com.hmdp.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;

/**
 * Waits for the broker acknowledgment when recovering a failed consumer record to the DLT.
 *
 * <p>The base recoverer's own wait honours the producer delivery timeout, which can be far
 * longer than the configured DLT timeout; this override keeps the bounded wait. If the consumer
 * offset were committed before that asynchronous send failed, the invalidation could be lost.
 * Throwing here keeps the source offset uncommitted so the error handler can try recovery again.</p>
 */
public class SynchronousDeadLetterPublishingRecoverer
        extends DeadLetterPublishingRecoverer {

    private final long sendTimeoutSeconds;

    public SynchronousDeadLetterPublishingRecoverer(
            KafkaOperations<? extends Object, ? extends Object> kafkaOperations,
            BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinationResolver,
            long sendTimeoutSeconds) {
        super(kafkaOperations, destinationResolver);
        this.sendTimeoutSeconds = requirePositive(sendTimeoutSeconds);
    }

    /**
     * 按值类型选择模板：反序列化失败的记录会被还原成原始 byte[]，需要一个 ByteArraySerializer 模板。
     * 传入的 Map 必须保持插入顺序，且 byte[] 排在 Object 之前。
     */
    public SynchronousDeadLetterPublishingRecoverer(
            Map<Class<?>, KafkaOperations<? extends Object, ? extends Object>> templates,
            BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinationResolver,
            long sendTimeoutSeconds) {
        super(templates, destinationResolver);
        this.sendTimeoutSeconds = requirePositive(sendTimeoutSeconds);
    }

    private static long requirePositive(long sendTimeoutSeconds) {
        if (sendTimeoutSeconds <= 0) {
            throw new IllegalArgumentException("DLT send timeout must be positive");
        }
        return sendTimeoutSeconds;
    }

    @Override
    protected void publish(ProducerRecord<Object, Object> outRecord,
                           KafkaOperations<Object, Object> kafkaOperations,
                           ConsumerRecord<?, ?> inRecord) {
        try {
            kafkaOperations.send(outRecord).get(sendTimeoutSeconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Interrupted while publishing record to DLT", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new KafkaException("Failed to publish record to DLT", e);
        }
    }
}
