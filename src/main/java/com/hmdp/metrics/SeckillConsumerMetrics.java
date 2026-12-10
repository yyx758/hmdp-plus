package com.hmdp.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 秒杀订单消费端的重试与死信指标。
 *
 * <ul>
 *     <li>{@code seckill.consumer.retries{exception}}：每次投递失败加一，标签是去掉 Kafka 包装后的异常类名。</li>
 *     <li>{@code seckill.consumer.dlt{reason}}：进入 DLT 的记录数，reason 为 poison（无法反序列化）或 permanent。</li>
 *     <li>{@code seckill.dlt.unrecoverable}：DLT 中无法识别订单、只能记日志后跳过的消息数。</li>
 * </ul>
 */
@Slf4j
@Component
public class SeckillConsumerMetrics {

    public static final String REASON_POISON = "poison";
    public static final String REASON_PERMANENT = "permanent";

    private final MeterRegistry registry;
    private final Map<String, Counter> retryCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> dltRetryCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> deadLetterCounters = new ConcurrentHashMap<>();
    private final Counter unrecoverable;

    public SeckillConsumerMetrics(MeterRegistry registry) {
        this.registry = registry;
        deadLetterCounters.put(REASON_POISON, deadLetterCounter(REASON_POISON));
        deadLetterCounters.put(REASON_PERMANENT, deadLetterCounter(REASON_PERMANENT));
        this.unrecoverable = Counter.builder("seckill.dlt.unrecoverable")
                .description("DLT 中无法识别订单的消息")
                .register(registry);
    }

    public void recordRetry(Exception exception) {
        String name = rootCause(exception).getClass().getSimpleName();
        retryCounters.computeIfAbsent(name, n -> Counter.builder("seckill.consumer.retries")
                        .description("秒杀订单消费失败后的重试次数")
                        .tag("exception", n)
                        .register(registry))
                .increment();
    }

    public RetryListener dltRetryListener() {
        return new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                if (deliveryAttempt < 2) {
                    return;
                }
                String name = rootCause(ex).getClass().getSimpleName();
                log.warn("Retrying seckill DLT record in place, topic={}, partition={}, offset={}, exception={}, attempt={}",
                        record.topic(), record.partition(), record.offset(), name, deliveryAttempt);
                dltRetryCounters.computeIfAbsent(name, n -> Counter.builder("seckill.dlt.retries")
                                .description("DLT records retried in place")
                                .tag("exception", n)
                                .register(registry))
                        .increment();
            }
        };
    }

    public void recordDeadLetter(Exception exception) {
        String reason = isPoison(exception) ? REASON_POISON : REASON_PERMANENT;
        deadLetterCounters.get(reason).increment();
    }

    private Counter deadLetterCounter(String reason) {
        return Counter.builder("seckill.consumer.dlt")
                        .description("进入死信队列的秒杀订单消息")
                        .tag("reason", reason)
                        .register(registry);
    }

    public void recordUnrecoverable() {
        unrecoverable.increment();
    }

    /** 挂到主消费工厂的 DefaultErrorHandler 上。 */
    public RetryListener retryListener() {
        return new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                recordRetry(ex);
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
                recordDeadLetter(ex);
            }
        };
    }

    /** 去掉 ListenerExecutionFailedException、BatchListenerFailedException 等 Kafka 包装。 */
    static Throwable rootCause(Throwable exception) {
        Throwable current = exception;
        while (current instanceof KafkaException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    static boolean isPoison(Throwable exception) {
        for (Throwable current = exception; current != null; current = current.getCause()) {
            if (current instanceof DeserializationException) {
                return true;
            }
            if (current.getCause() == current) {
                break;
            }
        }
        return false;
    }
}
