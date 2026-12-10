package com.hmdp.kafka;

import com.hmdp.metrics.SeckillConsumerMetrics;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

import java.util.Base64;

/**
 * DLT 中无法识别订单的消息只记录、不重试、不回流。
 *
 * <p>订单本身不会因此丢失：Outbox 中对应事件仍是 SENT，到期后 Relay 会用合法 JSON 重投。
 * 日志里带上原始字节的 Base64 与分区、offset，供人工排查。</p>
 */
@Slf4j
@Component
public class SeckillDeadLetterInspector {

    private static final LogAccessor LOG_ACCESSOR = new LogAccessor(SeckillDeadLetterInspector.class);

    private final SeckillConsumerMetrics metrics;

    public SeckillDeadLetterInspector(SeckillConsumerMetrics metrics) {
        this.metrics = metrics;
    }

    public void unrecoverable(ConsumerRecord<?, ?> record, String reason) {
        metrics.recordUnrecoverable();
        DeserializationException deserialization = deserializationException(record);
        String payload = deserialization != null && deserialization.getData() != null
                ? Base64.getEncoder().encodeToString(deserialization.getData())
                : String.valueOf(record.value());
        log.error("Unrecoverable seckill dead letter skipped, reason={}, topic={}, partition={}, "
                        + "offset={}, key={}, payload={}",
                reason, record.topic(), record.partition(), record.offset(), record.key(), payload);
    }

    public static DeserializationException deserializationException(ConsumerRecord<?, ?> record) {
        return SerializationUtils.getExceptionFromHeader(
                record, SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, LOG_ACCESSOR);
    }
}
