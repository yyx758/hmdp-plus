package com.hmdp.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 各监听工厂共用的反序列化与死信投递配置。
 *
 * <p>值反序列化器统一包一层 {@link ErrorHandlingDeserializer}：一条无法解析的消息不会让
 * {@code poll()} 循环抛异常而卡住整个分区，而是以 {@code value() == null} 加异常头的形式交给
 * 监听器和错误处理器。死信投递按值类型选择模板：解析失败的消息由恢复器还原成原始字节，走
 * {@code byte[]} 模板原样写入 DLT；正常对象仍走各自的 JSON 模板。</p>
 */
@Configuration
public class KafkaDeadLetterConfig {

    public static final String TRUSTED_MESSAGE_PACKAGE = "com.hmdp.kafka.message";

    @Bean("deadLetterBytesKafkaTemplate")
    public KafkaTemplate<String, byte[]> deadLetterBytesKafkaTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> properties = new HashMap<>(kafkaProperties.buildProducerProperties());
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                properties, new StringSerializer(), new ByteArraySerializer()));
    }

    /**
     * 只用 setter 配置 JsonDeserializer，不读取消息里的 {@code __TypeId__}：目标类型由监听方决定，
     * 生产端改类名或换包不会再导致消费失败。yaml 中不能再出现 {@code spring.json.*} 消费者属性。
     */
    public static <T> ErrorHandlingDeserializer<T> jsonValueDeserializer(Class<T> type) {
        JsonDeserializer<T> delegate = new JsonDeserializer<>(type);
        delegate.setUseTypeHeaders(false);
        delegate.addTrustedPackages(TRUSTED_MESSAGE_PACKAGE);
        return new ErrorHandlingDeserializer<>(delegate);
    }

    /** 顺序有意义：恢复器按插入顺序匹配值类型，byte[] 必须排在 Object 之前。 */
    public static Map<Class<?>, KafkaOperations<?, ?>> deadLetterTemplates(
            KafkaOperations<?, ?> bytesTemplate, KafkaOperations<?, ?> jsonTemplate) {
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);
        return templates;
    }
}
