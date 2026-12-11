package com.hmdp.config;

import com.hmdp.exception.DatabaseStockMismatchException;
import com.hmdp.exception.OrderIdConflictException;
import com.hmdp.exception.OrderIdentityConflictException;
import com.hmdp.kafka.SeckillDeadLetterInspector;
import com.hmdp.kafka.SynchronousDeadLetterPublishingRecoverer;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.metrics.SeckillConsumerMetrics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class SeckillOrderKafkaConfig {

    @Bean
    public NewTopic seckillOrderTopic(
            @Value("${hmdp.kafka.seckill-order.topic}") String topic,
            @Value("${hmdp.kafka.seckill-order.partitions:12}") int partitions,
            @Value("${hmdp.kafka.seckill-order.replicas:3}") int replicas,
            @Value("${hmdp.kafka.seckill-order.min-in-sync-replicas:2}") int minIsr) {
        return buildTopic(topic, partitions, replicas, minIsr);
    }

    @Bean
    public NewTopic seckillOrderDltTopic(
            @Value("${hmdp.kafka.seckill-order.dlt-topic}") String topic,
            @Value("${hmdp.kafka.seckill-order.partitions:12}") int partitions,
            @Value("${hmdp.kafka.seckill-order.replicas:3}") int replicas,
            @Value("${hmdp.kafka.seckill-order.min-in-sync-replicas:2}") int minIsr) {
        return buildTopic(topic, partitions, replicas, minIsr);
    }

    @Bean("seckillOrderProducerFactory")
    public ProducerFactory<String, SeckillOrderMessage> seckillOrderProducerFactory(
            KafkaProperties kafkaProperties) {
        Map<String, Object> properties = new HashMap<>(kafkaProperties.buildProducerProperties());
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        return new DefaultKafkaProducerFactory<>(properties);
    }

    @Bean("seckillOrderKafkaTemplate")
    public KafkaTemplate<String, SeckillOrderMessage> seckillOrderKafkaTemplate(
            @Qualifier("seckillOrderProducerFactory")
            ProducerFactory<String, SeckillOrderMessage> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean("seckillOrderKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, SeckillOrderMessage>
            seckillOrderKafkaListenerContainerFactory(
                    KafkaProperties kafkaProperties,
                    @Qualifier("seckillOrderKafkaTemplate")
                    KafkaTemplate<String, SeckillOrderMessage> kafkaTemplate,
                    @Qualifier("deadLetterBytesKafkaTemplate")
                    KafkaTemplate<String, byte[]> bytesTemplate,
                    SeckillConsumerMetrics metrics,
                    @Value("${hmdp.kafka.seckill-order.dlt-topic}") String dltTopic,
                    @Value("${hmdp.kafka.seckill-order.dlt-send-timeout-seconds:10}")
                    long dltSendTimeoutSeconds,
                    @Value("${hmdp.kafka.seckill-order.retry-initial-backoff-ms:1000}")
                    long initialBackoffMs,
                    @Value("${hmdp.kafka.seckill-order.retry-backoff-multiplier:2.0}")
                    double backoffMultiplier,
                    @Value("${hmdp.kafka.seckill-order.retry-max-backoff-ms:10000}")
                    long maxBackoffMs,
                    @Value("${hmdp.kafka.seckill-order.consumer-max-poll-records:100}")
                    int maxPollRecords,
                    @Value("${hmdp.kafka.seckill-order.consumer-concurrency:6}") int concurrency,
                    @Value("${hmdp.kafka.listeners.auto-startup:true}") boolean autoStartup) {
        SynchronousDeadLetterPublishingRecoverer recoverer =
                new SynchronousDeadLetterPublishingRecoverer(
                        KafkaDeadLetterConfig.deadLetterTemplates(bytesTemplate, kafkaTemplate),
                        (record, exception) -> new TopicPartition(dltTopic, record.partition()),
                        dltSendTimeoutSeconds);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                recoverer, backOff(initialBackoffMs, backoffMultiplier, maxBackoffMs));
        classifyPermanentFailures(errorHandler);
        errorHandler.setAckAfterHandle(true);
        errorHandler.setRetryListeners(metrics.retryListener());

        ConcurrentKafkaListenerContainerFactory<String, SeckillOrderMessage> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory(kafkaProperties, maxPollRecords));
        factory.setBatchListener(true);
        factory.setCommonErrorHandler(errorHandler);
        factory.setConcurrency(concurrency);
        factory.setAutoStartup(autoStartup);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    /**
     * DLT 专用工厂：逐条消费，只原地重试，永远不把 DLT 消息再发回 DLT。
     *
     * <p>重试是无限次的，因此恢复器只会收到不可重试的异常——实际上只有反序列化失败
     * （容器在调用监听器之前就会抛出）。这类消息只能记日志、打点后跳过。</p>
     */
    @Bean("seckillOrderDltListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, SeckillOrderMessage>
            seckillOrderDltListenerContainerFactory(
                    KafkaProperties kafkaProperties,
                    SeckillDeadLetterInspector deadLetterInspector,
                    SeckillConsumerMetrics metrics,
                    @Value("${hmdp.kafka.seckill-order.retry-initial-backoff-ms:1000}")
                    long initialBackoffMs,
                    @Value("${hmdp.kafka.seckill-order.retry-backoff-multiplier:2.0}")
                    double backoffMultiplier,
                    @Value("${hmdp.kafka.seckill-order.dlt-retry-max-backoff-ms:30000}")
                    long maxBackoffMs,
                    @Value("${hmdp.kafka.seckill-order.dlt-consumer-concurrency:1}")
                    int concurrency,
                    @Value("${hmdp.kafka.listeners.auto-startup:true}") boolean autoStartup) {
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, exception) -> deadLetterInspector.unrecoverable(record,
                        "dead letter failed permanently: " + exception.getMessage()),
                backOff(initialBackoffMs, backoffMultiplier, maxBackoffMs));
        errorHandler.setCommitRecovered(true);
        errorHandler.setRetryListeners(metrics.dltRetryListener());

        ConcurrentKafkaListenerContainerFactory<String, SeckillOrderMessage> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory(kafkaProperties, 1));
        factory.setCommonErrorHandler(errorHandler);
        factory.setConcurrency(concurrency);
        factory.setAutoStartup(autoStartup);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    /**
     * 永久错误不重试，直接交给恢复器写入 DLT；其余异常一律视为临时故障，按指数退避无限重试。
     * DeserializationException 已在 DefaultErrorHandler 的默认不可重试列表中。
     * 分类会沿 cause 链查找，BatchListenerFailedException 包装后的原始异常仍能被识别。
     */
    static void classifyPermanentFailures(DefaultErrorHandler errorHandler) {
        errorHandler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                OrderIdConflictException.class,
                OrderIdentityConflictException.class,
                DatabaseStockMismatchException.class,
                com.hmdp.service.SeckillOrderFailureService.OutboxStateException.class);
    }

    /** 不设最大次数与总时长；单次上限必须远小于 max.poll.interval.ms（默认 300 s）。 */
    static ExponentialBackOff backOff(long initialMs, double multiplier, long maxMs) {
        ExponentialBackOff backOff = new ExponentialBackOff(initialMs, multiplier);
        backOff.setMaxInterval(maxMs);
        return backOff;
    }

    private static DefaultKafkaConsumerFactory<String, SeckillOrderMessage> consumerFactory(
            KafkaProperties kafkaProperties, int maxPollRecords) {
        Map<String, Object> properties = new HashMap<>(kafkaProperties.buildConsumerProperties());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        return new DefaultKafkaConsumerFactory<>(properties, new StringDeserializer(),
                KafkaDeadLetterConfig.jsonValueDeserializer(SeckillOrderMessage.class));
    }

    private NewTopic buildTopic(String topic, int partitions, int replicas, int minIsr) {
        return TopicBuilder.name(topic)
                .partitions(partitions)
                .replicas(replicas)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(minIsr))
                .config(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false")
                .build();
    }
}
