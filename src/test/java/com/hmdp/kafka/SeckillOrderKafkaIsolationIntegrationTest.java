package com.hmdp.kafka;

import com.hmdp.config.KafkaDeadLetterConfig;
import com.hmdp.config.SeckillOrderKafkaConfig;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.OrderIdConflictException;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.metrics.SeckillConsumerMetrics;
import com.hmdp.service.ISeckillTopBuyerService;
import com.hmdp.service.SeckillOrderConsumerService;
import com.hmdp.service.SeckillOrderReceiptService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 阶段 1 消费端隔离的集成测试，使用 compose 环境中的 Kafka（localhost:9092）；连不上时跳过。
 * 落库服务与 Outbox 用 Mock 代替，只验证错误处理器、反序列化与 DLT 的真实行为。
 */
@EnabledIf("kafkaAvailable")
@SpringJUnitConfig(SeckillOrderKafkaIsolationIntegrationTest.TestConfig.class)
class SeckillOrderKafkaIsolationIntegrationTest {

    private static final String BOOTSTRAP = "localhost:9092";
    private static final String SUFFIX = UUID.randomUUID().toString().substring(0, 8);
    private static final String TOPIC = "it.seckill-order." + SUFFIX;
    private static final String DLT = TOPIC + ".DLT";

    /** 落库时永久冲突的订单。 */
    private static final long CONFLICT_ORDER = 3L;
    /** 前 4 次落库遇到连接失败、之后恢复的订单（每次投递先整批、再逐条各调用一次，即失败 2 次投递）。 */
    private static final long TRANSIENT_ORDER = 10L;
    /** DLT 中前两次找不到 Outbox 记录的订单。 */
    private static final long DLT_MISSING_OUTBOX_ORDER = 31L;

    static final Set<Long> CREATED = ConcurrentHashMap.newKeySet();
    static final Map<Long, AtomicInteger> ATTEMPTS = new ConcurrentHashMap<>();

    @Autowired
    private SeckillOrderOutboxMapper outboxMapper;
    @Autowired
    private MeterRegistry registry;
    @Autowired
    @Qualifier("deadLetterBytesKafkaTemplate")
    private KafkaTemplate<String, byte[]> rawTemplate;

    static boolean kafkaAvailable() {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("localhost", 9092), 500);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("hmdp.kafka.seckill-order.topic", () -> TOPIC);
        registry.add("hmdp.kafka.seckill-order.dlt-topic", () -> DLT);
        registry.add("hmdp.kafka.seckill-order.consumer-group", () -> "it-main-" + SUFFIX);
        registry.add("hmdp.kafka.seckill-order.dlt-consumer-group", () -> "it-dlt-" + SUFFIX);
        registry.add("hmdp.kafka.seckill-order.partitions", () -> "1");
        registry.add("hmdp.kafka.seckill-order.replicas", () -> "1");
        registry.add("hmdp.kafka.seckill-order.min-in-sync-replicas", () -> "1");
        registry.add("hmdp.kafka.seckill-order.consumer-concurrency", () -> "1");
        registry.add("hmdp.kafka.seckill-order.retry-initial-backoff-ms", () -> "100");
        registry.add("hmdp.kafka.seckill-order.retry-max-backoff-ms", () -> "400");
        registry.add("hmdp.kafka.seckill-order.dlt-retry-max-backoff-ms", () -> "400");
    }

    @Test
    void oneConflictingRecordGoesToDltAloneWhileTheRestPersist() throws Exception {
        for (long orderId = 1; orderId <= 5; orderId++) {
            sendJson(TOPIC, orderId);
        }

        awaitTrue(() -> CREATED.containsAll(List.of(1L, 2L, 4L, 5L)), "orders 1,2,4,5 persisted");
        Mockito.verify(outboxMapper, Mockito.timeout(15_000))
                .markManualReview(Mockito.eq(CONFLICT_ORDER), Mockito.anyString());
        for (long orderId : List.of(1L, 2L, 4L, 5L)) {
            Mockito.verify(outboxMapper, Mockito.never())
                    .markManualReview(Mockito.eq(orderId), Mockito.anyString());
        }
        assertEquals(1, countDltRecords(String.valueOf(CONFLICT_ORDER)));
    }

    @Test
    void transientFailureRetriesInPlaceWithoutManualReview() throws Exception {
        sendJson(TOPIC, TRANSIENT_ORDER);

        awaitTrue(() -> CREATED.contains(TRANSIENT_ORDER), "transient order persisted");
        Mockito.verify(outboxMapper, Mockito.never())
                .markManualReview(Mockito.eq(TRANSIENT_ORDER), Mockito.anyString());
        assertTrue(registry.find("seckill.consumer.retries")
                .tag("exception", "CannotGetJdbcConnectionException").counter().count() >= 2);
        assertEquals(0, countDltRecords(String.valueOf(TRANSIENT_ORDER)));
    }

    @Test
    void poisonMessageGoesToDltByteForByteAndPartitionKeepsFlowing() throws Exception {
        byte[] poison = "{not-json".getBytes(StandardCharsets.UTF_8);
        rawTemplate.send(TOPIC, "poison-" + SUFFIX, poison).get();
        sendJson(TOPIC, 21L);

        awaitTrue(() -> CREATED.contains(21L), "order after poison persisted");
        List<ConsumerRecord<String, byte[]>> dlt = readDlt("poison-" + SUFFIX);
        assertEquals(1, dlt.size());
        assertArrayEquals(poison, dlt.get(0).value());
        awaitTrue(() -> registry.find("seckill.dlt.unrecoverable").counter() != null
                && registry.find("seckill.dlt.unrecoverable").counter().count() >= 1,
                "DLT consumer skipped the unreadable record");
        assertTrue(registry.find("seckill.consumer.dlt").tag("reason", "poison")
                .counter().count() >= 1);
    }

    @Test
    void messageWithoutTypeHeaderIsConsumed() throws Exception {
        // deadLetterBytesKafkaTemplate 发出的是纯字节，没有 __TypeId__ 头。
        rawTemplate.send(TOPIC, "41", json(41L)).get();

        awaitTrue(() -> CREATED.contains(41L), "order without type header persisted");
    }

    @Test
    void failingDeadLetterIsRetriedInPlaceAndNeverRepublished() throws Exception {
        rawTemplate.send(DLT, String.valueOf(DLT_MISSING_OUTBOX_ORDER),
                json(DLT_MISSING_OUTBOX_ORDER)).get();

        Mockito.verify(outboxMapper, Mockito.timeout(15_000))
                .markManualReview(Mockito.eq(DLT_MISSING_OUTBOX_ORDER), Mockito.anyString());
        assertTrue(ATTEMPTS.get(DLT_MISSING_OUTBOX_ORDER).get() >= 3);
        assertEquals(1, countDltRecords(String.valueOf(DLT_MISSING_OUTBOX_ORDER)));
    }

    private void sendJson(String topic, long orderId) throws Exception {
        rawTemplate.send(topic, String.valueOf(orderId), json(orderId)).get();
    }

    private static byte[] json(long orderId) {
        return ("{\"eventId\":\"" + orderId + "\",\"orderId\":" + orderId
                + ",\"voucherId\":2,\"userId\":" + (100 + orderId)
                + ",\"autoIssued\":false,\"occurredAtEpochMillis\":0}")
                .getBytes(StandardCharsets.UTF_8);
    }

    private long countDltRecords(String key) {
        return readDlt(key).size();
    }

    private List<ConsumerRecord<String, byte[]>> readDlt(String key) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "it-reader-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        List<ConsumerRecord<String, byte[]>> matched = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> reader = new KafkaConsumer<>(
                properties, new StringDeserializer(), new ByteArrayDeserializer())) {
            reader.subscribe(Collections.singletonList(DLT));
            long deadline = System.currentTimeMillis() + 5_000;
            while (System.currentTimeMillis() < deadline) {
                reader.poll(Duration.ofMillis(500)).forEach(record -> {
                    if (key.equals(record.key())) {
                        matched.add(record);
                    }
                });
            }
        }
        return matched;
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition, String what)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Timed out waiting for: " + what);
    }

    @Configuration
    @EnableKafka
    @Import({SeckillOrderKafkaConfig.class, KafkaDeadLetterConfig.class,
            SeckillOrderKafkaConsumer.class, SeckillDeadLetterInspector.class,
            SeckillConsumerMetrics.class})
    static class TestConfig {

        @Bean
        static PropertySourcesPlaceholderConfigurer placeholders() {
            return new PropertySourcesPlaceholderConfigurer();
        }

        @Bean
        KafkaProperties kafkaProperties() {
            KafkaProperties properties = new KafkaProperties();
            properties.setBootstrapServers(List.of(BOOTSTRAP));
            properties.getProducer().setValueSerializer(JsonSerializer.class);
            properties.getConsumer().setAutoOffsetReset("earliest");
            return properties;
        }

        @Bean
        KafkaAdmin kafkaAdmin() {
            return new KafkaAdmin(Map.of("bootstrap.servers", BOOTSTRAP));
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        SeckillOrderConsumerService consumerService() {
            SeckillOrderConsumerService service = Mockito.mock(SeckillOrderConsumerService.class);
            Mockito.when(service.createOrders(Mockito.anyList())).thenAnswer(invocation -> {
                List<SeckillOrderMessage> messages = invocation.getArgument(0);
                List<VoucherOrder> orders = new ArrayList<>();
                for (SeckillOrderMessage message : messages) {
                    fail(message);
                }
                for (SeckillOrderMessage message : messages) {
                    orders.add(created(message));
                }
                return orders;
            });
            Mockito.when(service.createOrder(Mockito.any())).thenAnswer(invocation -> {
                SeckillOrderMessage message = invocation.getArgument(0);
                fail(message);
                return created(message);
            });
            return service;
        }

        private static void fail(SeckillOrderMessage message) {
            long orderId = message.getOrderId();
            if (orderId == CONFLICT_ORDER) {
                throw new OrderIdConflictException(orderId, 999L);
            }
            if (orderId == TRANSIENT_ORDER && ATTEMPTS.computeIfAbsent(orderId,
                    ignored -> new AtomicInteger()).incrementAndGet() <= 4) {
                throw new CannotGetJdbcConnectionException("database unavailable");
            }
        }

        private static VoucherOrder created(SeckillOrderMessage message) {
            CREATED.add(message.getOrderId());
            return new VoucherOrder().setId(message.getOrderId())
                    .setVoucherId(message.getVoucherId()).setUserId(message.getUserId());
        }

        @Bean
        SeckillOrderOutboxMapper outboxMapper() {
            SeckillOrderOutboxMapper mapper = Mockito.mock(SeckillOrderOutboxMapper.class);
            Mockito.when(mapper.findByOrderId(Mockito.anyLong())).thenAnswer(invocation -> {
                long orderId = invocation.getArgument(0);
                if (orderId == DLT_MISSING_OUTBOX_ORDER && ATTEMPTS.computeIfAbsent(orderId,
                        ignored -> new AtomicInteger()).incrementAndGet() <= 2) {
                    return null;
                }
                return SeckillOrderOutboxEvent.pending(orderId, 2L, 100 + orderId, false);
            });
            Mockito.when(mapper.markManualReview(Mockito.anyLong(), Mockito.anyString()))
                    .thenReturn(1);
            return mapper;
        }

        @Bean
        ISeckillTopBuyerService topBuyerService() {
            return Mockito.mock(ISeckillTopBuyerService.class);
        }

        @Bean
        com.hmdp.service.SeckillOrderFailureService failureService() {
            return Mockito.mock(com.hmdp.service.SeckillOrderFailureService.class);
        }

        @Bean
        SeckillOrderReceiptService receiptService() {
            return Mockito.mock(SeckillOrderReceiptService.class);
        }
    }
}
