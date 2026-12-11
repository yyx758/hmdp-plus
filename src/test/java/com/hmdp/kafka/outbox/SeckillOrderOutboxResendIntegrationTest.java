package com.hmdp.kafka.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.kafka.SeckillOrderConsumerLagMonitor;
import com.hmdp.kafka.SeckillOrderKafkaProducer;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.service.SeckillOrderConsumerService;
import com.hmdp.service.impl.VoucherOrderPersistenceServiceImpl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** Requires compose MySQL and Kafka; run without another relay against these test rows. */
@Tag("integration")
@SpringBootTest(classes = SeckillOrderOutboxResendIntegrationTest.TestConfig.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = "hmdp.seckill.failover.auto-reconcile=false")
class SeckillOrderOutboxResendIntegrationTest {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @MapperScan("com.hmdp.mapper")
    @Import({SeckillOrderOutboxClaimService.class, VoucherOrderPersistenceServiceImpl.class,
            SeckillOrderConsumerService.class})
    static class TestConfig { }

    @Autowired private SeckillOrderOutboxMapper mapper;
    @Autowired private SeckillOrderOutboxClaimService claimService;
    @Autowired private SeckillOrderConsumerService consumerService;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private ObjectMapper objectMapper;
    @Value("${spring.kafka.bootstrap-servers}") private String bootstrap;

    @Test
    void defersSentWhileLagIsHighThenResendsWithoutDuplicateOrders() throws Exception {
        long voucherId = 9_000_000_000L + Math.abs(UUID.randomUUID().getLeastSignificantBits() % 1_000_000_000L);
        long orderId = 8_000_000_000_000_000L + voucherId;
        String topic = "it.seckill.resend." + UUID.randomUUID();
        Map<String, Object> adminConfig = Map.of("bootstrap.servers", bootstrap);
        try (AdminClient admin = AdminClient.create(adminConfig)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(20, TimeUnit.SECONDS);
            var factory = new DefaultKafkaProducerFactory<String, SeckillOrderMessage>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class));
            try {
                SeckillOrderKafkaProducer producer = spy(new SeckillOrderKafkaProducer(new KafkaTemplate<>(factory), topic));
                SeckillOrderConsumerLagMonitor monitor = mock(SeckillOrderConsumerLagMonitor.class);
                when(monitor.currentLag()).thenReturn(OptionalLong.of(2), OptionalLong.of(0));
                SeckillOrderOutboxRelay relay = new SeckillOrderOutboxRelay(mapper, producer, claimService,
                        monitor, new SimpleMeterRegistry(), 1, 20, 100, 10, 30, 300, 1, 60);
                String owner = (String) ReflectionTestUtils.getField(relay, "relayOwner");
                jdbc.update("INSERT INTO tb_seckill_voucher (voucher_id, stock, begin_time, end_time) "
                        + "VALUES (?, 2, NOW(), DATE_ADD(NOW(), INTERVAL 1 DAY))", voucherId);
                mapper.insertIgnore(SeckillOrderOutboxEvent.pending(orderId, voucherId, orderId, false)
                        .setNextRetryTime(LocalDateTime.now().minusMinutes(1)));
                SeckillOrderOutboxEvent event = mapper.findByOrderId(orderId);
                jdbc.update("UPDATE tb_seckill_order_outbox SET status = 'SENT', relay_owner = ?, "
                        + "relay_lease_until = DATE_ADD(NOW(), INTERVAL 30 SECOND) WHERE id = ?", owner, event.getId());
                event = mapper.findByOrderId(orderId);
                relay.dispatch(event);
                verify(producer, never()).send(any());
                SeckillOrderOutboxEvent deferred = mapper.findByOrderId(orderId);
                assertTrue(deferred.getNextRetryTime().isAfter(LocalDateTime.now().plusSeconds(240)));
                assertNull(deferred.getRelayOwner());
                assertNull(deferred.getRelayLeaseUntil());

                jdbc.update("UPDATE tb_seckill_order_outbox SET relay_owner = ?, "
                        + "relay_lease_until = DATE_ADD(NOW(), INTERVAL 30 SECOND) WHERE id = ?", owner, event.getId());
                relay.dispatch(mapper.findByOrderId(orderId));
                verify(producer, times(1)).send(any());
                assertEquals(1, mapper.findByOrderId(orderId).getRetryCount());

                Map<String, Object> consumerConfig = Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                        ConsumerConfig.GROUP_ID_CONFIG, "it-resend-" + UUID.randomUUID(),
                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
                try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerConfig)) {
                    TopicPartition partition = new TopicPartition(topic, 0);
                    consumer.assign(List.of(partition));
                    consumer.seekToBeginning(List.of(partition));
                    SeckillOrderMessage message = null;
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                    while (message == null && System.nanoTime() < deadline) {
                        var records = consumer.poll(Duration.ofMillis(500));
                        if (!records.isEmpty()) message = objectMapper.readValue(records.iterator().next().value(), SeckillOrderMessage.class);
                    }
                    assertNotNull(message);
                    consumerService.createOrder(message);
                    consumerService.createOrder(message);
                }
                assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE id = ?", Integer.class, orderId));
                assertEquals(1, jdbc.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?", Integer.class, voucherId));
                assertEquals("COMPLETED", mapper.findByOrderId(orderId).getStatus());
            } finally {
                factory.destroy();
                jdbc.update("DELETE FROM tb_voucher_order WHERE id = ?", orderId);
                jdbc.update("DELETE FROM tb_seckill_order_outbox WHERE order_id = ?", orderId);
                jdbc.update("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?", voucherId);
                admin.deleteTopics(List.of(topic)).all().get(20, TimeUnit.SECONDS);
            }
        }
    }
}
