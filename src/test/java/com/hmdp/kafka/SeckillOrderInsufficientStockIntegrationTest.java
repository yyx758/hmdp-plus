package com.hmdp.kafka;

import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.kafka.outbox.*;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.utils.SeckillKeys;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.annotation.DirtiesContext;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = "hmdp.seckill.failover.auto-reconcile=false")
@MockitoBean(types = {SeckillOrderOutboxRelay.class, SeckillOrderHandoffRelay.class,
        ShopCacheInvalidationOutboxRelay.class, SeckillVoucherLocalCacheInvalidationOutboxRelay.class})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class SeckillOrderInsufficientStockIntegrationTest {
    private static final String ID = UUID.randomUUID().toString().substring(0, 8);
    private static final String TOPIC = "it.s1." + ID, DLT = TOPIC + ".dlt", GROUP = TOPIC + ".group";
    @DynamicPropertySource static void properties(DynamicPropertyRegistry p) {
        p.add("hmdp.kafka.seckill-order.topic", () -> TOPIC);
        p.add("hmdp.kafka.seckill-order.dlt-topic", () -> DLT);
        p.add("hmdp.kafka.seckill-order.consumer-group", () -> GROUP);
        p.add("hmdp.kafka.seckill-order.dlt-consumer-group", () -> GROUP + ".dlt");
        p.add("hmdp.kafka.seckill-order.partitions", () -> "1");
        p.add("hmdp.kafka.seckill-order.replicas", () -> "1");
        p.add("hmdp.kafka.seckill-order.min-in-sync-replicas", () -> "1");
        p.add("hmdp.kafka.seckill-order.consumer-concurrency", () -> "1");
        p.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
    }
    @Autowired JdbcTemplate jdbc;
    @Autowired SeckillOrderOutboxMapper outbox;
    @Autowired StringRedisTemplate redis;
    @Autowired @Qualifier("seckillOrderKafkaTemplate") KafkaTemplate<String, SeckillOrderMessage> kafka;
    private final long voucher = 8_000_000_000L + ThreadLocalRandom.current().nextInt(10000000);
    private final long first = 8_000_000_000_000_000L + voucher * 1000;
    @AfterEach void clean() {
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id = ?", voucher);
        jdbc.update("DELETE FROM tb_seckill_order_outbox WHERE voucher_id = ?", voucher);
        jdbc.update("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?", voucher);
        Set<String> keys = redis.keys("seckill:{" + voucher + "}:*");
        if (keys != null && !keys.isEmpty()) redis.delete(keys);
    }
    @Test void overAcceptedOrderFailsAndRedeliveryCannotCreateIt() throws Exception {
        jdbc.update("INSERT INTO tb_seckill_voucher(voucher_id,stock,begin_time,end_time) VALUES (?,1,NOW(),DATE_ADD(NOW(), INTERVAL 1 DAY))", voucher);
        for (int i = 0; i < 2; i++) {
            long id = first + i, user = first + 10 + i;
            SeckillOrderOutboxEvent event = SeckillOrderOutboxEvent.pending(id, voucher, user, false)
                    .setNextRetryTime(java.time.LocalDateTime.now().plusHours(1));
            assertEquals(1, outbox.insertIgnore(event));
            redis.opsForHash().put(SeckillKeys.accepted(voucher), Long.toString(id), user + "|" + voucher + "|123|PROCESSING|0");
            redis.opsForHash().put(SeckillKeys.acceptedUser(voucher), Long.toString(user), Long.toString(id));
            redis.opsForSet().add(SeckillKeys.buyers(voucher), Long.toString(user));
            redis.opsForZSet().add(SeckillKeys.acceptedAudit(voucher), Long.toString(id), System.currentTimeMillis() + 3600000);
        }
        SeckillOrderMessage one = message(first), two = message(first + 1);
        kafka.send(TOPIC, "same-partition", one).get(10, TimeUnit.SECONDS);
        kafka.send(TOPIC, "same-partition", two).get(10, TimeUnit.SECONDS);
        await(() -> "COMPLETED".equals(outbox.findByOrderId(first).getStatus())
                && "FAILED".equals(outbox.findByOrderId(first + 1).getStatus()));
        await(() -> String.valueOf(redis.opsForHash().get(SeckillKeys.accepted(voucher), Long.toString(first + 1))).contains("|FAILED|"));
        assertEquals(1, countOrders());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM tb_seckill_order_outbox WHERE voucher_id=? AND status='MANUAL_REVIEW'", Integer.class, voucher));
        kafka.send(TOPIC, "same-partition", two).get(10, TimeUnit.SECONDS);
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", "localhost:9092"))) {
            TopicPartition partition = new TopicPartition(TOPIC, 0);
            await(() -> {
                try {
                    var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                    return offsets.containsKey(partition) && offsets.get(partition).offset() >= 3;
                } catch (Exception e) { return false; }
            });
            assertEquals(0, admin.listOffsets(Map.of(new TopicPartition(DLT, 0), OffsetSpec.latest()))
                    .all().get(10, TimeUnit.SECONDS).get(new TopicPartition(DLT, 0)).offset());
        }
        assertEquals(1, countOrders());
        assertEquals("FAILED", outbox.findByOrderId(first + 1).getStatus());
    }
    private int countOrders() { return jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, voucher); }
    private SeckillOrderMessage message(long id) {
        SeckillOrderOutboxEvent e = outbox.findByOrderId(id);
        return new SeckillOrderMessage(Long.toString(id), e.getId(), id, voucher, e.getUserId(), false, 0L);
    }
    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < end) { if (condition.getAsBoolean()) return; Thread.sleep(100); }
        fail("Timed out waiting for Kafka processing");
    }
}
