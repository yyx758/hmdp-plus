package com.hmdp.service;

import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.utils.SeckillKeys;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import static org.junit.jupiter.api.Assertions.*;
import static com.hmdp.utils.RedisConstants.SECKILL_ACTIVE_VOUCHERS_KEY;
import static org.mockito.Mockito.mock;

/** Requires default Compose MySQL and Redis, without another application relay running. */
@SpringBootTest(classes = SeckillOrderReconciliationIntegrationTest.Config.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = "hmdp.seckill.failover.auto-reconcile=false")
class SeckillOrderReconciliationIntegrationTest {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @MapperScan("com.hmdp.mapper")
    @Import({SeckillOrderReconciliationService.class, SeckillReconciliationSnapshotReader.class,
            SeckillOrderHandoffService.class})
    static class Config {
        @Bean ISeckillVoucherService voucherService() { return mock(ISeckillVoucherService.class); }
        @Bean MeterRegistry registry() { return new SimpleMeterRegistry(); }
    }

    @Autowired SeckillOrderReconciliationService reconciliation;
    @Autowired SeckillReconciliationSnapshotReader snapshots;
    @Autowired SeckillOrderOutboxMapper outbox;
    @Autowired VoucherOrderMapper orders;
    @Autowired SeckillOrderHandoffService handoff;
    @Autowired StringRedisTemplate redis;
    @Autowired JdbcTemplate jdbc;
    @Autowired PlatformTransactionManager transactionManager;
    private final long voucherId = 9_000_000_000L + ThreadLocalRandom.current().nextLong(1_000_000_000L);
    private final long firstOrder = 8_000_000_000_000_000L + voucherId * 1000;

    @AfterEach void cleanUp() {
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id = ?", voucherId);
        jdbc.update("DELETE FROM tb_seckill_order_outbox WHERE voucher_id = ?", voucherId);
        jdbc.update("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?", voucherId);
        redis.opsForZSet().remove(SECKILL_ACTIVE_VOUCHERS_KEY, Long.toString(voucherId));
        Set<String> keys = redis.keys("seckill:{" + voucherId + "}:*");
        if (keys != null && !keys.isEmpty()) redis.delete(keys);
    }

    @Test void concurrentConsumerProducesConsistentRebuild() throws Exception {
        assertTrue(AopUtils.isAopProxy(snapshots));
        jdbc.update("INSERT INTO tb_seckill_voucher(voucher_id, stock, begin_time, end_time) VALUES (?, 500, NOW(), DATE_ADD(NOW(), INTERVAL 1 DAY))", voucherId);
        redis.opsForZSet().add(SECKILL_ACTIVE_VOUCHERS_KEY, Long.toString(voucherId),
                System.currentTimeMillis() + TimeUnit.DAYS.toMillis(1));
        List<SeckillOrderOutboxEvent> events = new ArrayList<>();
        for (int i = 0; i < 200; i++) events.add(SeckillOrderOutboxEvent.pending(firstOrder + i, voucherId, firstOrder + i, false));
        assertEquals(200, outbox.insertIgnoreBatch(events));
        redis.opsForZSet().add(SeckillKeys.handoff(voucherId), handoff.buildMember(firstOrder + 199, firstOrder + 199, false), 1);
        redis.opsForZSet().add(SeckillKeys.handoff(voucherId), handoff.buildMember(firstOrder + 500, firstOrder + 500, false), 1);
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch persisted = new CountDownLatch(1);
        CountDownLatch paused = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        Future<?> consumer = executor.submit(() -> {
            TransactionTemplate tx = new TransactionTemplate(transactionManager);
            for (int i = 0; i < 150 && running.get(); i++) {
                long id = firstOrder + i;
                tx.executeWithoutResult(status -> {
                    jdbc.update("INSERT INTO tb_voucher_order(id, user_id, voucher_id) VALUES (?, ?, ?)", id, id, voucherId);
                    assertEquals(1, jdbc.update("UPDATE tb_seckill_voucher SET stock = stock - 1 WHERE voucher_id = ?", voucherId));
                    assertEquals(1, jdbc.update("UPDATE tb_seckill_order_outbox SET status = 'COMPLETED', completed_time = NOW() WHERE order_id = ?", id));
                });
                persisted.countDown();
                try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            }
        });
        Future<?> relay = executor.submit(() -> {
            while (running.get()) {
                if (Boolean.TRUE.equals(redis.hasKey(SeckillKeys.recovery(voucherId)))) {
                    redis.opsForValue().set(SeckillKeys.relayPaused(voucherId), "1", 30, TimeUnit.SECONDS);
                    paused.countDown();
                }
                try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            }
        });
        try {
            assertTrue(persisted.await(10, TimeUnit.SECONDS));
            assertFalse(consumer.isDone());
            reconciliation.reconcileVoucher(voucherId);
            assertEquals(0, paused.getCount(), "active voucher must wait for the fake relay");
            assertFalse(consumer.isDone(), "consumer must still be running during reconciliation");
        } finally {
            running.set(false);
            try { consumer.get(10, TimeUnit.SECONDS); relay.get(10, TimeUnit.SECONDS); }
            finally { executor.shutdownNow(); assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS)); }
        }
        int stock = jdbc.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?", Integer.class, voucherId);
        List<SeckillOrderOutboxEvent> pending = outbox.findUnpersistedEvents(voucherId);
        assertTrue(pending.size() < 200);
        assertFalse(pending.isEmpty());
        assertEquals(stock - pending.size() - 1, Integer.parseInt(Objects.requireNonNull(redis.opsForValue().get(SeckillKeys.stock(voucherId)))));
        Set<String> expected = orders.findActiveUserIds(voucherId).stream().map(String::valueOf).collect(Collectors.toSet());
        pending.forEach(event -> expected.add(event.getUserId().toString()));
        expected.add(Long.toString(firstOrder + 199));
        expected.add(Long.toString(firstOrder + 500));
        assertEquals(expected, redis.opsForSet().members(SeckillKeys.buyers(voucherId)));
    }
    @Test void snapshotIncludesCompletedOutboxRows() {
        jdbc.update("INSERT INTO tb_seckill_voucher(voucher_id, stock, begin_time, end_time) VALUES (?, 10, NOW(), DATE_ADD(NOW(), INTERVAL 1 DAY))", voucherId);
        assertEquals(1, outbox.insertIgnore(SeckillOrderOutboxEvent.pending(firstOrder, voucherId, firstOrder, false)));
        jdbc.update("UPDATE tb_seckill_order_outbox SET status = 'COMPLETED', completed_time = NOW() WHERE order_id = ?", firstOrder);

        SeckillReconciliationSnapshotReader.Snapshot snapshot = snapshots.read(voucherId, List.of(firstOrder, firstOrder + 1));

        assertTrue(snapshot.unpersisted().isEmpty());
        assertEquals(Set.of(firstOrder), snapshot.handoffOrderIdsInOutbox());
    }
}
