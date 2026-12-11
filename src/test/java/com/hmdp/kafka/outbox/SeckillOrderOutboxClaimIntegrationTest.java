package com.hmdp.kafka.outbox;

import com.hmdp.mapper.SeckillOrderOutboxMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = SeckillOrderOutboxClaimIntegrationTest.TestConfig.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = "hmdp.seckill.failover.auto-reconcile=false")
class SeckillOrderOutboxClaimIntegrationTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @MapperScan("com.hmdp.mapper")
    @Import(SeckillOrderOutboxClaimService.class)
    static class TestConfig {
    }

    @Autowired private SeckillOrderOutboxClaimService claimService;
    @Autowired private SeckillOrderOutboxMapper mapper;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private DataSource dataSource;

    private final long voucherId = 9_000_000_000L + ThreadLocalRandom.current().nextLong(1_000_000_000L);

    @AfterEach
    void cleanUp() {
        jdbc.update("DELETE FROM tb_seckill_order_outbox WHERE voucher_id = ?", voucherId);
    }

    // Run without any other outbox relay (including the dev app container) on this database.
    @Test
    void concurrentClaimsAreDisjointAndCoverDispatchableRows() throws Exception {
        assertTrue(AopUtils.isAopProxy(claimService), "claim must run through the transactional proxy");
        long firstOrderId = 8_000_000_000_000_000L + voucherId * 100;
        LocalDateTime retryTime = databaseNow().minusMinutes(1);
        List<SeckillOrderOutboxEvent> events = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            long orderId = firstOrderId + i;
            events.add(SeckillOrderOutboxEvent.pending(orderId, voucherId, orderId, false)
                    .setNextRetryTime(retryTime));
        }
        assertEquals(40, mapper.insertIgnoreBatch(events));
        Set<Long> expected = new HashSet<>(jdbc.queryForList(
                "SELECT id FROM tb_seckill_order_outbox WHERE voucher_id = ? "
                        + "AND status = 'PENDING' AND next_retry_time <= NOW() "
                        + "AND (relay_lease_until IS NULL OR relay_lease_until < NOW())",
                Long.class, voucherId));
        assertEquals(40, expected.size());

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        // The production query is global. Temporarily lock other dispatchable rows so this
        // test neither leases them nor loses batch capacity to an unrelated backlog.
        try (Connection connection = dataSource.getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try (PreparedStatement lockOthers = connection.prepareStatement(
                    "SELECT id FROM tb_seckill_order_outbox FORCE INDEX (PRIMARY) "
                            + "WHERE (voucher_id <> ? OR voucher_id IS NULL) "
                            + "AND status IN ('PENDING', 'SENT') AND next_retry_time <= NOW() "
                            + "AND (relay_lease_until IS NULL OR relay_lease_until < NOW()) FOR UPDATE")) {
                lockOthers.setLong(1, voucherId);
                lockOthers.setQueryTimeout(10);
                try (ResultSet ignored = lockOthers.executeQuery()) {
                    while (ignored.next()) {
                        // Consume the result so every matching row is locked before starting.
                    }
                }
            }
            try {
                Future<Set<Long>> first = executor.submit(() -> claim(ready, start, "claim-test-a-" + voucherId));
                Future<Set<Long>> second = executor.submit(() -> claim(ready, start, "claim-test-b-" + voucherId));
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                start.countDown();
                Set<Long> firstIds = first.get(10, TimeUnit.SECONDS);
                Set<Long> secondIds = second.get(10, TimeUnit.SECONDS);
                assertEquals(List.of(15, 25), List.of(
                        Math.min(firstIds.size(), secondIds.size()),
                        Math.max(firstIds.size(), secondIds.size())),
                        "both claimers must make progress");
                Set<Long> overlap = new HashSet<>(firstIds);
                overlap.retainAll(secondIds);
                assertTrue(overlap.isEmpty(), "the same row was claimed twice: " + overlap);
                Set<Long> combined = new HashSet<>(firstIds);
                combined.addAll(secondIds);
                assertEquals(expected, combined, "all test rows should be claimed");
            } finally {
                start.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "claim threads did not stop");
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private LocalDateTime databaseNow() {
        return jdbc.queryForObject("SELECT NOW()", (rs, rowNum) -> rs.getObject(1, LocalDateTime.class));
    }

    private Set<Long> claim(CountDownLatch ready, CountDownLatch start, String owner) throws Exception {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("claim start timed out");
        }
        return claimService.claim(25, owner, databaseNow().plusSeconds(30)).stream()
                .filter(event -> Long.valueOf(voucherId).equals(event.getVoucherId()))
                .map(SeckillOrderOutboxEvent::getId)
                .collect(Collectors.toSet());
    }
}
