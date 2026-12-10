package com.hmdp.kafka.outbox;

import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.SeckillOrderHandoffService;
import com.hmdp.service.SeckillOrderOutboxBatchWriter;
import com.hmdp.service.impl.SeckillVoucherServiceImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.SECKILL_ACTIVE_VOUCHERS_KEY;
import static com.hmdp.utils.RedisConstants.seckillHandoffLeaseKey;
import static com.hmdp.utils.RedisConstants.seckillRelayPausedKey;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = SeckillOrderHandoffRelayVisibilityIntegrationTest.TestConfig.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE)
class SeckillOrderHandoffRelayVisibilityIntegrationTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @MapperScan("com.hmdp.mapper")
    @Import({SeckillVoucherServiceImpl.class, SeckillOrderHandoffService.class,
            SeckillOrderOutboxBatchWriter.class})
    static class TestConfig {
    }

    @Autowired private ISeckillVoucherService voucherService;
    @Autowired private SeckillOrderHandoffService handoffService;
    @Autowired private SeckillOrderOutboxBatchWriter batchWriter;
    @Autowired private StringRedisTemplate redis;
    @Autowired private SeckillOrderOutboxMapper mapper;
    @Autowired private JdbcTemplate jdbc;

    private final long voucherId = 9_000_000_000L + ThreadLocalRandom.current().nextLong(1_000_000_000L) * 2;
    private final long probeVoucherId = voucherId + 1;
    private SeckillOrderHandoffRelay relay;

    @AfterEach
    void cleanUp() throws InterruptedException {
        try {
            try {
                redis.opsForZSet().remove(SECKILL_ACTIVE_VOUCHERS_KEY,
                        Long.toString(voucherId), Long.toString(probeVoucherId));
            } finally {
                if (relay != null) {
                    relay.stop();
                    Thread worker = (Thread) ReflectionTestUtils.getField(relay, "worker");
                    if (worker != null) {
                        worker.join(5000);
                        assertTrue(!worker.isAlive(), "relay did not stop");
                    }
                }
            }
        } finally {
            try {
                redis.delete(Arrays.asList(handoffService.buildKey(voucherId),
                        handoffService.buildKey(probeVoucherId), seckillHandoffLeaseKey(voucherId),
                        seckillHandoffLeaseKey(probeVoucherId), seckillRelayPausedKey(voucherId),
                        seckillRelayPausedKey(probeVoucherId)));
            } finally {
                jdbc.update("DELETE FROM tb_seckill_order_outbox WHERE voucher_id IN (?, ?)",
                        voucherId, probeVoucherId);
            }
        }
    }

    @Test
    void seesVoucherAddedAfterInitialRegistryRefreshWithinOneSecond() throws Exception {
        assertTrue(AopUtils.isAopProxy(batchWriter), "outbox inserts must commit transactionally");
        long endScore = LocalDateTime.now().plusHours(1).plusMinutes(10)
                .atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        redis.opsForZSet().add(SECKILL_ACTIVE_VOUCHERS_KEY, Long.toString(probeVoucherId), endScore);
        relay = new SeckillOrderHandoffRelay(voucherService, handoffService, batchWriter,
                redis, 100, 20, 1000, 100, 5000, 15, 60);
        relay.start();

        long readyDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!Boolean.TRUE.equals(redis.hasKey(seckillHandoffLeaseKey(probeVoucherId)))
                && System.nanoTime() < readyDeadline) {
            Thread.sleep(50);
        }
        assertTrue(Boolean.TRUE.equals(redis.hasKey(seckillHandoffLeaseKey(probeVoucherId))),
                "relay did not finish its first registry refresh");

        long orderId = 8_500_000_000_000_000L + voucherId;
        long userId = voucherId;
        redis.opsForZSet().add(SECKILL_ACTIVE_VOUCHERS_KEY, Long.toString(voucherId), endScore);
        long start = System.nanoTime();
        redis.opsForZSet().add(handoffService.buildKey(voucherId),
                orderId + "|" + userId + "|0", System.currentTimeMillis());
        long deadline = start + TimeUnit.SECONDS.toNanos(1);
        SeckillOrderOutboxEvent event = null;
        while (System.nanoTime() < deadline) {
            event = mapper.findByOrderId(orderId);
            if (event != null) {
                break;
            }
            Thread.sleep(50);
        }
        assertNotNull(event, "handoff was not persisted within one second");
        assertTrue(System.nanoTime() <= deadline, "handoff exceeded the one-second deadline");
        assertEquals(Long.valueOf(voucherId), event.getVoucherId());
        assertEquals(Long.valueOf(userId), event.getUserId());
        assertEquals(Boolean.FALSE, event.getAutoIssued());
    }
}
