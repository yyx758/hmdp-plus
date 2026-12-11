package com.hmdp.service;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.utils.SeckillKeys;
import org.junit.jupiter.api.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class SeckillOrderReceiptFailedRedisIntegrationTest {
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;
    private SeckillOrderReceiptService service;
    private final long voucher = 7_000_000_000L + ThreadLocalRandom.current().nextInt(1000000);
    private final VoucherOrder order = new VoucherOrder().setId(1001L).setUserId(7L).setVoucherId(voucher);
    private List<String> keys() { return List.of(SeckillKeys.accepted(voucher), SeckillKeys.acceptedExpire(voucher),
            SeckillKeys.acceptedUser(voucher), SeckillKeys.acceptedAudit(voucher), SeckillKeys.buyers(voucher)); }
    @BeforeEach void setup() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("localhost", 6380);
        config.setPassword("123456");
        factory = new LettuceConnectionFactory(config); factory.afterPropertiesSet(); factory.start();
        redis = new StringRedisTemplate(factory); redis.afterPropertiesSet();
        service = new SeckillOrderReceiptService(redis, mock(SeckillReceiptVoucherRegistry.class), 600);
    }
    @AfterEach void cleanup() { redis.delete(keys()); redis.delete(SeckillKeys.stock(voucher)); factory.destroy(); }
    @Test void processingFailureRemovesAuditAndEligibilityWithoutChangingStock() {
        redis.opsForHash().put(keys().get(0), "1001", voucherReceipt("PROCESSING"));
        redis.opsForHash().put(keys().get(2), "7", "1001");
        redis.opsForZSet().add(keys().get(3), "1001", 1);
        redis.opsForSet().add(keys().get(4), "7");
        redis.opsForValue().set(SeckillKeys.stock(voucher), "9");
        service.markFailed(order);
        assertEquals(voucherReceipt("FAILED"), redis.opsForHash().get(keys().get(0), "1001"));
        assertNull(redis.opsForZSet().score(keys().get(3), "1001"));
        assertNotNull(redis.opsForZSet().score(keys().get(1), "1001"));
        assertNull(redis.opsForHash().get(keys().get(2), "7"));
        assertFalse(redis.opsForSet().isMember(keys().get(4), "7"));
        assertEquals("9", redis.opsForValue().get(SeckillKeys.stock(voucher)));
    }
    @Test void terminalStatesAndMismatchAreNotOverwritten() {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/seckill_receipt_failed.lua")); script.setResultType(Long.class);
        for (String status : List.of("SUCCESS", "CANCELLED")) {
            redis.opsForHash().put(keys().get(0), "1001", voucherReceipt(status));
            assertEquals(0L, redis.execute(script, keys(), "1001", "7", Long.toString(voucher), "10000"));
            assertEquals(voucherReceipt(status), redis.opsForHash().get(keys().get(0), "1001"));
        }
        redis.opsForHash().put(keys().get(0), "1001", voucherReceipt("PROCESSING"));
        assertEquals(-1L, redis.execute(script, keys(), "1001", "8", Long.toString(voucher), "10000"));
        assertEquals(voucherReceipt("PROCESSING"), redis.opsForHash().get(keys().get(0), "1001"));
    }
    private String voucherReceipt(String status) { return "7|" + voucher + "|123|" + status + "|0"; }
}
