package com.hmdp.config;

import com.hmdp.utils.SeckillKeys;
import org.junit.jupiter.api.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import static com.hmdp.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/** Requires the default local Compose Redis. Uses only isolated voucher and order IDs. */
class SeckillRedisKeyMigrationIntegrationTest {
    private final long first = 9_000_000_000L + ThreadLocalRandom.current().nextLong(1_000_000_000L) * 2;
    private final long second = first + 1;
    private final long third = first + 2;
    private final long excluded = first + 3;
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;
    private final List<Long> ids = Arrays.asList(first, second, third);

    @BeforeEach void connect() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", 6380);
        config.setPassword(RedisPassword.of("123456"));
        factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();
        factory.start();
        redis = new StringRedisTemplate(factory);
        redis.afterPropertiesSet();
    }

    @AfterEach void cleanup() {
        if (redis != null) for (long id : ids) {
            for (String key : legacyKeys(id)) redis.delete(key);
            Set<String> keys = redis.keys("seckill:{" + id + "}:*");
            if (keys != null && !keys.isEmpty()) redis.delete(keys);
            redis.delete(LEGACY_SECKILL_RECOVERY_KEY + id);
            for (long suffix = 1; suffix <= 2; suffix++) {
                String order = order(id, suffix);
                redis.opsForHash().delete(LEGACY_SECKILL_ORDER_ACCEPTED_KEY, order);
                redis.opsForZSet().remove(LEGACY_SECKILL_ORDER_ACCEPTED_AUDIT_KEY, order);
                redis.opsForZSet().remove(LEGACY_SECKILL_ORDER_ACCEPTED_EXPIRE_KEY, order);
            }
        }
        if (redis != null) {
            redis.delete(legacyKeys(excluded).get(8));
            redis.delete(legacyKeys(excluded).get(9));
            redis.delete(SeckillKeys.access(excluded, 7L));
            redis.delete(SeckillKeys.access(excluded, 8L));
        }
        if (factory != null) factory.destroy();
    }

    @Test void forwardIsReentrantAndReverseRestoresEverything() {
        for (long id : ids) seed(id);
        redis.opsForValue().set(legacyKeys(excluded).get(8), "excluded-old");
        redis.opsForValue().set(SeckillKeys.access(excluded, 8L), "excluded-new");
        // Legacy keys are authoritative even when startup previously created a new key.
        redis.opsForValue().set(SeckillKeys.stock(first), "999");
        // A startup metadata refresh may already have created the destination hash.
        redis.opsForHash().putAll(SeckillKeys.meta(first), Map.of("status", "3", "newOnly", "discard"));
        StringRedisTemplate observing = spy(redis);
        AtomicBoolean checked = new AtomicBoolean();
        doAnswer(invocation -> {
            if (checked.compareAndSet(false, true)) {
                for (long id : ids) {
                    assertTrue(Boolean.TRUE.equals(redis.hasKey(SeckillKeys.recovery(id))));
                    assertTrue(Boolean.TRUE.equals(redis.hasKey(LEGACY_SECKILL_RECOVERY_KEY + id)));
                    DefaultRedisScript<Long> script = new DefaultRedisScript<>();
                    script.setScriptSource(new ResourceScriptSource(new ClassPathResource("seckill.lua")));
                    script.setResultType(Long.class);
                    assertEquals(8L, redis.execute(script, Arrays.asList(SeckillKeys.stock(id), SeckillKeys.buyers(id),
                            SeckillKeys.meta(id), SeckillKeys.access(id, 7L), SeckillKeys.handoff(id),
                            SeckillKeys.recovery(id), SeckillKeys.accepted(id), SeckillKeys.acceptedUser(id),
                            SeckillKeys.acceptedAudit(id)), String.valueOf(id), "7", "999", "", "0"));
                }
            }
            return invocation.callRealMethod();
        }).when(observing).rename(anyString(), anyString());
        SeckillRedisKeyMigrationRunner runner = new SeckillRedisKeyMigrationRunner(observing, null, null, "forward");
        runner.migrateVouchers(ids, SeckillRedisKeyMigrationRunner.Mode.FORWARD);
        assertTrue(checked.get());
        assertEquals(Map.of("status", "1", "beginTime", "10"),
                redis.opsForHash().entries(SeckillKeys.meta(first)));
        for (long id : ids) assertLayout(id, true);
        assertExcludedTokens();
        runner.migrateVouchers(ids, SeckillRedisKeyMigrationRunner.Mode.FORWARD);
        for (long id : ids) assertLayout(id, true);
        assertExcludedTokens();
        runner.migrateVouchers(ids, SeckillRedisKeyMigrationRunner.Mode.REVERSE);
        for (long id : ids) assertLayout(id, false);
        assertExcludedTokens();
        verify(observing, times(3)).scan(any());
    }

    private void assertExcludedTokens() {
        assertEquals("excluded-old", redis.opsForValue().get(legacyKeys(excluded).get(8)));
        assertEquals("excluded-new", redis.opsForValue().get(SeckillKeys.access(excluded, 8L)));
        assertFalse(Boolean.TRUE.equals(redis.hasKey(SeckillKeys.access(excluded, 7L))));
        assertFalse(Boolean.TRUE.equals(redis.hasKey(legacyKeys(excluded).get(9))));
    }

    private void seed(long id) {
        List<String> keys = legacyKeys(id);
        redis.opsForValue().set(keys.get(0), "12");
        redis.opsForSet().add(keys.get(1), "7", "8");
        redis.opsForHash().putAll(keys.get(2), Map.of("status", "1", "beginTime", "10"));
        redis.expire(keys.get(2), Duration.ofMinutes(30));
        redis.opsForZSet().add(keys.get(3), "handoff", 3.5);
        redis.opsForHash().put(keys.get(4), "7", order(id, 1));
        redis.opsForSet().add(keys.get(5), "7", "8");
        redis.opsForZSet().add(keys.get(6), "7", 4.5);
        redis.opsForHash().put(keys.get(7), "7", "waiting");
        if (id != third) {
            redis.opsForValue().set(keys.get(8), "token7");
            redis.opsForValue().set(keys.get(9), "token8");
        }
        redis.opsForHash().put(LEGACY_SECKILL_ORDER_ACCEPTED_KEY, order(id, 1), receipt(id, 1));
        redis.opsForHash().put(LEGACY_SECKILL_ORDER_ACCEPTED_KEY, order(id, 2), "8|" + id);
        for (int n = 1; n <= 2; n++) {
            redis.opsForZSet().add(LEGACY_SECKILL_ORDER_ACCEPTED_AUDIT_KEY, order(id, n), 10 + n);
            redis.opsForZSet().add(LEGACY_SECKILL_ORDER_ACCEPTED_EXPIRE_KEY, order(id, n), 20 + n);
        }
    }

    private void assertLayout(long id, boolean current) {
        List<String> legacy = legacyKeys(id), fresh = newKeys(id);
        List<String> keys = current ? fresh : legacy;
        for (String key : current ? legacy : fresh) assertFalse(Boolean.TRUE.equals(redis.hasKey(key)), key);
        assertEquals("12", redis.opsForValue().get(keys.get(0)));
        assertEquals(Set.of("7", "8"), redis.opsForSet().members(keys.get(1)));
        assertEquals(Map.of("status", "1", "beginTime", "10"), redis.opsForHash().entries(keys.get(2)));
        assertTrue(redis.getExpire(keys.get(2)) > 0);
        assertEquals(3.5, redis.opsForZSet().score(keys.get(3), "handoff"));
        assertEquals(order(id, 1), redis.opsForHash().get(keys.get(4), "7"));
        assertEquals(Set.of("7", "8"), redis.opsForSet().members(keys.get(5)));
        assertEquals(4.5, redis.opsForZSet().score(keys.get(6), "7"));
        assertEquals("waiting", redis.opsForHash().get(keys.get(7), "7"));
        if (id == third) {
            assertNull(redis.opsForValue().get(keys.get(8)));
            assertNull(redis.opsForValue().get(keys.get(9)));
        } else {
            assertEquals("token7", redis.opsForValue().get(keys.get(8)));
            assertEquals("token8", redis.opsForValue().get(keys.get(9)));
        }
        for (int n = 1; n <= 2; n++) {
            String order = order(id, n);
            String receipt = receipt(id, n);
            assertEquals(receipt, redis.opsForHash().get(LEGACY_SECKILL_ORDER_ACCEPTED_KEY, order));
            if (current) assertEquals(receipt, redis.opsForHash().get(SeckillKeys.accepted(id), order));
            assertEquals((double) (10 + n), redis.opsForZSet().score(current ? SeckillKeys.acceptedAudit(id) : LEGACY_SECKILL_ORDER_ACCEPTED_AUDIT_KEY, order));
            assertEquals((double) (20 + n), redis.opsForZSet().score(current ? SeckillKeys.acceptedExpire(id) : LEGACY_SECKILL_ORDER_ACCEPTED_EXPIRE_KEY, order));
            if (current) {
                assertNull(redis.opsForZSet().score(LEGACY_SECKILL_ORDER_ACCEPTED_AUDIT_KEY, order));
                assertNull(redis.opsForZSet().score(LEGACY_SECKILL_ORDER_ACCEPTED_EXPIRE_KEY, order));
            }
        }
        if (!current) {
            assertFalse(Boolean.TRUE.equals(redis.hasKey(SeckillKeys.accepted(id))));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(SeckillKeys.acceptedAudit(id))));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(SeckillKeys.acceptedExpire(id))));
        }
        assertFalse(Boolean.TRUE.equals(redis.hasKey(SeckillKeys.recovery(id))));
        assertFalse(Boolean.TRUE.equals(redis.hasKey(LEGACY_SECKILL_RECOVERY_KEY + id)));
    }

    private String receipt(long id, long n) {
        if (n == 2) return "8|" + id;
        return "7|" + id + (id == first ? "|123|PROCESSING|0" : "|123|PROCESSING");
    }
    private static String order(long id, long n) { return Long.toString(id * 10 + n); }
    private static List<String> legacyKeys(long id) {
        return Arrays.asList(LEGACY_SECKILL_STOCK_KEY + id, LEGACY_SECKILL_ORDER_KEY + id,
                LEGACY_SECKILL_VOUCHER_META_KEY + id, LEGACY_SECKILL_ORDER_HANDOFF_KEY + "{" + id + "}",
                LEGACY_SECKILL_ORDER_ACCEPTED_USER_KEY + id, LEGACY_SECKILL_SUBSCRIBE_USER_KEY + id,
                LEGACY_SECKILL_SUBSCRIBE_QUEUE_KEY + id, LEGACY_SECKILL_SUBSCRIBE_STATUS_KEY + id,
                LEGACY_SECKILL_ACCESS_TOKEN_KEY + "{" + id + "}:7", LEGACY_SECKILL_ACCESS_TOKEN_KEY + "{" + id + "}:8");
    }
    private static List<String> newKeys(long id) {
        return Arrays.asList(SeckillKeys.stock(id), SeckillKeys.buyers(id), SeckillKeys.meta(id),
                SeckillKeys.handoff(id), SeckillKeys.acceptedUser(id), SeckillKeys.subscribers(id),
                SeckillKeys.subscribeQueue(id), SeckillKeys.subscribeStatus(id), SeckillKeys.access(id, 7L), SeckillKeys.access(id, 8L));
    }
}
