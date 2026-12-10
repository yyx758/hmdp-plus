package com.hmdp.service;

import com.hmdp.utils.SeckillKeys;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import static org.junit.jupiter.api.Assertions.*;

/** Requires the project's default local Redis, as do the other Redis integration tests. */
class SeckillAcceptanceScriptsIntegrationTest {
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;
    private final long manual = 9_000_000_000L + ThreadLocalRandom.current().nextLong(1_000_000_000L) * 2;
    private final long automatic = manual + 1;

    @BeforeEach
    void connect() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", 6380);
        config.setPassword(RedisPassword.of("123456"));
        factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();
        factory.start();
        redis = new StringRedisTemplate(factory);
        redis.afterPropertiesSet();
    }
    @AfterEach
    void cleanup() {
        if (redis != null) for (long id : new long[] {manual, automatic}) {
            Set<String> keys = redis.keys("seckill:{" + id + "}:*");
            if (keys != null && !keys.isEmpty()) redis.delete(keys);
        }
        if (factory != null) factory.destroy();
    }
    @Test
    void manualAndAutomaticCreateSameAcceptanceKeys() {
        String sub = SeckillKeys.subscribers(automatic);
        String queue = SeckillKeys.subscribeQueue(automatic);
        redis.opsForValue().set(SeckillKeys.stock(manual), "1");
        redis.opsForValue().set(SeckillKeys.stock(automatic), "1");
        redis.opsForHash().putAll(SeckillKeys.meta(manual), Map.of("beginTime", "1", "endTime", "9999999999999", "status", "1"));
        redis.opsForSet().add(sub, "7");
        redis.opsForZSet().add(queue, "7", 1);
        Set<String> beforeManual = keys(manual);
        Set<String> beforeAuto = keys(automatic);
        Long manualCode = redis.execute(script("seckill.lua"), Arrays.asList(
                SeckillKeys.stock(manual), SeckillKeys.buyers(manual), SeckillKeys.meta(manual),
                SeckillKeys.access(manual, 7L), SeckillKeys.handoff(manual), SeckillKeys.recovery(manual),
                SeckillKeys.accepted(manual), SeckillKeys.acceptedUser(manual), SeckillKeys.acceptedAudit(manual)),
                String.valueOf(manual), "7", "1001", "", "0");
        Long autoCode = redis.execute(script("lua/seckill_auto_issue.lua"), SeckillKeys.autoIssueKeys(automatic),
                String.valueOf(automatic), "7", "1002", "60000");
        assertEquals(0L, manualCode);
        assertEquals(0L, autoCode);
        Set<String> manualCreated = keys(manual); manualCreated.removeAll(beforeManual);
        Set<String> autoCreated = keys(automatic); autoCreated.removeAll(beforeAuto);
        // Both scripts also modify the pre-existing stock key.
        manualCreated.add(SeckillKeys.stock(manual));
        autoCreated.add(SeckillKeys.stock(automatic));
        assertEquals(normalize(manualCreated, manual), normalize(autoCreated, automatic));
        assertTrue(redis.opsForHash().get(SeckillKeys.accepted(manual), "1001").toString().endsWith("|PROCESSING|0"));
        assertTrue(redis.opsForHash().get(SeckillKeys.accepted(automatic), "1002").toString().endsWith("|PROCESSING|1"));
    }
    private Set<String> keys(long voucherId) {
        Set<String> result = redis.keys("seckill:{" + voucherId + "}:*");
        return result == null ? new HashSet<>() : new HashSet<>(result);
    }
    private Set<String> normalize(Set<String> keys, long id) {
        Set<String> result = new HashSet<>();
        for (String key : keys) result.add(key.replace("{" + id + "}", "{v}"));
        return result;
    }
    private DefaultRedisScript<Long> script(String name) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource(name)));
        script.setResultType(Long.class);
        return script;
    }
}
