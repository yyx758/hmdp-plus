package com.hmdp.service;

import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.output.IntegerOutput;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisSentinelConfiguration;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettuceConnection;
import org.springframework.data.redis.connection.lettuce.LettucePoolingClientConfiguration;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;

/** Owns the non-shared, pooled connections on which acceptance and WAIT execute together. */
@Component
public class SeckillAcceptanceRedisExecutor {
    private final RedisProperties properties;
    private final int waitReplicas;
    private final long waitTimeoutMs;
    private LettuceConnectionFactory factory;
    private StringRedisTemplate template;

    public SeckillAcceptanceRedisExecutor(RedisProperties properties,
            @Value("${hmdp.seckill.accept.wait-replicas:1}") int waitReplicas,
            @Value("${hmdp.seckill.accept.wait-timeout-ms:50}") long waitTimeoutMs) {
        if (waitReplicas < 0 || (waitReplicas > 0 && waitTimeoutMs <= 0)) {
            throw new IllegalArgumentException("WAIT replicas must be non-negative and timeout positive when enabled");
        }
        this.properties = properties;
        this.waitReplicas = waitReplicas;
        this.waitTimeoutMs = waitTimeoutMs;
    }

    @PostConstruct
    public void init() {
        GenericObjectPoolConfig<StatefulConnection<?, ?>> pool = new GenericObjectPoolConfig<>();
        RedisProperties.Pool configuredPool = properties.getLettuce().getPool();
        if (configuredPool != null) {
            pool.setMaxTotal(configuredPool.getMaxActive());
            pool.setMaxIdle(configuredPool.getMaxIdle());
            pool.setMinIdle(configuredPool.getMinIdle());
            if (configuredPool.getMaxWait() != null) pool.setMaxWait(configuredPool.getMaxWait());
            if (configuredPool.getTimeBetweenEvictionRuns() != null)
                pool.setTimeBetweenEvictionRuns(configuredPool.getTimeBetweenEvictionRuns());
        }
        var builder = LettucePoolingClientConfiguration.builder().poolConfig(pool);
        if (properties.getTimeout() != null) builder.commandTimeout(properties.getTimeout());
        if (properties.getLettuce().getShutdownTimeout() != null)
            builder.shutdownTimeout(properties.getLettuce().getShutdownTimeout());
        if (properties.getClientName() != null) builder.clientName(properties.getClientName());
        var client = builder.build();
        RedisProperties.Sentinel sentinel = properties.getSentinel();
        if (sentinel != null && sentinel.getMaster() != null && sentinel.getNodes() != null) {
            RedisSentinelConfiguration config = new RedisSentinelConfiguration(sentinel.getMaster(), new HashSet<>(sentinel.getNodes()));
            config.setDatabase(properties.getDatabase());
            config.setUsername(properties.getUsername());
            config.setPassword(RedisPassword.of(properties.getPassword()));
            config.setSentinelUsername(sentinel.getUsername());
            config.setSentinelPassword(RedisPassword.of(sentinel.getPassword()));
            factory = new LettuceConnectionFactory(config, client);
        } else {
            RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(properties.getHost(), properties.getPort());
            config.setDatabase(properties.getDatabase());
            config.setUsername(properties.getUsername());
            config.setPassword(RedisPassword.of(properties.getPassword()));
            factory = new LettuceConnectionFactory(config, client);
        }
        factory.setShareNativeConnection(false);
        factory.afterPropertiesSet();
        factory.start();
        template = new StringRedisTemplate() {
            @Override
            protected RedisConnection preProcessConnection(RedisConnection connection, boolean existingConnection) {
                return connection;
            }
        };
        template.setConnectionFactory(factory);
        template.setExposeConnection(true);
        template.afterPropertiesSet();
    }

    @PreDestroy
    public void destroy() {
        if (factory != null) factory.destroy();
    }

    public int getWaitReplicas() {
        return waitReplicas;
    }

    public AcceptanceResult execute(RedisScript<Long> script, List<String> keys, String... args) {
        byte[][] parameters = new byte[keys.size() + args.length][];
        for (int i = 0; i < keys.size(); i++) parameters[i] = bytes(keys.get(i));
        for (int i = 0; i < args.length; i++) parameters[keys.size() + i] = bytes(args[i]);
        return template.execute((RedisCallback<AcceptanceResult>) connection ->
                executeOnConnection(connection, script, keys.size(), parameters));
    }

    AcceptanceResult executeOnConnection(RedisConnection connection, RedisScript<Long> script,
                                         int keyCount, byte[][] parameters) {
        Long code;
        try {
            code = connection.scriptingCommands().evalSha(script.getSha1(), ReturnType.INTEGER, keyCount, parameters);
        } catch (RuntimeException ex) {
            if (!containsNoScript(ex)) throw ex;
            code = connection.scriptingCommands().eval(bytes(script.getScriptAsString()), ReturnType.INTEGER, keyCount, parameters);
        }
        long acked = -1;
        if (waitReplicas > 0) {
            // Spring Data's generic execute has no WAIT output type hint and defaults to
            // ByteArrayOutput, which cannot decode Redis's integer reply.
            Object response = ((LettuceConnection) connection).execute("WAIT",
                    new IntegerOutput<>(ByteArrayCodec.INSTANCE),
                    bytes(Integer.toString(waitReplicas)), bytes(Long.toString(waitTimeoutMs)));
            if (!(response instanceof Long)) throw new IllegalStateException("Unexpected WAIT response: " + response);
            acked = (Long) response;
        }
        return new AcceptanceResult(code, acked);
    }

    private static boolean containsNoScript(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current.getMessage() != null && current.getMessage().contains("NOSCRIPT")) return true;
        }
        return false;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    public record AcceptanceResult(Long luaCode, long replicasAcked) { }
}
