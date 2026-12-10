package com.hmdp.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 秒杀抢购结果计数，暴露为 Prometheus 指标 {@code seckill_attempts_total{result="..."}}。
 *
 * <p>result 只取有限的几个枚举值（与 seckill.lua 返回码一一对应），避免标签高基数。
 */
@Component
public class SeckillMetrics {

    public static final String ACCEPTED = "accepted";
    public static final String SOLD_OUT = "sold_out";
    public static final String DUPLICATE = "duplicate";
    public static final String NOT_FOUND = "not_found";
    public static final String NOT_STARTED = "not_started";
    public static final String ENDED = "ended";
    public static final String UNAVAILABLE = "unavailable";
    public static final String TOKEN_INVALID = "token_invalid";
    public static final String RECOVERING = "recovering";
    /** Lua 执行异常或返回空，结果无法确认。 */
    public static final String UNCONFIRMED = "unconfirmed";
    public static final String OTHER = "other";

    private final MeterRegistry registry;
    private final Counter replicaUnconfirmed;
    private final Map<String, Counter> counters = new ConcurrentHashMap<>();

    public SeckillMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.replicaUnconfirmed = registry.counter("seckill.accept.replica_unconfirmed");
    }

    public void record(String result) {
        counters.computeIfAbsent(result, r -> Counter.builder("seckill.attempts")
                        .description("秒杀抢购请求结果")
                        .tag("result", r)
                        .register(registry))
                .increment();
    }

    public void recordReplicaUnconfirmed() {
        replicaUnconfirmed.increment();
    }

    /** seckill.lua 返回码 → result 标签。 */
    public void recordLuaCode(long code) {
        record(resultOf(code));
    }

    static String resultOf(long code) {
        switch ((int) code) {
            case 0: return ACCEPTED;
            case 1: return SOLD_OUT;
            case 2: return DUPLICATE;
            case 3: return NOT_FOUND;
            case 4: return NOT_STARTED;
            case 5: return ENDED;
            case 6: return UNAVAILABLE;
            case 7: return TOKEN_INVALID;
            case 8: return RECOVERING;
            default: return OTHER;
        }
    }
}
