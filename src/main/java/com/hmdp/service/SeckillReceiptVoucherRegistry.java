package com.hmdp.service;

import com.hmdp.mapper.SeckillVoucherMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import static com.hmdp.utils.RedisConstants.SECKILL_ACTIVE_VOUCHERS_KEY;

/** Combines the live registry with recently ended activities, refreshing MySQL periodically. */
@Slf4j
@Component
public class SeckillReceiptVoucherRegistry {
    private final StringRedisTemplate redis;
    private final SeckillVoucherMapper mapper;
    private volatile Set<Long> recent = Collections.emptySet();
    private volatile long nextRefresh;

    public SeckillReceiptVoucherRegistry(StringRedisTemplate redis, SeckillVoucherMapper mapper) {
        this.redis = redis;
        this.mapper = mapper;
    }

    public Set<Long> voucherIds() {
        long now = System.currentTimeMillis();
        if (now >= nextRefresh) refresh(now);
        Set<Long> result = new LinkedHashSet<>(recent);
        Set<String> active = redis.opsForZSet().rangeByScore(SECKILL_ACTIVE_VOUCHERS_KEY, now, Double.POSITIVE_INFINITY);
        if (active != null) for (String value : active) {
            try { result.add(Long.valueOf(value)); }
            catch (NumberFormatException e) { log.warn("Invalid active voucher id: {}", value); }
        }
        return result;
    }

    private synchronized void refresh(long now) {
        if (now < nextRefresh) return;
        try {
            List<Long> ids = mapper.findRecentVoucherIds(LocalDateTime.now().minusDays(7));
            recent = ids == null ? Collections.emptySet() : new LinkedHashSet<>(ids);
            nextRefresh = now + 60000;
        } catch (RuntimeException e) {
            log.warn("Could not refresh recent voucher registry", e);
            nextRefresh = now + 5000;
        }
    }
}
