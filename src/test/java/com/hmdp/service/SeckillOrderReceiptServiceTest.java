package com.hmdp.service;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.utils.SeckillKeys;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class SeckillOrderReceiptServiceTest {
    @Test
    void terminalAndCleanupUseVoucherScopedKeys() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        SeckillReceiptVoucherRegistry registry = mock(SeckillReceiptVoucherRegistry.class);
        ZSetOperations<String, String> zsets = mock(ZSetOperations.class);
        when(redis.opsForZSet()).thenReturn(zsets);
        when(registry.voucherIds()).thenReturn(new LinkedHashSet<>(Arrays.asList(2L, 3L)));
        when(zsets.rangeByScore(eq(SeckillKeys.acceptedExpire(2L)), eq(0d), anyDouble(), eq(0L), eq(500L)))
                .thenReturn(Set.of("1001"));
        when(zsets.rangeByScore(eq(SeckillKeys.acceptedExpire(3L)), eq(0d), anyDouble(), eq(0L), eq(500L)))
                .thenReturn(Set.of("1002"));
        SeckillOrderReceiptService service = new SeckillOrderReceiptService(redis, registry, 604800);
        service.markSuccess(new VoucherOrder().setId(1001L).setUserId(7L).setVoucherId(2L));
        service.cleanupExpired();
        verify(redis).execute(any(RedisScript.class), eq(Arrays.asList(SeckillKeys.accepted(2L),
                SeckillKeys.acceptedExpire(2L), SeckillKeys.acceptedUser(2L), SeckillKeys.acceptedAudit(2L))),
                eq("1001"), eq("7"), eq("2"), eq("SUCCESS"), anyString());
        verify(redis).execute(any(RedisScript.class), eq(Arrays.asList(SeckillKeys.accepted(2L),
                SeckillKeys.acceptedExpire(2L))), anyString(), eq("1001"));
        verify(redis).execute(any(RedisScript.class), eq(Arrays.asList(SeckillKeys.accepted(3L),
                SeckillKeys.acceptedExpire(3L))), anyString(), eq("1002"));
    }
}
