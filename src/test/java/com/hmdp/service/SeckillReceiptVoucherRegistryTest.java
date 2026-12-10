package com.hmdp.service;

import com.hmdp.mapper.SeckillVoucherMapper;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import java.util.Arrays;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SeckillReceiptVoucherRegistryTest {
    @Test
    void combinesActiveRedisVouchersWithCachedRecentMysqlVouchers() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ZSetOperations<String, String> zsets = mock(ZSetOperations.class);
        SeckillVoucherMapper mapper = mock(SeckillVoucherMapper.class);
        when(redis.opsForZSet()).thenReturn(zsets);
        when(zsets.rangeByScore(eq("seckill:active-vouchers"), anyDouble(), eq(Double.POSITIVE_INFINITY)))
                .thenReturn(Set.of("2", "3"));
        when(mapper.findRecentVoucherIds(any())).thenReturn(Arrays.asList(1L, 2L));
        SeckillReceiptVoucherRegistry registry = new SeckillReceiptVoucherRegistry(redis, mapper);
        assertEquals(Set.of(1L, 2L, 3L), registry.voucherIds());
        assertEquals(Set.of(1L, 2L, 3L), registry.voucherIds());
        verify(mapper, times(1)).findRecentVoucherIds(any());
    }
}
