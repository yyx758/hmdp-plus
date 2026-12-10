package com.hmdp.service;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.mapper.VoucherOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.*;
import java.util.Arrays;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SeckillInventoryAuditServiceTest {
    private ISeckillVoucherService vouchers;
    private VoucherOrderMapper orders;
    private StringRedisTemplate redis;
    private ValueOperations<String, String> values;
    private SetOperations<String, String> sets;
    private ZSetOperations<String, String> zsets;
    private SimpleMeterRegistry registry;
    private SeckillInventoryAuditService service;

    @BeforeEach @SuppressWarnings("unchecked")
    void setup() {
        vouchers = mock(ISeckillVoucherService.class);
        orders = mock(VoucherOrderMapper.class);
        redis = mock(StringRedisTemplate.class);
        values = mock(ValueOperations.class);
        sets = mock(SetOperations.class);
        zsets = mock(ZSetOperations.class);
        registry = new SimpleMeterRegistry();
        when(redis.opsForValue()).thenReturn(values);
        when(redis.opsForSet()).thenReturn(sets);
        when(redis.opsForZSet()).thenReturn(zsets);
        service = new SeckillInventoryAuditService(vouchers, orders, redis, registry);
    }

    private void settled(long id, long count) {
        when(vouchers.getById(id)).thenReturn(new SeckillVoucher().setVoucherId(id).setStock(10));
        when(values.get("seckill:{" + id + "}:stock")).thenReturn("10");
        when(orders.countActiveOrders(id)).thenReturn(count);
        when(sets.size("seckill:{" + id + "}:buyers")).thenReturn(count);
    }

    @Test void deferralsAreIsolatedLoggedAndReset() {
        Logger logger = (Logger) LoggerFactory.getLogger(SeckillInventoryAuditService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start(); logger.addAppender(appender);
        try {
            when(zsets.zCard("seckill:{1}:accepted:audit")).thenReturn(1L);
            settled(2L, 0); settled(1L, 0);
            service.auditVoucher(1L); service.auditVoucher(2L);
            service.auditVoucher(1L); service.auditVoucher(1L);
            verify(orders).countActiveOrders(2L);
            assertEquals(3, registry.get("seckill.audit.deferred").tag("voucherId", "1").gauge().value());
            assertTrue(appender.list.stream().anyMatch(e -> e.getLevel() == Level.ERROR && e.getFormattedMessage().contains("voucherId=1")));
            when(zsets.zCard("seckill:{1}:accepted:audit")).thenReturn(0L);
            service.auditVoucher(1L);
            assertEquals(0, registry.get("seckill.audit.deferred").tag("voucherId", "1").gauge().value());
        } finally { logger.detachAppender(appender); }
    }

    @Test void equalCountsAvoidScanAndUserQuery() {
        settled(2L, 2);
        service.auditVoucher(2L);
        verify(sets, never()).scan(anyString(), any());
        verify(orders, never()).findActiveUserIds(anyLong());
    }

    @Test @SuppressWarnings("unchecked") void differingCountsReportMissingAndExtra() {
        settled(2L, 2);
        when(sets.size("seckill:{2}:buyers")).thenReturn(1L);
        when(orders.findActiveUserIds(2L)).thenReturn(Arrays.asList(7L, 8L));
        Cursor<String> cursor = mock(Cursor.class);
        when(cursor.hasNext()).thenReturn(true, true, false);
        when(cursor.next()).thenReturn("7", "9");
        when(sets.scan(eq("seckill:{2}:buyers"), any(ScanOptions.class))).thenReturn(cursor);
        Logger logger = (Logger) LoggerFactory.getLogger(SeckillInventoryAuditService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>(); appender.start(); logger.addAppender(appender);
        try {
            service.auditVoucher(2L);
            verify(sets).scan(eq("seckill:{2}:buyers"), argThat(o -> o.getCount().equals(500L)));
            verify(cursor).close();
            assertTrue(appender.list.stream().anyMatch(e -> e.getFormattedMessage().contains("missing=[8]") && e.getFormattedMessage().contains("extra=[9]")));
        } finally { logger.detachAppender(appender); }
    }
}
