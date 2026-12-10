package com.hmdp.config;

import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.entity.SeckillVoucher;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ZSetOperations;
import java.util.List;
import com.hmdp.service.ISeckillVoucherService;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import java.time.Duration;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeckillRedisKeyMigrationRunnerTest {
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final ValueOperations<String, String> values = mock(ValueOperations.class);
    private final ISeckillVoucherService vouchers = mock(ISeckillVoucherService.class);
    private final SeckillOrderOutboxMapper outbox = mock(SeckillOrderOutboxMapper.class);

    private SeckillRedisKeyMigrationRunner runner(String mode) {
        return new SeckillRedisKeyMigrationRunner(redis, vouchers, outbox, mode);
    }

    @Test void markerPresentDoesNoWork() throws Exception {
        when(redis.hasKey(SeckillRedisKeyMigrationRunner.MARKER_KEY)).thenReturn(true);
        runner("forward").run(null);
        verifyNoInteractions(vouchers, outbox);
        verify(redis, never()).opsForValue();
    }

    @Test void lockLoserWaitsForMarker() throws Exception {
        when(redis.hasKey(SeckillRedisKeyMigrationRunner.MARKER_KEY)).thenReturn(false, false, true);
        when(redis.opsForValue()).thenReturn(values);
        when(values.setIfAbsent(eq(SeckillRedisKeyMigrationRunner.LOCK_KEY), anyString(), any(Duration.class))).thenReturn(false);
        runner("forward").run(null);
        verify(redis, times(3)).hasKey(SeckillRedisKeyMigrationRunner.MARKER_KEY);
        verifyNoInteractions(vouchers, outbox);
    }

    @Test void offDoesNothing() throws Exception {
        runner("off").run(null);
        verifyNoInteractions(redis, vouchers, outbox);
    }
    @Test void forwardWarnsAboutHandoffAndOutboxBacklogsAndContinues() throws Exception {
        when(redis.hasKey(SeckillRedisKeyMigrationRunner.MARKER_KEY)).thenReturn(false);
        when(redis.opsForValue()).thenReturn(values);
        when(values.setIfAbsent(eq(SeckillRedisKeyMigrationRunner.LOCK_KEY), anyString(), any(Duration.class))).thenReturn(true);
        when(vouchers.list()).thenReturn(List.of(new SeckillVoucher().setVoucherId(42L)));
        ZSetOperations<String, String> zsets = mock(ZSetOperations.class);
        when(redis.opsForZSet()).thenReturn(zsets);
        when(zsets.zCard("seckill:order:handoff:{42}")).thenReturn(3L);
        when(outbox.countBacklog()).thenReturn(5L);
        SeckillRedisKeyMigrationRunner runner = spy(runner("forward"));
        doNothing().when(runner).migrateVouchers(anyList(), eq(SeckillRedisKeyMigrationRunner.Mode.FORWARD));
        Logger logger = (Logger) LoggerFactory.getLogger(SeckillRedisKeyMigrationRunner.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            runner.run(null);
            verify(runner).migrateVouchers(List.of(42L), SeckillRedisKeyMigrationRunner.Mode.FORWARD);
            verify(values).set(SeckillRedisKeyMigrationRunner.MARKER_KEY, "1");
            assertTrue(appender.list.stream().anyMatch(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("count=3")));
            assertTrue(appender.list.stream().anyMatch(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("count=5")));
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }
}
