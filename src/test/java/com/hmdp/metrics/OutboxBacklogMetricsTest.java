package com.hmdp.metrics;

import com.hmdp.mapper.SeckillOrderOutboxMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OutboxBacklogMetricsTest {
    @Test void failedIsNotRegisteredOrIncludedInBacklogGauges() {
        SeckillOrderOutboxMapper mapper = mock(SeckillOrderOutboxMapper.class);
        when(mapper.countBacklogByStatus()).thenReturn(List.of(
                Map.of("status", "PENDING", "cnt", 2), Map.of("status", "FAILED", "cnt", 5)));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxBacklogMetrics metrics = new OutboxBacklogMetrics(mapper, registry);
        metrics.refresh();
        assertEquals(2, registry.get("seckill.outbox.backlog").tag("status", "PENDING").gauge().value());
        assertNull(registry.find("seckill.outbox.backlog").tag("status", "FAILED").gauge());
        assertEquals(3, registry.find("seckill.outbox.backlog").gauges().size());
    }
}
