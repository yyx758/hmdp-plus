package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SeckillOrderFailureServiceTest {
    private final SeckillVoucherMapper vouchers = mock(SeckillVoucherMapper.class);
    private final VoucherOrderMapper orders = mock(VoucherOrderMapper.class);
    private final SeckillOrderOutboxMapper outbox = mock(SeckillOrderOutboxMapper.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final SeckillOrderFailureService service = new SeckillOrderFailureService(vouchers, orders, outbox, registry);
    private final SeckillOrderMessage message = new SeckillOrderMessage("1", 1L, 1L, 2L, 3L, false, 0L);

    @Test void counterRegisteredAndOnlyNewFailuresCounted() {
        assertEquals(0, registry.get("seckill.order.failed").tag("reason", "insufficient_stock").counter().count());
        when(vouchers.selectById(2L)).thenReturn(new SeckillVoucher().setStock(0));
        assertEquals(0, service.readStock(2L));
        when(outbox.markInsufficientStock(1L)).thenReturn(1, 0);
        when(outbox.findByOrderId(1L)).thenReturn(SeckillOrderOutboxEvent.pending(1L, 2L, 3L, false).setStatus("FAILED"));
        assertNull(service.failForInsufficientStock(message, 0));
        assertNull(service.failForInsufficientStock(message, 0));
        assertEquals(1, registry.get("seckill.order.failed").tag("reason", "insufficient_stock").counter().count());
    }
    @Test void existingOrderIsReturnedWithoutFailure() {
        VoucherOrder order = new VoucherOrder().setId(1L);
        when(orders.selectById(1L)).thenReturn(order);
        assertSame(order, service.failForInsufficientStock(message, 0));
        verifyNoInteractions(outbox);
    }
    @Test void completedAndManualReviewAreIllegal() {
        for (String status : new String[]{"COMPLETED", "MANUAL_REVIEW"}) {
            when(outbox.findByOrderId(1L)).thenReturn(SeckillOrderOutboxEvent.pending(1L, 2L, 3L, false).setStatus(status));
            assertThrows(IllegalStateException.class, () -> service.failForInsufficientStock(message, 0));
        }
    }
}
