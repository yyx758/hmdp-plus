package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
public class SeckillOrderFailureService {
    private final SeckillVoucherMapper voucherMapper;
    private final VoucherOrderMapper orderMapper;
    private final SeckillOrderOutboxMapper outboxMapper;
    private final Counter failedCounter;

    public SeckillOrderFailureService(SeckillVoucherMapper voucherMapper, VoucherOrderMapper orderMapper,
                                      SeckillOrderOutboxMapper outboxMapper, MeterRegistry registry) {
        this.voucherMapper = voucherMapper;
        this.orderMapper = orderMapper;
        this.outboxMapper = outboxMapper;
        this.failedCounter = registry.counter("seckill.order.failed", "reason", "insufficient_stock");
    }

    @Transactional(readOnly = true, propagation = Propagation.REQUIRES_NEW)
    public Integer readStock(Long voucherId) {
        SeckillVoucher voucher = voucherMapper.selectById(voucherId);
        return voucher == null ? null : voucher.getStock();
    }

    /** Returns an existing order, or null when the outbox is failed. */
    @Transactional(rollbackFor = Exception.class, propagation = Propagation.REQUIRES_NEW)
    public VoucherOrder failForInsufficientStock(SeckillOrderMessage message, int stock) {
        VoucherOrder order = orderMapper.selectById(message.getOrderId());
        if (order != null) {
            return order;
        }
        if (outboxMapper.markInsufficientStock(message.getOrderId()) == 0) {
            SeckillOrderOutboxEvent event = outboxMapper.findByOrderId(message.getOrderId());
            if (event == null || !SeckillOrderOutboxEvent.STATUS_FAILED.equals(event.getStatus())) {
                throw new OutboxStateException("Cannot fail outbox orderId=" + message.getOrderId());
            }
            return null;
        }
        failedCounter.increment();
        log.warn("Seckill order failed for insufficient stock, orderId={}, userId={}, voucherId={}, mysqlStock={}",
                message.getOrderId(), message.getUserId(), message.getVoucherId(), stock);
        return null;
    }
    /** Terminal outbox state conflicts are permanent Kafka failures. */
    public static class OutboxStateException extends IllegalStateException {
        public OutboxStateException(String message) { super(message); }
    }
}
