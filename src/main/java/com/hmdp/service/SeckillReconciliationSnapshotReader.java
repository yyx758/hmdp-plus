package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class SeckillReconciliationSnapshotReader {
    private final SeckillVoucherMapper vouchers;
    private final SeckillOrderOutboxMapper outbox;
    private final VoucherOrderMapper orders;

    public SeckillReconciliationSnapshotReader(SeckillVoucherMapper vouchers,
            SeckillOrderOutboxMapper outbox, VoucherOrderMapper orders) {
        this.vouchers = vouchers;
        this.outbox = outbox;
        this.orders = orders;
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Snapshot read(Long voucherId) {
        SeckillVoucher voucher = vouchers.selectById(voucherId);
        if (voucher == null || voucher.getStock() == null) {
            throw new IllegalStateException("Missing seckill voucher stock, voucherId=" + voucherId);
        }
        return new Snapshot(voucher.getStock(), outbox.findUnpersistedEvents(voucherId),
                orders.findActiveUserIds(voucherId));
    }

    public record Snapshot(int stock, List<SeckillOrderOutboxEvent> unpersisted,
                           List<Long> activeUsers) { }
}
