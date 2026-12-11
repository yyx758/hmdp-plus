package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

@Service
public class SeckillReconciliationSnapshotReader {
    private static final int OUTBOX_QUERY_BATCH_SIZE = 500;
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
    public Snapshot read(Long voucherId, Collection<Long> handoffOrderIds) {
        SeckillVoucher voucher = vouchers.selectById(voucherId);
        if (voucher == null || voucher.getStock() == null) {
            throw new IllegalStateException("Missing seckill voucher stock, voucherId=" + voucherId);
        }
        List<SeckillOrderOutboxEvent> unpersisted = outbox.findUnpersistedEvents(voucherId);
        List<Long> activeUsers = orders.findActiveUserIds(voucherId);
        List<Long> orderIds = new ArrayList<>(handoffOrderIds);
        Set<Long> handoffOrderIdsInOutbox = new LinkedHashSet<>();
        for (int start = 0; start < orderIds.size(); start += OUTBOX_QUERY_BATCH_SIZE) {
            handoffOrderIdsInOutbox.addAll(outbox.selectExistingOrderIds(
                    orderIds.subList(start, Math.min(start + OUTBOX_QUERY_BATCH_SIZE, orderIds.size()))));
        }
        return new Snapshot(voucher.getStock(), unpersisted, activeUsers, handoffOrderIdsInOutbox);
    }

    public record Snapshot(int stock, List<SeckillOrderOutboxEvent> unpersisted,
                           List<Long> activeUsers, Set<Long> handoffOrderIdsInOutbox) { }
}
