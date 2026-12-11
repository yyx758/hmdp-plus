package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SeckillReconciliationSnapshotReaderTest {
    private final SeckillVoucherMapper vouchers = Mockito.mock(SeckillVoucherMapper.class);
    private final SeckillOrderOutboxMapper outbox = Mockito.mock(SeckillOrderOutboxMapper.class);
    private final VoucherOrderMapper orders = Mockito.mock(VoucherOrderMapper.class);
    private final SeckillReconciliationSnapshotReader reader =
            new SeckillReconciliationSnapshotReader(vouchers, outbox, orders);

    @BeforeEach
    void setUp() {
        Mockito.when(vouchers.selectById(2L)).thenReturn(new SeckillVoucher().setVoucherId(2L).setStock(10));
    }

    @Test
    void queriesHandoffOrderIdsInBatches() {
        List<Long> orderIds = LongStream.range(1, 1202).boxed().collect(Collectors.toList());
        Mockito.when(outbox.selectExistingOrderIds(Mockito.anyList())).thenAnswer(invocation -> {
            List<Long> batch = invocation.getArgument(0);
            return Collections.singletonList(batch.get(0));
        });

        SeckillReconciliationSnapshotReader.Snapshot snapshot = reader.read(2L, orderIds);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<Long>> batches = ArgumentCaptor.forClass(List.class);
        Mockito.verify(outbox, Mockito.times(3)).selectExistingOrderIds(batches.capture());
        assertEquals(List.of(500, 500, 201), batches.getAllValues().stream()
                .map(List::size).collect(Collectors.toList()));
        assertEquals(orderIds, batches.getAllValues().stream().flatMap(List::stream).collect(Collectors.toList()));
        assertEquals(Set.of(1L, 501L, 1001L), snapshot.handoffOrderIdsInOutbox());
    }

    @Test
    void emptyHandoffDoesNotQueryOutboxMembership() {
        SeckillReconciliationSnapshotReader.Snapshot snapshot = reader.read(2L, Collections.emptyList());

        Mockito.verify(outbox, Mockito.never()).selectExistingOrderIds(Mockito.anyList());
        assertEquals(Collections.emptySet(), snapshot.handoffOrderIdsInOutbox());
    }
}
