package com.hmdp.kafka;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.OrderIdConflictException;
import com.hmdp.exception.OrderIdentityConflictException;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.metrics.SeckillConsumerMetrics;
import com.hmdp.service.ISeckillTopBuyerService;
import com.hmdp.service.SeckillOrderConsumerService;
import com.hmdp.service.SeckillOrderReceiptService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SeckillOrderKafkaConsumerTest {

    private SeckillOrderConsumerService consumerService;
    private SeckillOrderOutboxMapper outboxMapper;
    private SeckillOrderReceiptService receiptService;
    private SimpleMeterRegistry registry;
    private SeckillOrderKafkaConsumer consumer;
    private Acknowledgment acknowledgment;
    private com.hmdp.service.SeckillOrderFailureService failureService;

    @BeforeEach
    void setUp() {
        consumerService = Mockito.mock(SeckillOrderConsumerService.class);
        outboxMapper = Mockito.mock(SeckillOrderOutboxMapper.class);
        receiptService = Mockito.mock(SeckillOrderReceiptService.class);
        registry = new SimpleMeterRegistry();
        failureService = Mockito.mock(com.hmdp.service.SeckillOrderFailureService.class);
        consumer = new SeckillOrderKafkaConsumer(consumerService, outboxMapper,
                Mockito.mock(ISeckillTopBuyerService.class), receiptService,
                new SeckillDeadLetterInspector(new SeckillConsumerMetrics(registry)),
                failureService);
        acknowledgment = Mockito.mock(Acknowledgment.class);
    }

    @Test
    void stockMismatchFailsOnlyThatMessageAndAcknowledgesLaterOrders() {
        SeckillOrderMessage first = message(1001L), second = message(1002L);
        Mockito.when(consumerService.createOrders(Mockito.anyList())).thenThrow(new IllegalStateException());
        Mockito.when(consumerService.createOrder(first)).thenThrow(new RuntimeException(
                new com.hmdp.exception.DatabaseStockMismatchException(first.getVoucherId(), 1)));
        Mockito.when(consumerService.createOrder(second)).thenReturn(order(1002L));
        Mockito.when(failureService.readStock(first.getVoucherId())).thenReturn(0);
        consumer.onMessage(Arrays.asList(record(0, first), record(1, second)), acknowledgment);
        InOrder calls = Mockito.inOrder(failureService, consumerService, acknowledgment, receiptService);
        calls.verify(failureService).failForInsufficientStock(first, 0);
        calls.verify(consumerService).createOrder(second);
        calls.verify(acknowledgment).acknowledge();
        calls.verify(receiptService).markSuccess(order(1002L));
        calls.verify(receiptService).markFailed(order(1001L));
    }

    @Test
    void missingVoucherKeepsOriginalFailureAndIndex() {
        SeckillOrderMessage first = message(1001L), second = message(1002L);
        Mockito.when(consumerService.createOrders(Mockito.anyList())).thenThrow(new IllegalStateException());
        Mockito.when(consumerService.createOrder(first)).thenReturn(order(1001L));
        Mockito.when(consumerService.createOrder(second)).thenThrow(
                new com.hmdp.exception.DatabaseStockMismatchException(second.getVoucherId(), 1));
        Mockito.when(failureService.readStock(second.getVoucherId())).thenReturn(null);
        BatchListenerFailedException e = assertThrows(BatchListenerFailedException.class,
                () -> consumer.onMessage(Arrays.asList(record(0, first), record(1, second)), acknowledgment));
        assertEquals(1, e.getIndex());
        assertInstanceOf(com.hmdp.exception.DatabaseStockMismatchException.class, e.getCause());
        Mockito.verify(failureService, Mockito.never()).failForInsufficientStock(Mockito.any(), Mockito.anyInt());
        Mockito.verifyNoInteractions(acknowledgment);
    }

    @Test
    void acknowledgesOnlyAfterOrderTransactionReturns() {
        VoucherOrder order = order(1001L);
        Mockito.when(consumerService.createOrders(Mockito.anyList()))
                .thenReturn(Collections.singletonList(order));

        consumer.onMessage(Collections.singletonList(record(0, message(1001L))), acknowledgment);

        InOrder calls = Mockito.inOrder(consumerService, acknowledgment, receiptService);
        calls.verify(consumerService).createOrders(Mockito.anyList());
        calls.verify(acknowledgment).acknowledge();
        calls.verify(receiptService).markSuccess(order);
    }

    @Test
    void batchFailureLocatesFailingRecordAndKeepsEarlierOrders() {
        Mockito.when(consumerService.createOrders(Mockito.anyList()))
                .thenThrow(new OrderIdConflictException(1002L, 999L));
        Mockito.when(consumerService.createOrder(Mockito.any())).thenAnswer(invocation -> {
            SeckillOrderMessage message = invocation.getArgument(0);
            if (message.getOrderId() == 1002L) {
                throw new OrderIdConflictException(1002L, 999L);
            }
            return order(message.getOrderId());
        });

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> consumer.onMessage(Arrays.asList(
                        record(0, message(1001L)), record(1, message(1002L)),
                        record(2, message(1003L))), acknowledgment));

        assertEquals(1, failure.getIndex());
        assertInstanceOf(OrderIdConflictException.class, failure.getCause());
        Mockito.verify(consumerService, Mockito.never()).createOrder(message(1003L));
        Mockito.verify(receiptService).markSuccess(order(1001L));
        Mockito.verifyNoInteractions(acknowledgment);
    }

    @Test
    void transientFailureOfFirstRecordReportsIndexZero() {
        Mockito.when(consumerService.createOrders(Mockito.anyList()))
                .thenThrow(new IllegalStateException("database unavailable"));
        Mockito.when(consumerService.createOrder(Mockito.any()))
                .thenThrow(new IllegalStateException("database unavailable"));

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> consumer.onMessage(Collections.singletonList(record(0, message(1001L))),
                        acknowledgment));

        assertEquals(0, failure.getIndex());
        Mockito.verifyNoInteractions(acknowledgment, receiptService);
    }

    @Test
    void poisonRecordIsReportedAfterPersistingRecordsBeforeIt() {
        VoucherOrder order = order(1001L);
        Mockito.when(consumerService.createOrders(Mockito.anyList()))
                .thenReturn(Collections.singletonList(order));
        ConsumerRecord<String, SeckillOrderMessage> poison = poison(1, "not-json");

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> consumer.onMessage(Arrays.asList(
                        record(0, message(1001L)), poison, record(2, message(1003L))),
                        acknowledgment));

        assertEquals(1, failure.getIndex());
        assertInstanceOf(DeserializationException.class, failure.getCause());
        Mockito.verify(consumerService).createOrders(
                Collections.singletonList(message(1001L)));
        Mockito.verify(receiptService).markSuccess(order);
        Mockito.verifyNoInteractions(acknowledgment);
    }

    @Test
    void deadLetterParksThenAcknowledges() {
        Mockito.when(outboxMapper.findByOrderId(1001L)).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false));
        Mockito.when(outboxMapper.markManualReview(Mockito.eq(1001L), Mockito.anyString()))
                .thenReturn(1);

        consumer.onDeadLetter(record(0, message(1001L)), acknowledgment);

        InOrder calls = Mockito.inOrder(outboxMapper, acknowledgment);
        calls.verify(outboxMapper).markManualReview(Mockito.eq(1001L), Mockito.anyString());
        calls.verify(acknowledgment).acknowledge();
    }

    @Test
    void failedDeadLetterParkingDoesNotAck() {
        Mockito.when(outboxMapper.findByOrderId(1001L)).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false));

        assertThrows(IllegalStateException.class,
                () -> consumer.onDeadLetter(record(0, message(1001L)), acknowledgment));

        Mockito.verifyNoInteractions(acknowledgment);
    }

    @Test
    void deadLetterIdentityConflictIsRetriedInPlace() {
        Mockito.when(outboxMapper.findByOrderId(1001L)).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 8L, false));

        assertThrows(OrderIdentityConflictException.class,
                () -> consumer.onDeadLetter(record(0, message(1001L)), acknowledgment));

        Mockito.verifyNoInteractions(acknowledgment);
    }

    @Test
    void unreadableDeadLetterIsCountedAndAcknowledged() {
        consumer.onDeadLetter(poison(0, "not-json"), acknowledgment);

        Mockito.verify(acknowledgment).acknowledge();
        Mockito.verifyNoInteractions(outboxMapper);
        assertEquals(1.0, registry.counter("seckill.dlt.unrecoverable").count());
    }

    private static SeckillOrderMessage message(long orderId) {
        return new SeckillOrderMessage(String.valueOf(orderId), 1L, orderId, 2L, 7L, false, 0L);
    }

    private static VoucherOrder order(long orderId) {
        return new VoucherOrder().setId(orderId).setUserId(7L).setVoucherId(2L);
    }

    private static ConsumerRecord<String, SeckillOrderMessage> record(
            long offset, SeckillOrderMessage message) {
        return new ConsumerRecord<>("seckill", 0, offset, "2", message);
    }

    /** 模拟 ErrorHandlingDeserializer 解析失败后的记录：value 为 null，异常放在消息头里。 */
    private static ConsumerRecord<String, SeckillOrderMessage> poison(long offset, String raw) {
        ConsumerRecord<String, SeckillOrderMessage> record =
                new ConsumerRecord<>("seckill", 0, offset, "2", null);
        SerializationUtils.deserializationException(record.headers(),
                raw.getBytes(StandardCharsets.UTF_8), new IllegalArgumentException("not json"), false);
        return record;
    }
}
