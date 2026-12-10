package com.hmdp.kafka;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.OrderIdentityConflictException;
import com.hmdp.kafka.message.SeckillOrderMessage;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.service.ISeckillTopBuyerService;
import com.hmdp.service.SeckillOrderConsumerService;
import com.hmdp.service.SeckillOrderReceiptService;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 秒杀订单落库消费者。
 *
 * <p>正常路径整批一个事务落库。整批失败时逐条重试以定位出错的那一条，抛出
 * {@link BatchListenerFailedException}：错误处理器提交它之前的 offset，只对这一条按异常类别
 * 处理——永久错误进 DLT，临时故障原地退避重试。同批的其他订单不会因此进入人工核对。</p>
 */
@Slf4j
@Component
public class SeckillOrderKafkaConsumer {

    private final SeckillOrderConsumerService consumerService;
    private final SeckillOrderOutboxMapper outboxMapper;
    private final ISeckillTopBuyerService topBuyerService;
    private final SeckillOrderReceiptService receiptService;
    private final SeckillDeadLetterInspector deadLetterInspector;

    public SeckillOrderKafkaConsumer(
            SeckillOrderConsumerService consumerService,
            SeckillOrderOutboxMapper outboxMapper,
            ISeckillTopBuyerService topBuyerService,
            SeckillOrderReceiptService receiptService,
            SeckillDeadLetterInspector deadLetterInspector) {
        this.consumerService = consumerService;
        this.outboxMapper = outboxMapper;
        this.topBuyerService = topBuyerService;
        this.receiptService = receiptService;
        this.deadLetterInspector = deadLetterInspector;
    }

    @KafkaListener(
            topics = "${hmdp.kafka.seckill-order.topic}",
            groupId = "${hmdp.kafka.seckill-order.consumer-group}",
            containerFactory = "seckillOrderKafkaListenerContainerFactory")
    public void onMessage(List<ConsumerRecord<String, SeckillOrderMessage>> records,
                          Acknowledgment acknowledgment) {
        int poison = firstUndeserializable(records);
        List<ConsumerRecord<String, SeckillOrderMessage>> head =
                poison >= 0 ? records.subList(0, poison) : records;
        List<VoucherOrder> created = persist(head);
        if (poison >= 0) {
            created.forEach(this::afterOrderCreated);
            DeserializationException cause =
                    SeckillDeadLetterInspector.deserializationException(records.get(poison));
            throw new BatchListenerFailedException(
                    "Undeserializable seckill order message", cause, poison);
        }
        acknowledgment.acknowledge();
        created.forEach(this::afterOrderCreated);
    }

    @KafkaListener(
            topics = "${hmdp.kafka.seckill-order.dlt-topic}",
            groupId = "${hmdp.kafka.seckill-order.dlt-consumer-group}",
            containerFactory = "seckillOrderDltListenerContainerFactory")
    public void onDeadLetter(ConsumerRecord<String, SeckillOrderMessage> record,
                             Acknowledgment acknowledgment) {
        SeckillOrderMessage message = record.value();
        if (message == null || message.getOrderId() == null) {
            deadLetterInspector.unrecoverable(record,
                    message == null ? "undeserializable" : "missing orderId");
        } else {
            recoverDeadLetter(message);
        }
        acknowledgment.acknowledge();
    }

    private List<VoucherOrder> persist(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
        if (records.isEmpty()) {
            return Collections.emptyList();
        }
        List<SeckillOrderMessage> messages = new ArrayList<>(records.size());
        for (ConsumerRecord<String, SeckillOrderMessage> record : records) {
            messages.add(record.value());
        }
        try {
            return consumerService.createOrders(messages);
        } catch (RuntimeException batchFailure) {
            log.warn("Seckill order batch failed, locating the failing record, size={}",
                    messages.size(), batchFailure);
            return persistOneByOne(messages);
        }
    }

    /** 每条一个独立事务；遇到第一条失败就停下，把已成功的订单做完后处理再上报下标。 */
    private List<VoucherOrder> persistOneByOne(List<SeckillOrderMessage> messages) {
        List<VoucherOrder> created = new ArrayList<>(messages.size());
        for (int index = 0; index < messages.size(); index++) {
            SeckillOrderMessage message = messages.get(index);
            try {
                created.add(consumerService.createOrder(message));
            } catch (RuntimeException e) {
                created.forEach(this::afterOrderCreated);
                throw new BatchListenerFailedException("Seckill order message failed, orderId="
                        + (message == null ? null : message.getOrderId()), e, index);
            }
        }
        return created;
    }

    private static int firstUndeserializable(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
        for (int index = 0; index < records.size(); index++) {
            ConsumerRecord<String, SeckillOrderMessage> record = records.get(index);
            if (record.value() == null
                    && SeckillDeadLetterInspector.deserializationException(record) != null) {
                return index;
            }
        }
        return -1;
    }

    private void recoverDeadLetter(SeckillOrderMessage message) {
        SeckillOrderOutboxEvent event = outboxMapper.findByOrderId(message.getOrderId());
        if (event == null) {
            throw new IllegalStateException(
                    "Outbox event for dead letter is missing, orderId=" + message.getOrderId());
        }
        if (!event.getUserId().equals(message.getUserId())
                || !event.getVoucherId().equals(message.getVoucherId())) {
            throw new OrderIdentityConflictException(message.getOrderId());
        }
        if (SeckillOrderOutboxEvent.STATUS_COMPLETED.equals(event.getStatus())) {
            return;
        }
        int parked = outboxMapper.markManualReview(message.getOrderId(),
                "Kafka consumption failed permanently; accepted order requires review");
        if (parked != 1) {
            throw new IllegalStateException(
                    "Could not park accepted order for review, orderId=" + message.getOrderId());
        }
        log.error("Accepted seckill order parked for manual review, orderId={}",
                message.getOrderId());
    }

    private void afterOrderCreated(VoucherOrder order) {
        try {
            receiptService.markSuccess(order);
        } catch (RuntimeException e) {
            log.error("Could not refresh accepted-order receipt after commit, orderId={}",
                    order.getId(), e);
        }
        try {
            topBuyerService.recordSuccessfulOrder(order);
        } catch (RuntimeException e) {
            log.error("Post-order marketing processing failed, orderId={}", order.getId(), e);
        }
    }
}
