package com.hmdp.kafka;

import com.hmdp.kafka.message.SeckillOrderMessage;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import static org.mockito.Mockito.*;

class SeckillOrderKafkaProducerTest {
    @Test
    void usesOrderIdAsKey() {
        KafkaTemplate<String, SeckillOrderMessage> template = mock(KafkaTemplate.class);
        SeckillOrderMessage message = new SeckillOrderMessage("event", 1L, 123L, 456L, 7L, false, 0);
        new SeckillOrderKafkaProducer(template, "orders").send(message);
        verify(template).send("orders", "123", message);
    }
}
