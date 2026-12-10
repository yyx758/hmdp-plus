package com.hmdp.kafka;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class SeckillOrderConsumerLagMonitor {
    private final AdminClient adminClient;
    private final String topic;
    private final String group;
    private final long refreshMs;
    private volatile Snapshot snapshot;

    @Autowired
    public SeckillOrderConsumerLagMonitor(KafkaAdmin kafkaAdmin,
            @Value("${hmdp.kafka.seckill-order.topic}") String topic,
            @Value("${hmdp.kafka.seckill-order.consumer-group}") String group,
            @Value("${hmdp.kafka.seckill-order.outbox.lag-refresh-ms:10000}") long refreshMs) {
        this(AdminClient.create(kafkaAdmin.getConfigurationProperties()), topic, group, refreshMs);
    }

    SeckillOrderConsumerLagMonitor(AdminClient adminClient, String topic, String group, long refreshMs) {
        this.adminClient = adminClient;
        this.topic = topic;
        this.group = group;
        this.refreshMs = refreshMs;
    }

    @Scheduled(fixedDelayString = "${hmdp.kafka.seckill-order.outbox.lag-refresh-ms:10000}")
    public void refresh() {
        try {
            long timeout = Math.max(1, refreshMs);
            var description = adminClient.describeTopics(Collections.singleton(topic))
                    .allTopicNames().get(timeout, TimeUnit.MILLISECONDS).get(topic);
            Map<TopicPartition, OffsetSpec> requests = new HashMap<>();
            description.partitions().forEach(partition -> requests.put(
                    new TopicPartition(topic, partition.partition()), OffsetSpec.latest()));
            var endOffsets = adminClient.listOffsets(requests).all().get(timeout, TimeUnit.MILLISECONDS);
            Map<TopicPartition, OffsetAndMetadata> commits = adminClient.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(timeout, TimeUnit.MILLISECONDS);
            long lag = 0;
            for (var entry : endOffsets.entrySet()) {
                OffsetAndMetadata committed = commits.get(entry.getKey());
                lag += entry.getValue().offset() - (committed == null ? 0 : committed.offset());
            }
            snapshot = new Snapshot(lag, System.nanoTime());
        } catch (Exception e) {
            snapshot = null;
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("查询秒杀订单消费积压失败", e);
        }
    }

    public OptionalLong currentLag() {
        Snapshot current = snapshot;
        if (current == null || System.nanoTime() - current.timestampNanos
                > TimeUnit.MILLISECONDS.toNanos(refreshMs) * 3) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(current.lag);
    }

    @PreDestroy
    public void close() {
        adminClient.close();
    }

    private record Snapshot(long lag, long timestampNanos) { }
}
