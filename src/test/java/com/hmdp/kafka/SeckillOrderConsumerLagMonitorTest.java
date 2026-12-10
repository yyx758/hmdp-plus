package com.hmdp.kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SeckillOrderConsumerLagMonitorTest {
    @Test
    void sumsAllTopicPartitionsIncludingUncommittedOnes() {
        AdminClient admin = mock(AdminClient.class);
        DescribeTopicsResult description = mock(DescribeTopicsResult.class);
        ListOffsetsResult offsets = mock(ListOffsetsResult.class);
        ListConsumerGroupOffsetsResult commits = mock(ListConsumerGroupOffsetsResult.class);
        TopicPartition p0 = new TopicPartition("orders", 0);
        TopicPartition p1 = new TopicPartition("orders", 1);
        TopicPartition other = new TopicPartition("other", 0);
        var end0 = mock(ListOffsetsResult.ListOffsetsResultInfo.class);
        var end1 = mock(ListOffsetsResult.ListOffsetsResultInfo.class);
        when(end0.offset()).thenReturn(100L);
        when(end1.offset()).thenReturn(50L);
        when(admin.describeTopics(anyCollection())).thenReturn(description);
        when(description.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of("orders",
                new TopicDescription("orders", false, List.of(
                        new TopicPartitionInfo(0, null, List.of(), List.of()),
                        new TopicPartitionInfo(1, null, List.of(), List.of()))))));
        when(admin.listOffsets(anyMap())).thenReturn(offsets);
        when(offsets.all()).thenReturn(KafkaFuture.completedFuture(Map.of(p0, end0, p1, end1)));
        when(admin.listConsumerGroupOffsets("group")).thenReturn(commits);
        when(commits.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(
                Map.of(p0, new OffsetAndMetadata(80), other, new OffsetAndMetadata(1000))));
        SeckillOrderConsumerLagMonitor monitor = new SeckillOrderConsumerLagMonitor(admin, "orders", "group", 10000);
        assertEquals(OptionalLong.empty(), monitor.currentLag());
        monitor.refresh();
        assertEquals(OptionalLong.of(70), monitor.currentLag());
        KafkaFuture<Map<String, TopicDescription>> failed = mock(KafkaFuture.class);
        try {
            when(failed.get(anyLong(), any())).thenThrow(new java.util.concurrent.ExecutionException(
                    new IllegalStateException("broker unavailable")));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        when(description.allTopicNames()).thenReturn(failed);
        monitor.refresh();
        assertTrue(monitor.currentLag().isEmpty(), "a failed refresh must discard the old value");
        monitor.close();
        verify(admin).close();
    }

    @Test
    void queryFailureMakesLagUnknown() {
        AdminClient admin = mock(AdminClient.class);
        when(admin.describeTopics(anyCollection())).thenThrow(new RuntimeException("unavailable"));
        SeckillOrderConsumerLagMonitor monitor = new SeckillOrderConsumerLagMonitor(admin, "orders", "group", 10000);
        monitor.refresh();
        assertTrue(monitor.currentLag().isEmpty());
    }
}
