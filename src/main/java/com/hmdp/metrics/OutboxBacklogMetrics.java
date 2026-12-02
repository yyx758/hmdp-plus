package com.hmdp.metrics;

import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 秒杀订单 Outbox 积压指标：
 * <ul>
 *   <li>{@code seckill_outbox_backlog{status="PENDING|SENT|MANUAL_REVIEW"}}：各状态未完成的消息数</li>
 *   <li>{@code seckill_outbox_oldest_age_seconds}：最早一条未完成消息已等待的秒数</li>
 * </ul>
 * 由定时任务刷新后缓存，Prometheus 抓取时只读内存值，不会因为抓取而查询数据库。
 * 多实例部署时每个实例上报的值相同，查询时应使用 max() 而不是 sum()。
 */
@Slf4j
@Component
public class OutboxBacklogMetrics {

    private static final String[] STATUSES = {
            SeckillOrderOutboxEvent.STATUS_PENDING,
            SeckillOrderOutboxEvent.STATUS_SENT,
            SeckillOrderOutboxEvent.STATUS_MANUAL_REVIEW
    };

    private final SeckillOrderOutboxMapper outboxMapper;
    private final Map<String, AtomicLong> backlog = new HashMap<>();
    private final AtomicLong oldestAgeSeconds = new AtomicLong();

    public OutboxBacklogMetrics(SeckillOrderOutboxMapper outboxMapper, MeterRegistry registry) {
        this.outboxMapper = outboxMapper;
        for (String status : STATUSES) {
            AtomicLong value = new AtomicLong();
            backlog.put(status, value);
            Gauge.builder("seckill.outbox.backlog", value, AtomicLong::get)
                    .description("秒杀订单 Outbox 未完成消息数")
                    .tag("status", status)
                    .register(registry);
        }
        Gauge.builder("seckill.outbox.oldest.age", oldestAgeSeconds, AtomicLong::get)
                .description("最早一条未完成 Outbox 消息的等待时长")
                .baseUnit("seconds")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${hmdp.metrics.outbox-refresh-ms:15000}")
    public void refresh() {
        try {
            Map<String, Long> counts = new HashMap<>();
            List<Map<String, Object>> rows = outboxMapper.countBacklogByStatus();
            for (Map<String, Object> row : rows) {
                counts.put(String.valueOf(row.get("status")), ((Number) row.get("cnt")).longValue());
            }
            backlog.forEach((status, value) -> value.set(counts.getOrDefault(status, 0L)));
            Long age = outboxMapper.oldestUnfinishedAgeSeconds();
            oldestAgeSeconds.set(age == null ? 0L : age);
        } catch (RuntimeException e) {
            // 刷新失败时保留上一次的值，避免指标抖动；数据库异常本身由连接池和接口指标反映。
            log.warn("刷新 Outbox 积压指标失败", e);
        }
    }
}
