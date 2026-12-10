package com.hmdp.kafka.outbox;

import com.hmdp.mapper.SeckillOrderOutboxMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;

@Service
public class SeckillOrderOutboxClaimService {
    private final SeckillOrderOutboxMapper mapper;

    public SeckillOrderOutboxClaimService(SeckillOrderOutboxMapper mapper) {
        this.mapper = mapper;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public List<SeckillOrderOutboxEvent> claim(int limit, String owner, LocalDateTime leaseUntil) {
        List<SeckillOrderOutboxEvent> events = mapper.lockDispatchable(limit);
        if (events == null || events.isEmpty()) {
            return java.util.Collections.emptyList();
        }
        List<Long> ids = events.stream().map(SeckillOrderOutboxEvent::getId)
                .collect(Collectors.toList());
        if (mapper.claimRelayBatch(ids, owner, leaseUntil) != events.size()) {
            throw new IllegalStateException("Failed to claim all locked outbox events");
        }
        return events;
    }
}
