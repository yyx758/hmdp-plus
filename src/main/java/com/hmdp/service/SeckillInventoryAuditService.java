package com.hmdp.service;

import com.hmdp.utils.SeckillKeys;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.mapper.VoucherOrderMapper;
import lombok.extern.slf4j.Slf4j;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Gauge;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.HashSet;
import java.util.Set;

/** Read-only stock audit. Redis reservations are never overwritten from MySQL. */
@Slf4j
@Service
public class SeckillInventoryAuditService {

    private final ISeckillVoucherService voucherService;
    private final VoucherOrderMapper orderMapper;
    private final StringRedisTemplate redisTemplate;
    private final MeterRegistry meterRegistry;
    private final ConcurrentHashMap<Long, AtomicInteger> deferrals = new ConcurrentHashMap<>();
    private static final int MAX_DIFFERENCES_LOGGED = 20;

    public SeckillInventoryAuditService(ISeckillVoucherService voucherService,
                                        VoucherOrderMapper orderMapper,
                                        StringRedisTemplate redisTemplate, MeterRegistry meterRegistry) {
        this.voucherService = voucherService;
        this.orderMapper = orderMapper;
        this.redisTemplate = redisTemplate;
        this.meterRegistry = meterRegistry;
    }

    @Scheduled(cron = "${hmdp.seckill.audit.inventory-cron:0 0 2,8,14,20 * * ?}",
            zone = "${hmdp.seckill.audit.zone:Asia/Shanghai}")
    public void auditAll() {
        try {
            List<SeckillVoucher> vouchers = voucherService.list();
            if (vouchers == null) {
                return;
            }
            for (SeckillVoucher voucher : vouchers) {
                if (voucher.getVoucherId() != null) {
                    auditVoucher(voucher.getVoucherId());
                }
            }
        } catch (RuntimeException e) {
            log.error("Read-only seckill inventory audit failed", e);
        }
    }

    void auditVoucher(Long voucherId) {
        try {
            Long handoffs = redisTemplate.opsForZSet().zCard(SeckillKeys.handoff(voucherId));
            Long unresolvedReceipts = redisTemplate.opsForZSet().zCard(SeckillKeys.acceptedAudit(voucherId));
            if ((handoffs != null && handoffs > 0) || (unresolvedReceipts != null && unresolvedReceipts > 0)) {
                int count = deferredCounter(voucherId).incrementAndGet();
                if (count >= 3) {
                    log.error("Seckill inventory audit deferred {} consecutive times, voucherId={}, handoff={}, unresolvedReceipts={}",
                            count, voucherId, handoffs, unresolvedReceipts);
                } else {
                    log.info("Seckill inventory audit deferred, voucherId={}, handoff={}, unresolvedReceipts={}",
                            voucherId, handoffs, unresolvedReceipts);
                }
                return;
            }
            SeckillVoucher current = voucherService.getById(voucherId);
            if (current == null || current.getStock() == null) {
                return;
            }
            String redisValue = redisTemplate.opsForValue().get(SeckillKeys.stock(voucherId));
            if (redisValue == null) {
                log.error("Seckill Redis stock key missing; manual recovery required, voucherId={}",
                        voucherId);
                return;
            }
            long redisStock = Long.parseLong(redisValue);
            if (redisStock != current.getStock()) {
                log.error("Unexplained seckill stock difference; no automatic repair, voucherId={}, "
                                + "redisStock={}, mysqlStock={}",
                        voucherId, redisStock, current.getStock());
            }
            long mysqlCount = orderMapper.countActiveOrders(voucherId);
            Long redisCount = redisTemplate.opsForSet().size(SeckillKeys.buyers(voucherId));
            if (redisCount == null) throw new IllegalStateException("Redis buyers count unavailable");
            if (redisCount != mysqlCount) {
                List<Long> activeUsers = orderMapper.findActiveUserIds(voucherId);
                Set<String> missing = new HashSet<>();
                if (activeUsers != null) {
                    for (Long userId : activeUsers) missing.add(String.valueOf(userId));
                }
                Set<String> expected = new HashSet<>(missing);
                Set<String> extra = new HashSet<>();
                try (Cursor<String> cursor = redisTemplate.opsForSet().scan(SeckillKeys.buyers(voucherId),
                        ScanOptions.scanOptions().count(500).build())) {
                    while (cursor.hasNext()) {
                        String user = cursor.next();
                        missing.remove(user);
                        if (!expected.contains(user) && extra.size() < MAX_DIFFERENCES_LOGGED) extra.add(user);
                    }
                }
                log.error("Unexplained seckill purchase-set difference; voucherId={}, redisUsers={}, mysqlOrders={}, missing={}, extra={}",
                        voucherId, redisCount, mysqlCount,
                        missing.stream().limit(MAX_DIFFERENCES_LOGGED).collect(Collectors.toList()), extra);
            }
            AtomicInteger count = deferrals.get(voucherId);
            if (count != null) count.set(0);
        } catch (RuntimeException e) {
            log.error("Could not audit seckill voucher inventory, voucherId={}", voucherId, e);
        }
    }
    private AtomicInteger deferredCounter(Long voucherId) {
        return deferrals.computeIfAbsent(voucherId, id -> {
            AtomicInteger count = new AtomicInteger();
            Gauge.builder("seckill.audit.deferred", count, AtomicInteger::get)
                    .tag("voucherId", id.toString()).register(meterRegistry);
            return count;
        });
    }

}
