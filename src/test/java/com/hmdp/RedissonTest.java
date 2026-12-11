package com.hmdp;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import com.hmdp.kafka.outbox.SeckillOrderOutboxRelay;
import com.hmdp.kafka.outbox.SeckillOrderHandoffRelay;
import com.hmdp.kafka.outbox.ShopCacheInvalidationOutboxRelay;
import com.hmdp.kafka.outbox.SeckillVoucherLocalCacheInvalidationOutboxRelay;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;

import jakarta.annotation.Resource;
import java.util.concurrent.TimeUnit;

@Slf4j
@SpringBootTest(properties = {"hmdp.kafka.listeners.auto-startup=false", "hmdp.seckill.failover.auto-reconcile=false"})
@MockitoBean(types = {SeckillOrderOutboxRelay.class, SeckillOrderHandoffRelay.class, ShopCacheInvalidationOutboxRelay.class, SeckillVoucherLocalCacheInvalidationOutboxRelay.class})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RedissonTest {

    @Resource
    private RedissonClient redissonClient;

    private RLock lock;

    @BeforeEach
    void setUp() {
        lock = redissonClient.getLock("order");
    }

    @Test
    void method1() throws InterruptedException {
        // 尝试获取锁
        boolean isLock = lock.tryLock(1L, TimeUnit.SECONDS);
        if (!isLock) {
            log.error("获取锁失败 .... 1");
            return;
        }
        try {
            log.info("获取锁成功 .... 1");
            method2();
            log.info("开始执行业务 ... 1");
        } finally {
            log.warn("准备释放锁 .... 1");
            lock.unlock();
        }
    }
    void method2() {
        // 尝试获取锁
        boolean isLock = lock.tryLock();
        if (!isLock) {
            log.error("获取锁失败 .... 2");
            return;
        }
        try {
            log.info("获取锁成功 .... 2");
            log.info("开始执行业务 ... 2");
        } finally {
            log.warn("准备释放锁 .... 2");
            lock.unlock();
        }
    }
}
