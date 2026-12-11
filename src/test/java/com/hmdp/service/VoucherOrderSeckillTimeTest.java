package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.dto.SeckillOrderStatusDTO;
import com.hmdp.dto.SeckillVoucherCacheDTO;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.metrics.SeckillMetrics;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import com.hmdp.utils.UserHolder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.LocalDateTime;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

class VoucherOrderSeckillTimeTest {

    private VoucherOrderServiceImpl service;
    private StringRedisTemplate redisTemplate;
    private SeckillAcceptanceRedisExecutor acceptanceExecutor;
    private SeckillVoucherCacheDTO voucher;
    private ISeckillAccessTokenService accessTokenService;
    private SeckillOrderOutboxService outboxService;
    private SeckillOrderOutboxMapper outboxMapper;
    private VoucherOrderMapper voucherOrderMapper;
    private ValueOperations<String, String> valueOperations;
    private HashOperations<String, Object, Object> hashOperations;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        service = new VoucherOrderServiceImpl();
        redisTemplate = Mockito.mock(StringRedisTemplate.class);
        acceptanceExecutor = Mockito.mock(SeckillAcceptanceRedisExecutor.class);
        Mockito.when(acceptanceExecutor.getWaitReplicas()).thenReturn(1);
        valueOperations = Mockito.mock(ValueOperations.class);
        hashOperations = Mockito.mock(HashOperations.class);
        Mockito.when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        Mockito.when(redisTemplate.opsForHash()).thenReturn(hashOperations);
        accessTokenService = Mockito.mock(ISeckillAccessTokenService.class);
        outboxService = Mockito.mock(SeckillOrderOutboxService.class);
        outboxMapper = Mockito.mock(SeckillOrderOutboxMapper.class);
        voucherOrderMapper = Mockito.mock(VoucherOrderMapper.class);
        SeckillVoucherCacheService cacheService = Mockito.mock(SeckillVoucherCacheService.class);
        OrderIdGenerator orderIdGenerator = Mockito.mock(OrderIdGenerator.class);

        Mockito.when(orderIdGenerator.nextId()).thenReturn(1001L);
        Mockito.when(accessTokenService.isEnabled()).thenReturn(true);
        voucher = new SeckillVoucherCacheDTO()
                .setVoucherId(2L)
                .setStatus(1)
                .setBeginTime(LocalDateTime.now().minusHours(1))
                .setEndTime(LocalDateTime.now().plusHours(1));
        Mockito.when(cacheService.queryById(2L)).thenReturn(voucher);

        ReflectionTestUtils.setField(service, "stringRedisTemplate", redisTemplate);
        ReflectionTestUtils.setField(service, "orderIdGenerator", orderIdGenerator);
        ReflectionTestUtils.setField(service, "seckillVoucherCacheService", cacheService);
        ReflectionTestUtils.setField(service, "seckillAccessTokenService", accessTokenService);
        ReflectionTestUtils.setField(service, "outboxService", outboxService);
        ReflectionTestUtils.setField(service, "outboxMapper", outboxMapper);
        ReflectionTestUtils.setField(service, "baseMapper", voucherOrderMapper);
        ReflectionTestUtils.setField(service, "acceptanceRedisExecutor", acceptanceExecutor);
        meterRegistry = new SimpleMeterRegistry();
        ReflectionTestUtils.setField(service, "seckillMetrics", new SeckillMetrics(meterRegistry));

        UserDTO user = new UserDTO();
        user.setId(7L);
        UserHolder.saveUser(user);
    }

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    @Test
    void passesVoucherKeysAndTokenIntoAtomicLuaScript() {
        mockLuaResult(4L);

        Result result = service.seckillVoucher(2L, "access-token");

        assertFalse(result.getSuccess());
        Mockito.verify(acceptanceExecutor).execute(
                any(RedisScript.class), eq(java.util.Arrays.asList("seckill:{2}:stock", "seckill:{2}:buyers", "seckill:{2}:meta", "seckill:{2}:access:7", "seckill:{2}:handoff", "seckill:{2}:recovery", "seckill:{2}:accepted", "seckill:{2}:accepted:user", "seckill:{2}:accepted:audit")),
                eq("2"), eq("7"), eq("1001"), eq("access-token"), eq("1"));
    }

    @Test
    void returnsProcessingWithoutWaitingForOutboxAfterLuaSucceeds() {
        mockLuaResult(0L);

        Result result = service.seckillVoucher(2L, "access-token");

        assertTrue(result.getSuccess());
        SeckillOrderStatusDTO status = (SeckillOrderStatusDTO) result.getData();
        assertEquals(1001L, status.getOrderId());
        assertEquals("PROCESSING", status.getStatus());
        assertEquals("资格已锁定，订单处理中", status.getMessage());
        Mockito.verifyNoInteractions(outboxService);
        assertEquals(1.0, attempts("accepted"));
    }

    @Test
    void recordsLuaRejectionAndUnconfirmedResultsAsMetrics() {
        mockLuaResult(1L);
        service.seckillVoucher(2L, "access-token");
        mockLuaResult(2L);
        service.seckillVoucher(2L, "access-token");
        Mockito.when(acceptanceExecutor.execute(
                any(RedisScript.class), any(), anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenThrow(new RedisConnectionFailureException("connection reset"));
        service.seckillVoucher(2L, "access-token");

        assertEquals(1.0, attempts("sold_out"));
        assertEquals(1.0, attempts("duplicate"));
        assertEquals(1.0, attempts("unconfirmed"));
        assertEquals(0.0, attempts("accepted"));
    }

    private double attempts(String result) {
        Counter counter = meterRegistry.find("seckill.attempts").tag("result", result).counter();
        return counter == null ? 0.0 : counter.count();
    }

    @Test
    void redisHandoffModeDoesNotCallOutboxOnRequestThread() {
        mockLuaResult(0L);
        Mockito.when(outboxService.accept(1001L, 2L, 7L, false))
                .thenThrow(new IllegalStateException("database unavailable"));

        Result result = service.seckillVoucher(2L, "access-token");

        assertTrue(result.getSuccess());
        assertEquals(1001L, ((SeckillOrderStatusDTO) result.getData()).getOrderId());
        Mockito.verifyNoInteractions(outboxService);
    }

    @Test
    void returnsUnconfirmedWhenRedisDisconnectsDuringLuaExecution() {
        Mockito.when(acceptanceExecutor.execute(
                any(RedisScript.class), any(), anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenThrow(new RedisConnectionFailureException("redis down"));

        Result result = service.seckillVoucher(2L, "access-token");

        assertFalse(result.getSuccess());
        SeckillOrderStatusDTO status = (SeckillOrderStatusDTO) result.getData();
        assertEquals(1001L, status.getOrderId());
        assertEquals("UNKNOWN", status.getStatus());
        Mockito.verifyNoInteractions(outboxService);
    }

    @Test
    void missingLuaReplyIsUnconfirmedRatherThanRejected() {
        Result result = service.seckillVoucher(2L, "access-token");

        assertFalse(result.getSuccess());
        SeckillOrderStatusDTO status = (SeckillOrderStatusDTO) result.getData();
        assertEquals(1001L, status.getOrderId());
        assertEquals("UNKNOWN", status.getStatus());
    }

    @Test
    void returnsCompletedOrderFromMysql() {
        Mockito.when(voucherOrderMapper.selectById(1001L)).thenReturn(new VoucherOrder()
                .setId(1001L).setUserId(7L).setVoucherId(2L).setStatus(1));

        Result result = service.querySeckillOrderStatus(1001L);

        assertTrue(result.getSuccess());
        assertEquals("SUCCESS", ((SeckillOrderStatusDTO) result.getData()).getStatus());
    }

    @Test
    void derivesProcessingStatusFromOutboxWithoutRedisStatusCopy() {
        Mockito.when(outboxMapper.findByOrderId(1001L)).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false));

        Result result = service.querySeckillOrderStatus(1001L);

        assertTrue(result.getSuccess());
        assertEquals("PROCESSING", ((SeckillOrderStatusDTO) result.getData()).getStatus());
    }

    @Test
    void failedOutboxReturnsFailure() {
        Mockito.when(outboxMapper.findByOrderId(1001L)).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false).setStatus("FAILED"));
        SeckillOrderStatusDTO result = (SeckillOrderStatusDTO) service.querySeckillOrderStatus(1001L, 2L).getData();
        assertEquals("FAILED", result.getStatus());
        assertEquals("\u5e93\u5b58\u4e0d\u8db3\uff0c\u62a2\u5238\u5931\u8d25", result.getMessage());
    }

    @Test
    void mysqlFailureUsesFailedReceipt() {
        Mockito.when(voucherOrderMapper.selectById(1001L))
                .thenThrow(new DataAccessResourceFailureException("mysql down"));
        Mockito.when(hashOperations.get("seckill:{2}:accepted", "1001"))
                .thenReturn("7|2|123|FAILED|0");
        SeckillOrderStatusDTO result = (SeckillOrderStatusDTO) service.querySeckillOrderStatus(1001L, 2L).getData();
        assertEquals("FAILED", result.getStatus());
        assertEquals("\u5e93\u5b58\u4e0d\u8db3\uff0c\u62a2\u5238\u5931\u8d25", result.getMessage());
    }

    @Test
    void doesNotExposeAnotherUsersOutboxStatus() {
        Mockito.when(outboxMapper.findByOrderId(1001L)).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 8L, false));

        assertFalse(service.querySeckillOrderStatus(1001L).getSuccess());
    }

    @Test
    void derivesInternalProcessingStatusFromRedisAcceptanceBeforeOutboxExists() {
        Mockito.when(hashOperations.get("seckill:order:accepted", "1001"))
                .thenReturn("7|2");

        Result result = service.querySeckillOrderStatus(1001L, 2L);

        assertTrue(result.getSuccess());
        assertEquals("PROCESSING", ((SeckillOrderStatusDTO) result.getData()).getStatus());
    }

    @Test
    void doesNotExposeAnotherUsersRedisAcceptance() {
        Mockito.when(hashOperations.get("seckill:order:accepted", "1001"))
                .thenReturn("8|2");

        assertFalse(service.querySeckillOrderStatus(1001L, 2L).getSuccess());
    }

    @Test
    void mysqlFailureUsesRetainedAcceptanceReceipt() {
        Mockito.when(voucherOrderMapper.selectById(1001L))
                .thenThrow(new DataAccessResourceFailureException("mysql down"));
        Mockito.when(hashOperations.get("seckill:order:accepted", "1001"))
                .thenReturn("7|2|123456789|PROCESSING");

        Result result = service.querySeckillOrderStatus(1001L, 2L);

        assertTrue(result.getSuccess());
        assertEquals("PROCESSING", ((SeckillOrderStatusDTO) result.getData()).getStatus());
    }

    @Test
    void mysqlFailureUsesCommittedTerminalReceipt() {
        Mockito.when(voucherOrderMapper.selectById(1001L))
                .thenThrow(new DataAccessResourceFailureException("mysql down"));
        Mockito.when(hashOperations.get("seckill:order:accepted", "1001"))
                .thenReturn("7|2|123456789|SUCCESS");

        Result result = service.querySeckillOrderStatus(1001L, 2L);

        assertTrue(result.getSuccess());
        assertEquals("SUCCESS", ((SeckillOrderStatusDTO) result.getData()).getStatus());
    }

    @Test
    void bothStoresUnavailableReturnsUnknown() {
        Mockito.when(voucherOrderMapper.selectById(1001L))
                .thenThrow(new DataAccessResourceFailureException("mysql down"));
        Mockito.when(hashOperations.get("seckill:order:accepted", "1001"))
                .thenThrow(new RedisConnectionFailureException("redis down"));

        Result result = service.querySeckillOrderStatus(1001L, 2L);

        assertTrue(result.getSuccess());
        assertEquals("UNKNOWN", ((SeckillOrderStatusDTO) result.getData()).getStatus());
    }

    @Test
    void activeOrderLookupFallsBackToAcceptanceIndex() {
        Mockito.when(hashOperations.get("seckill:{2}:accepted:user", "7"))
                .thenReturn("1001");

        Result result = service.queryActiveOrderId(2L);

        assertTrue(result.getSuccess());
        assertEquals("1001", result.getData());
    }

    @Test
    void staleAcceptanceIndexDoesNotResurrectCancelledOrder() {
        Mockito.when(hashOperations.get("seckill:{2}:accepted:user", "7"))
                .thenReturn("1001");
        Mockito.when(voucherOrderMapper.selectById(1001L)).thenReturn(
                new VoucherOrder().setId(1001L).setUserId(7L)
                        .setVoucherId(2L).setStatus(4));

        Result result = service.queryActiveOrderId(2L);

        assertTrue(result.getSuccess());
        assertEquals(null, result.getData());
    }

    private void mockLuaResult(Long result) {
        Mockito.when(acceptanceExecutor.execute(any(RedisScript.class), any(),
                anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(new SeckillAcceptanceRedisExecutor.AcceptanceResult(result, 1));
    }

    @Test
    void insufficientReplicasReturnsUnknownAndCountsIt() {
        Mockito.when(acceptanceExecutor.execute(any(RedisScript.class), any(),
                anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(new SeckillAcceptanceRedisExecutor.AcceptanceResult(0L, 0));
        Result result = service.seckillVoucher(2L, "access-token");
        SeckillOrderStatusDTO status = (SeckillOrderStatusDTO) result.getData();
        assertEquals("UNKNOWN", status.getStatus());
        assertEquals(1001L, status.getOrderId());
        assertEquals(2L, status.getVoucherId());
        assertEquals(1.0, meterRegistry.get("seckill.accept.replica_unconfirmed").counter().count());
    }

    @Test
    void noReplicasWriteRejectionIsUnconfirmed() {
        Mockito.when(acceptanceExecutor.execute(any(RedisScript.class), any(),
                anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenThrow(new RedisConnectionFailureException("NOREPLICAS"));
        Result result = service.seckillVoucher(2L, "access-token");
        assertFalse(result.getSuccess());
        assertEquals("UNKNOWN", ((SeckillOrderStatusDTO) result.getData()).getStatus());
        assertEquals(1.0, attempts("unconfirmed"));
    }

    @Test
    void mysqlOutboxVoucherUsesSynchronousOutbox() {
        voucher.setAcceptanceMode("mysql-outbox");
        Mockito.when(redisTemplate.execute(any(RedisScript.class), any(),
                anyString(), anyString(), anyString(), anyString(), anyString())).thenReturn(0L);
        SeckillOrderOutboxEvent event = SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false);
        Mockito.when(outboxService.accept(1001L, 2L, 7L, false)).thenReturn(event);
        Result result = service.seckillVoucher(2L, "access-token");
        assertTrue(result.getSuccess());
        Mockito.verify(outboxService).completeHandoff(event);
        Mockito.verifyNoInteractions(acceptanceExecutor);
    }
    @Test
    void mysqlOutboxAcceptFailureReturnsUnconfirmed() {
        voucher.setAcceptanceMode("mysql-outbox");
        Mockito.when(redisTemplate.execute(any(RedisScript.class), any(),
                anyString(), anyString(), anyString(), anyString(), anyString())).thenReturn(0L);
        Mockito.when(outboxService.accept(1001L, 2L, 7L, false))
                .thenThrow(new IllegalStateException("database unavailable"));

        assertOutboxFailureIsUnconfirmed(service.seckillVoucher(2L, "access-token"));
        Mockito.verify(outboxService, Mockito.never()).completeHandoff(any());
    }

    @Test
    void mysqlOutboxHandoffCompletionFailureReturnsUnconfirmed() {
        voucher.setAcceptanceMode("mysql-outbox");
        Mockito.when(redisTemplate.execute(any(RedisScript.class), any(),
                anyString(), anyString(), anyString(), anyString(), anyString())).thenReturn(0L);
        SeckillOrderOutboxEvent event = SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false);
        Mockito.when(outboxService.accept(1001L, 2L, 7L, false)).thenReturn(event);
        Mockito.doThrow(new IllegalStateException("handoff completion failed"))
                .when(outboxService).completeHandoff(event);

        assertOutboxFailureIsUnconfirmed(service.seckillVoucher(2L, "access-token"));
    }

    private void assertOutboxFailureIsUnconfirmed(Result result) {
        assertTrue(result.getSuccess());
        SeckillOrderStatusDTO status = (SeckillOrderStatusDTO) result.getData();
        assertEquals(1001L, status.getOrderId());
        assertEquals(2L, status.getVoucherId());
        assertEquals("UNKNOWN", status.getStatus());
        assertEquals("结果确认中，请按订单号查询", status.getMessage());
        assertEquals(1.0, attempts("unconfirmed"));
        assertEquals(0.0, meterRegistry.get("seckill.accept.replica_unconfirmed").counter().count());
    }

    @Test
    void mysqlMissUsesVoucherScopedReceiptAndIncludesVoucherId() {
        Mockito.when(hashOperations.get("seckill:{2}:accepted", "1001"))
                .thenReturn("7|2|123|PROCESSING|1");
        Result result = service.querySeckillOrderStatus(1001L, 2L);
        assertTrue(result.getSuccess());
        assertEquals(2L, ((SeckillOrderStatusDTO) result.getData()).getVoucherId());
        Mockito.verify(hashOperations, Mockito.never()).get("seckill:order:accepted", "1001");
        Mockito.verify(outboxMapper).findByOrderId(1001L);
    }

    @Test
    void withoutVoucherIdDoesNotReadRedis() {
        Mockito.when(outboxMapper.findByOrderId(1001L))
                .thenReturn(SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false));
        assertTrue(service.querySeckillOrderStatus(1001L, null).getSuccess());
        Mockito.verifyNoInteractions(hashOperations);
    }
    @Test
    void completedMysqlOrderWinsOverStaleProcessingReceipt() {
        Mockito.when(voucherOrderMapper.selectById(1001L)).thenReturn(new VoucherOrder()
                .setId(1001L).setUserId(7L).setVoucherId(2L).setStatus(1));
        Mockito.when(hashOperations.get("seckill:{2}:accepted", "1001"))
                .thenReturn("7|2|123|PROCESSING|0");

        Result result = service.querySeckillOrderStatus(1001L, 2L);

        assertTrue(result.getSuccess());
        SeckillOrderStatusDTO status = (SeckillOrderStatusDTO) result.getData();
        assertEquals("SUCCESS", status.getStatus());
        assertEquals(2L, status.getVoucherId());
        Mockito.verifyNoInteractions(hashOperations, outboxMapper);
    }

    @Test
    void manualReviewOutboxWinsOverStaleProcessingReceipt() {
        Mockito.when(outboxMapper.findByOrderId(1001L)).thenReturn(
                SeckillOrderOutboxEvent.pending(1001L, 2L, 7L, false)
                        .setStatus(SeckillOrderOutboxEvent.STATUS_MANUAL_REVIEW));
        Mockito.when(hashOperations.get("seckill:{2}:accepted", "1001"))
                .thenReturn("7|2|123|PROCESSING|0");
        Result result = service.querySeckillOrderStatus(1001L, 2L);
        assertTrue(result.getSuccess());
        assertEquals("MANUAL_REVIEW", ((SeckillOrderStatusDTO) result.getData()).getStatus());
        Mockito.verifyNoInteractions(hashOperations);
    }

    @Test
    void mysqlOrderOwnedByAnotherUserDoesNotFallBackToRedis() {
        Mockito.when(voucherOrderMapper.selectById(1001L)).thenReturn(new VoucherOrder()
                .setId(1001L).setUserId(8L).setVoucherId(2L));
        assertFalse(service.querySeckillOrderStatus(1001L, 2L).getSuccess());
        Mockito.verifyNoInteractions(hashOperations, outboxMapper);
    }

    @Test
    void mysqlMissChecksVoucherReceiptThenLegacyReceipt() {
        Mockito.when(hashOperations.get("seckill:order:accepted", "1001"))
                .thenReturn("7|2|123|PROCESSING|0");

        Result result = service.querySeckillOrderStatus(1001L, 2L);

        assertTrue(result.getSuccess());
        assertEquals("PROCESSING", ((SeckillOrderStatusDTO) result.getData()).getStatus());
        org.mockito.InOrder order = Mockito.inOrder(voucherOrderMapper, outboxMapper, hashOperations);
        order.verify(voucherOrderMapper).selectById(1001L);
        order.verify(outboxMapper).findByOrderId(1001L);
        order.verify(hashOperations).get("seckill:{2}:accepted", "1001");
        order.verify(hashOperations).get("seckill:order:accepted", "1001");
    }

    @Test
    void mysqlMissWithoutVoucherIdDoesNotReadEitherReceipt() {
        Result result = service.querySeckillOrderStatus(1001L, null);
        assertFalse(result.getSuccess());
        assertEquals("订单处理结果不存在或尚未完成可靠受理", result.getErrorMsg());
        Mockito.verifyNoInteractions(hashOperations);
    }

    @Test
    void mysqlFailureWithoutVoucherIdReturnsUnknownWithoutRedis() {
        Mockito.when(voucherOrderMapper.selectById(1001L))
                .thenThrow(new DataAccessResourceFailureException("mysql down"));
        Result result = service.querySeckillOrderStatus(1001L, null);
        assertTrue(result.getSuccess());
        assertEquals("UNKNOWN", ((SeckillOrderStatusDTO) result.getData()).getStatus());
        Mockito.verifyNoInteractions(hashOperations);
    }

    @Test
    void mysqlAvailableAndRedisUnavailableStillPropagatesRedisFailure() {
        Mockito.when(hashOperations.get("seckill:{2}:accepted", "1001"))
                .thenThrow(new RedisConnectionFailureException("redis down"));
        org.junit.jupiter.api.Assertions.assertThrows(RedisConnectionFailureException.class,
                () -> service.querySeckillOrderStatus(1001L, 2L));
    }
}
