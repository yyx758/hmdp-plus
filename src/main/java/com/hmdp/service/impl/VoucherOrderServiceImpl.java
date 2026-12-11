package com.hmdp.service.impl;

import com.hmdp.utils.SeckillKeys;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.metrics.SeckillMetrics;
import com.hmdp.dto.SeckillOrderStatusDTO;
import com.hmdp.dto.SeckillVoucherCacheDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.enums.SeckillOrderStatus;
import com.hmdp.exception.BusinessException;
import com.hmdp.kafka.outbox.SeckillOrderOutboxEvent;
import com.hmdp.mapper.SeckillOrderOutboxMapper;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillAccessTokenService;
import com.hmdp.service.ISeckillSubscriptionService;
import com.hmdp.service.ISeckillTopBuyerService;
import com.hmdp.service.IUserNotificationService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.SeckillOrderHandoffService;
import com.hmdp.service.SeckillAcceptanceRedisExecutor;
import com.hmdp.service.SeckillOrderOutboxService;
import com.hmdp.service.SeckillOrderReceiptService;
import com.hmdp.service.SeckillVoucherCacheService;
import com.hmdp.service.OrderIdGenerator;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.StreamUtils;

import jakarta.annotation.Resource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

@Slf4j
@Service
public class VoucherOrderServiceImpl
        extends ServiceImpl<VoucherOrderMapper, VoucherOrder>
        implements IVoucherOrderService {

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = loadScript("seckill.lua");
    private static final DefaultRedisScript<Long> CANCEL_SCRIPT =
            loadScript("lua/seckill_cancel.lua");
    private static final DefaultRedisScript<Long> CANCEL_ROLLBACK_SCRIPT =
            loadScript("lua/seckill_cancel_rollback.lua");

    @Resource
    private OrderIdGenerator orderIdGenerator;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private SeckillVoucherCacheService seckillVoucherCacheService;
    @Resource
    private ISeckillAccessTokenService seckillAccessTokenService;
    @Resource
    private SeckillOrderOutboxService outboxService;
    @Resource
    private SeckillOrderOutboxMapper outboxMapper;
    @Resource
    private SeckillOrderHandoffService handoffService;
    @Resource
    private SeckillOrderReceiptService receiptService;
    @Resource
    private SeckillVoucherMapper seckillVoucherMapper;
    @Resource
    private ISeckillSubscriptionService seckillSubscriptionService;
    @Resource
    private ISeckillTopBuyerService seckillTopBuyerService;
    @Resource
    private IUserNotificationService userNotificationService;
    @Resource
    private SeckillMetrics seckillMetrics;
    @Resource
    private SeckillAcceptanceRedisExecutor acceptanceRedisExecutor;

    @Override
    public Result seckillVoucher(Long voucherId, String accessToken) {
        SeckillVoucherCacheDTO voucher = seckillVoucherCacheService.queryById(voucherId);
        if (voucher == null) {
            seckillMetrics.record(SeckillMetrics.NOT_FOUND);
            return Result.fail("秒杀活动配置不存在");
        }
        if (voucher.getStatus() == null || voucher.getStatus() != 1) {
            seckillMetrics.record(SeckillMetrics.UNAVAILABLE);
            return Result.fail("秒杀券已下架或不可用");
        }

        Long userId = UserHolder.getUser().getId();
        long orderId = orderIdGenerator.nextId();
        boolean tokenEnabled = seckillAccessTokenService.isEnabled();
        Long code;
        boolean mysqlOutbox = "mysql-outbox".equalsIgnoreCase(voucher.getAcceptanceMode());
        SeckillAcceptanceRedisExecutor.AcceptanceResult acceptance = null;
        try {
            java.util.List<String> keys = Arrays.asList(SeckillKeys.stock(voucherId), SeckillKeys.buyers(voucherId),
                            SeckillKeys.meta(voucherId), SeckillKeys.access(voucherId, userId),
                            SeckillKeys.handoff(voucherId), SeckillKeys.recovery(voucherId),
                            SeckillKeys.accepted(voucherId), SeckillKeys.acceptedUser(voucherId),
                            SeckillKeys.acceptedAudit(voucherId));
            String[] args = {voucherId.toString(), userId.toString(), String.valueOf(orderId),
                    accessToken == null ? "" : accessToken, tokenEnabled ? "1" : "0"};
            if (mysqlOutbox) {
                code = stringRedisTemplate.execute(SECKILL_SCRIPT, keys, (Object[]) args);
            } else {
                acceptance = acceptanceRedisExecutor.execute(SECKILL_SCRIPT, keys, args);
                code = acceptance == null ? null : acceptance.luaCode();
            }
        } catch (RuntimeException e) {
            log.error("执行秒杀Lua时Redis连接中断，结果无法确认，orderId={}", orderId, e);
            seckillMetrics.record(SeckillMetrics.UNCONFIRMED);
            return Result.fail("抢购结果未确认，请按订单号查询或刷新页面",
                    new SeckillOrderStatusDTO()
                            .setOrderId(orderId)
                            .setVoucherId(voucherId)
                            .setStatus(SeckillOrderStatus.UNKNOWN.name())
                            .setMessage("Redis执行结果未确认"));
        }
        if (code == null) {
            seckillMetrics.record(SeckillMetrics.UNCONFIRMED);
            return Result.fail("抢购结果未确认，请按订单号查询或刷新页面",
                    new SeckillOrderStatusDTO()
                            .setOrderId(orderId)
                            .setVoucherId(voucherId)
                            .setStatus(SeckillOrderStatus.UNKNOWN.name())
                            .setMessage("Redis执行结果未确认"));
        }
        seckillMetrics.recordLuaCode(code);
        if (code != 0L) {
            return Result.fail(resolveFailureMessage(code.intValue()));
        }

        if (!mysqlOutbox && acceptance.replicasAcked() >= 0
                && acceptance.replicasAcked() < acceptanceRedisExecutor.getWaitReplicas()) {
            seckillMetrics.recordReplicaUnconfirmed();
            seckillMetrics.record(SeckillMetrics.UNCONFIRMED);
            return Result.ok(new SeckillOrderStatusDTO().setOrderId(orderId).setVoucherId(voucherId)
                    .setStatus(SeckillOrderStatus.UNKNOWN.name()).setMessage("结果确认中，请按订单号查询"));
        }

        if (mysqlOutbox) {
            try {
                SeckillOrderOutboxEvent event =
                        outboxService.accept(orderId, voucherId, userId, false);
                outboxService.completeHandoff(event);
            } catch (RuntimeException e) {
                log.error("写入秒杀订单Outbox失败，等待Handoff确认，orderId={}", orderId, e);
                seckillMetrics.record(SeckillMetrics.UNCONFIRMED);
                return Result.ok(new SeckillOrderStatusDTO().setOrderId(orderId).setVoucherId(voucherId)
                        .setStatus(SeckillOrderStatus.UNKNOWN.name()).setMessage("结果确认中，请按订单号查询"));
            }
        }
        return Result.ok(new SeckillOrderStatusDTO()
                .setOrderId(orderId)
                            .setVoucherId(voucherId)
                .setStatus(SeckillOrderStatus.PROCESSING.name())
                .setMessage("资格已锁定，订单处理中"));
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        return seckillVoucher(voucherId, null);
    }

    @Override
    public Result querySeckillOrderStatus(Long orderId, Long voucherId) {
        if (orderId == null) {
            return Result.fail("订单ID不能为空");
        }
        Long userId = UserHolder.getUser().getId();
        boolean mysqlUnavailable = false;
        try {
            VoucherOrder order = getById(orderId);
            if (order != null) {
                if (!userId.equals(order.getUserId()) || (voucherId != null && !voucherId.equals(order.getVoucherId())))
                    return Result.fail("订单处理结果不存在");
                boolean cancelled = Integer.valueOf(4).equals(order.getStatus());
                return Result.ok(status(orderId, order.getVoucherId(), cancelled ? SeckillOrderStatus.CANCELLED : SeckillOrderStatus.SUCCESS,
                        cancelled ? "订单已取消" : "订单创建成功"));
            }
            SeckillOrderOutboxEvent outbox = outboxMapper.findByOrderId(orderId);
            if (outbox != null) {
                if (!userId.equals(outbox.getUserId()) || (voucherId != null && !voucherId.equals(outbox.getVoucherId())))
                    return Result.fail("订单处理结果不存在");
                SeckillOrderStatus state = SeckillOrderOutboxEvent.STATUS_MANUAL_REVIEW.equals(outbox.getStatus())
                        ? SeckillOrderStatus.MANUAL_REVIEW : SeckillOrderOutboxEvent.STATUS_FAILED.equals(outbox.getStatus())
                        ? SeckillOrderStatus.FAILED : SeckillOrderStatus.PROCESSING;
                return Result.ok(status(orderId, outbox.getVoucherId(), state,
                        state == SeckillOrderStatus.PROCESSING ? "订单正在排队处理中" : statusMessage(state)));
            }
        } catch (DataAccessException e) {
            log.warn("Cannot query order status, orderId={}", orderId, e);
            mysqlUnavailable = true;
        }
        if (voucherId != null) {
            try {
                Object raw = stringRedisTemplate.opsForHash().get(
                        SeckillKeys.accepted(voucherId), orderId.toString());
                if (raw == null) {
                    raw = stringRedisTemplate.opsForHash().get(
                            com.hmdp.utils.RedisConstants.LEGACY_SECKILL_ORDER_ACCEPTED_KEY, orderId.toString());
                }
                if (raw != null) {
                    String[] parts = raw.toString().split("\\|", -1);
                    if ((parts.length != 2 && parts.length != 4 && parts.length != 5)
                            || !userId.toString().equals(parts[0]) || !voucherId.toString().equals(parts[1])) {
                        return Result.fail("订单处理结果不存在");
                    }
                    SeckillOrderStatus state = SeckillOrderStatus.PROCESSING;
                    if (parts.length >= 4 && "SUCCESS".equals(parts[3])) {
                        state = SeckillOrderStatus.SUCCESS;
                    }
                    if (parts.length >= 4 && "CANCELLED".equals(parts[3])) {
                        state = SeckillOrderStatus.CANCELLED;
                    }
                    if (parts.length >= 4 && "FAILED".equals(parts[3])) {
                        state = SeckillOrderStatus.FAILED;
                    }
                    return Result.ok(status(orderId, voucherId, state, statusMessage(state)));
                }
            } catch (RuntimeException e) {
                if (!mysqlUnavailable) {
                    throw e;
                }
                log.warn("MySQL and Redis cannot confirm seckill status, orderId={}", orderId, e);
            }
        }
        if (mysqlUnavailable) {
            return Result.ok(status(orderId, voucherId, SeckillOrderStatus.UNKNOWN, "结果暂未确认，请稍后查询"));
        }
        return Result.fail("订单处理结果不存在或尚未完成可靠受理");
    }

    private String statusMessage(SeckillOrderStatus status) {
        switch (status) {
            case FAILED: return "库存不足，抢券失败";
            case SUCCESS: return "订单创建成功";
            case CANCELLED: return "订单已取消";
            case MANUAL_REVIEW: return "订单处理异常，已进入人工核对";
            default: return "资格已锁定，订单处理中";
        }
    }

    private SeckillOrderStatusDTO status(Long orderId, Long voucherId, SeckillOrderStatus status, String message) {
        return new SeckillOrderStatusDTO().setOrderId(orderId).setVoucherId(voucherId)
                .setStatus(status.name()).setMessage(message);
    }

    @Override
    public Result queryActiveOrderId(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        boolean mysqlUnavailable = false;
        try {
            VoucherOrder order = getBaseMapper().selectActiveOrder(userId, voucherId);
            if (order != null) {
                return Result.ok(order.getId().toString());
            }
        } catch (DataAccessException e) {
            mysqlUnavailable = true;
            log.warn("查询有效秒杀订单时MySQL暂不可用，尝试Redis受理索引，voucherId={}",
                    voucherId, e);
        }
        Object orderId = stringRedisTemplate.opsForHash().get(
                SeckillKeys.acceptedUser(voucherId), userId.toString());
        if (orderId == null) {
            return Result.ok(null);
        }
        if (!mysqlUnavailable) {
            try {
                VoucherOrder indexedOrder = getBaseMapper().selectById(Long.valueOf(orderId.toString()));
                if (indexedOrder != null && (Integer.valueOf(4).equals(indexedOrder.getStatus())
                        || !userId.equals(indexedOrder.getUserId())
                        || !voucherId.equals(indexedOrder.getVoucherId()))) {
                    return Result.ok(null);
                }
            } catch (DataAccessException e) {
                log.warn("核实Redis受理索引时MySQL暂不可用，voucherId={}", voucherId, e);
            }
        }
        return Result.ok(orderId.toString());
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result cancelVoucherOrder(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        VoucherOrder order = getBaseMapper().selectActiveOrder(userId, voucherId);
        if (order == null) {
            return Result.fail("可取消的秒杀订单不存在");
        }
        if (getBaseMapper().cancelActiveOrder(order.getId(), userId) != 1) {
            return Result.fail("订单已经取消，请勿重复操作");
        }
        if (seckillVoucherMapper.adjustStock(voucherId, 1) != 1) {
            throw new BusinessException("秒杀券库存回流失败");
        }
        Long redisResult = stringRedisTemplate.execute(
                CANCEL_SCRIPT,
                Arrays.asList(SeckillKeys.stock(voucherId), SeckillKeys.buyers(voucherId)),
                userId.toString());
        if (redisResult == null || redisResult < 0) {
            throw new BusinessException("Redis库存回流失败，请稍后重试");
        }
        order.setStatus(4);
        registerCancellationSynchronization(order);
        return Result.ok(true);
    }

    private void registerCancellationSynchronization(VoucherOrder order) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int transactionStatus) {
                if (transactionStatus == TransactionSynchronization.STATUS_COMMITTED) {
                    afterOrderCancelled(order);
                    return;
                }
                Long compensated = stringRedisTemplate.execute(
                        CANCEL_ROLLBACK_SCRIPT,
                        Arrays.asList(SeckillKeys.stock(order.getVoucherId()),
                                SeckillKeys.buyers(order.getVoucherId())),
                        order.getUserId().toString());
                if (!Long.valueOf(1L).equals(compensated)) {
                    log.error("取消订单事务回滚后恢复Redis库存失败，orderId={}", order.getId());
                }
            }
        });
    }

    private void afterOrderCancelled(VoucherOrder order) {
        try {
            receiptService.markCancelled(order);
        } catch (RuntimeException e) {
            log.error("取消订单后更新Redis受理状态失败，orderId={}", order.getId(), e);
        }
        try {
            seckillTopBuyerService.rollbackCancelledOrder(order);
            seckillSubscriptionService.clearPurchased(order);
            userNotificationService.publish(
                    order.getUserId(), "ORDER_CANCELLED", "订单已取消",
                    "优惠券库存已成功回流",
                    order.getVoucherId(), "cancel:" + order.getId());
        } catch (RuntimeException e) {
            log.error("取消订单提交后的营销链路处理失败，orderId={}", order.getId(), e);
        }
    }

    private String resolveFailureMessage(int code) {
        switch (code) {
            case 1: return "库存不足";
            case 2: return "不能重复下单";
            case 3: return "秒杀活动配置不存在";
            case 4: return "秒杀尚未开始";
            case 5: return "秒杀已经结束";
            case 6: return "秒杀券已下架或不可用";
            case 7: return "资格令牌无效或已过期，请重新获取";
            case 8: return "秒杀数据正在恢复，请稍后重试";
            default: return "秒杀失败";
        }
    }

    private static DefaultRedisScript<Long> loadScript(String resourceName) {
        try {
            String text = StreamUtils.copyToString(
                    new ClassPathResource(resourceName).getInputStream(), StandardCharsets.UTF_8);
            return new DefaultRedisScript<>(text, Long.class);
        } catch (IOException e) {
            throw new IllegalStateException("加载Lua脚本失败：" + resourceName, e);
        }
    }
}
