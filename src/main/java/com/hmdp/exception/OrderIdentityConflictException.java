package com.hmdp.exception;

/**
 * 同一个订单 ID 已落库，但对应的用户或秒杀券与本次消息不一致。
 *
 * <p>属于永久错误：重试不会改变已落库的数据，消费端直接把这一条交给死信，不影响同批其他订单。</p>
 */
public class OrderIdentityConflictException extends IllegalStateException {

    public OrderIdentityConflictException(Long orderId) {
        super("订单ID对应的用户或优惠券不一致，orderId=" + orderId);
    }
}
