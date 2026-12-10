package com.hmdp.utils;

import java.util.List;

/** Voucher-scoped Redis keys share a cluster hash slot. */
public final class SeckillKeys {
    private SeckillKeys() { }
    private static String base(Long voucherId) { return "seckill:{" + voucherId + "}:"; }
    public static String stock(Long v) { return base(v) + "stock"; }
    public static String buyers(Long v) { return base(v) + "buyers"; }
    public static String meta(Long v) { return base(v) + "meta"; }
    public static String recovery(Long v) { return base(v) + "recovery"; }
    public static String subscribers(Long v) { return base(v) + "subscribe:users"; }
    public static String subscribeQueue(Long v) { return base(v) + "subscribe:queue"; }
    public static String subscribeStatus(Long v) { return base(v) + "subscribe:status"; }
    public static String access(Long v, Long userId) { return base(v) + "access:" + userId; }
    public static String handoff(Long v) { return base(v) + "handoff"; }
    public static String accepted(Long v) { return base(v) + "accepted"; }
    public static String acceptedUser(Long v) { return base(v) + "accepted:user"; }
    public static String acceptedAudit(Long v) { return base(v) + "accepted:audit"; }
    public static String acceptedExpire(Long v) { return base(v) + "accepted:expire"; }
    public static String handoffLease(Long v) { return base(v) + "handoff:lease"; }
    public static String relayPaused(Long v) { return base(v) + "relay:paused"; }
    public static String handoffQuarantine(Long v) { return base(v) + "handoff:quarantine"; }

    /** Keys in the order expected by seckill_auto_issue.lua. */
    public static List<String> autoIssueKeys(Long v) {
        return List.of(stock(v), buyers(v), subscribers(v), subscribeQueue(v),
                subscribeStatus(v), handoff(v), recovery(v), accepted(v),
                acceptedUser(v), acceptedAudit(v));
    }
}
