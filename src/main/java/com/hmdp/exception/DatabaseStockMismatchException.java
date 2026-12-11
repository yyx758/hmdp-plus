package com.hmdp.exception;

/**
 * MySQL stock could not be decremented. Batch processing falls back to individual
 * transactions; a fresh read confirms an existing voucher with no stock before the
 * affected order is automatically failed. Other mismatches retain the DLT path.
 */
public class DatabaseStockMismatchException extends IllegalStateException {

    public DatabaseStockMismatchException(Long voucherId, int amount) {
        super("数据库库存批量扣减失败，voucherId=" + voucherId + "，amount=" + amount);
    }
}
