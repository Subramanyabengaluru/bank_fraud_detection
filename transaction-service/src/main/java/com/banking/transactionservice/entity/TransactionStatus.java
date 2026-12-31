package com.banking.transactionservice.entity;

/**
 * Transaction life cycle flow
 *
 * PENDING -> PROCESSING -> COMPLETED (clean transaction)
 *                        -> PENDING_VERIFICATION (suspicious detected)
 *                              ->COMPLETED (verified suspicious transaction)
 *                              -> FLAGGED (SAGA REFUND)
 *                        -> FAILED
 *                        -> FLAGGED (SAGA REFUND)
 *
 */
public enum TransactionStatus {
    PENDING,
    PROCESSING,
    PENDING_VERIFICATION,
    COMPLETED,
    FAILED,
    FLAGGED
}
