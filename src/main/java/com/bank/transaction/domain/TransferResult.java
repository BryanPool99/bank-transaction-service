package com.bank.transaction.domain;

import java.math.BigDecimal;

/**
 * Result containing both linked sides of a transfer.
 */
public record TransferResult(
		String transferId,
		Transaction debit,
		Transaction credit,
		BigDecimal commission) {
}
