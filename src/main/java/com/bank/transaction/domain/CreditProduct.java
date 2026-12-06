package com.bank.transaction.domain;

import java.math.BigDecimal;

/**
 * Minimal credit data needed to process a credit operation.
 *
 * @param id credit product identifier
 * @param creditType credit product type
 * @param creditLimit approved limit
 * @param availableBalance unused credit
 * @param outstandingDebt current debt
 */
public record CreditProduct(
		String id,
		CreditType creditType,
		BigDecimal creditLimit,
		BigDecimal availableBalance,
		BigDecimal outstandingDebt) {
}
