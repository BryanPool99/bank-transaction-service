package com.bank.transaction.domain;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Minimal account data needed to process an account movement.
 *
 * @param id account identifier
 * @param accountType account product type
 * @param balance current balance
 * @param monthlyMovementLimit savings movement limit
 * @param allowedDayOfMonth fixed-term operation day
 */
public record AccountProduct(
		String id,
		AccountType accountType,
		BigDecimal balance,
		Integer monthlyMovementLimit,
		Integer allowedDayOfMonth,
		CustomerSegment customerSegment,
		BigDecimal openingBalance,
		Instant openedAt) {

	public AccountProduct(
			String id,
			AccountType accountType,
			BigDecimal balance,
			Integer monthlyMovementLimit,
			Integer allowedDayOfMonth) {
		this(id, accountType, balance, monthlyMovementLimit, allowedDayOfMonth,
				CustomerSegment.STANDARD, balance, Instant.EPOCH);
	}
}
