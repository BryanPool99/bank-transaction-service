package com.bank.transaction.domain;

import java.math.BigDecimal;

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
		Integer allowedDayOfMonth) {
}
