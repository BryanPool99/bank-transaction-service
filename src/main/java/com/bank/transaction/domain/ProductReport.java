package com.bank.transaction.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Summarizes product movements over a half-open date interval.
 */
public record ProductReport(
		String productId,
		Instant from,
		Instant until,
		List<Transaction> transactions,
		BigDecimal totalCredits,
		BigDecimal totalDebits,
		BigDecimal totalCommissions,
		BigDecimal averageDailyBalance,
		BigDecimal minimumAverageDailyBalance,
		Boolean meetsVipAverageBalance) {

	public ProductReport {
		transactions = List.copyOf(transactions);
	}
}
