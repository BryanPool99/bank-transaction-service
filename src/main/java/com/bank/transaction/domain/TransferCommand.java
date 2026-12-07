package com.bank.transaction.domain;

import java.math.BigDecimal;

/**
 * Request to transfer funds between two accounts in this bank.
 */
public record TransferCommand(
		String sourceAccountId,
		String destinationAccountId,
		BigDecimal amount,
		String description) {
}
