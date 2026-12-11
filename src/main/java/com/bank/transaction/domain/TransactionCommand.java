package com.bank.transaction.domain;

import java.math.BigDecimal;

/**
 * Contains the data required to execute a transaction.
 *
 * @param productId target account or credit identifier
 * @param amount amount to process
 * @param description optional transaction description
 * @param sourceAccountId optional account used to fund a third-party credit payment
 */
public record TransactionCommand(
		String productId,
		BigDecimal amount,
		String description,
		String sourceAccountId) {

	/**
	 * Creates a command that does not require a source account.
	 *
	 * @param productId target account or credit identifier
	 * @param amount amount to process
	 * @param description optional transaction description
	 */
	public TransactionCommand(String productId, BigDecimal amount, String description) {
		this(productId, amount, description, null);
	}
}
