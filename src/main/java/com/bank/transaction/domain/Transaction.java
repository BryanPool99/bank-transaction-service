package com.bank.transaction.domain;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents an immutable financial operation stored in transaction history.
 *
 * @param id persistence identifier
 * @param productId target product identifier
 * @param productCategory owning product category
 * @param transactionType operation type
 * @param amount positive transaction amount
 * @param description optional transaction description
 * @param transactionDate operation timestamp
 */
public record Transaction(
		String id,
		String productId,
		ProductCategory productCategory,
		TransactionType transactionType,
		BigDecimal amount,
		String description,
		Instant transactionDate,
		BigDecimal commission,
		String transferId) {

	/**
	 * Validates transaction identity, category, amount, and timestamp.
	 */
	public Transaction {
		if (productId == null || productId.isBlank()) {
			throw new IllegalArgumentException("Product identifier is required");
		}
		if (productCategory == null || transactionType == null) {
			throw new IllegalArgumentException("Product category and transaction type are required");
		}
		if (transactionType.productCategory() != productCategory) {
			throw new IllegalArgumentException("Transaction type does not match the product category");
		}
		if (amount == null || amount.signum() <= 0) {
			throw new IllegalArgumentException("Transaction amount must be greater than zero");
		}
		if (transactionDate == null) {
			throw new IllegalArgumentException("Transaction date is required");
		}
		commission = commission == null ? BigDecimal.ZERO : commission;
		if (commission.signum() < 0) {
			throw new IllegalArgumentException("Transaction commission must not be negative");
		}
		boolean transfer = transactionType == TransactionType.TRANSFER_IN
				|| transactionType == TransactionType.TRANSFER_OUT;
		boolean paymentDebit = transactionType == TransactionType.CREDIT_PAYMENT_DEBIT;
		boolean linkedPayment = transactionType == TransactionType.CREDIT_PAYMENT;
		boolean hasLink = transferId != null && !transferId.isBlank();
		if ((transfer || paymentDebit) && !hasLink) {
			throw new IllegalArgumentException("Linked movements require a shared operation identifier");
		}
		if (!transfer && !paymentDebit && !linkedPayment && hasLink) {
			throw new IllegalArgumentException("Only linked movements may carry an operation identifier");
		}
	}

	public Transaction(
			String id,
			String productId,
			ProductCategory productCategory,
			TransactionType transactionType,
			BigDecimal amount,
			String description,
			Instant transactionDate) {
		this(id, productId, productCategory, transactionType, amount, description,
				transactionDate, BigDecimal.ZERO, null);
	}

	/**
	 * Returns a transaction copy with allowed update fields applied.
	 *
	 * @param update requested changes
	 * @return updated transaction
	 */
	public Transaction apply(TransactionUpdate update) {
		if (update == null) {
			throw new IllegalArgumentException("Transaction update is required");
		}
		return new Transaction(
				id,
				productId,
				productCategory,
				transactionType,
				update.amount() == null ? amount : update.amount(),
				update.description() == null ? description : update.description(),
				transactionDate,
				commission,
				transferId);
	}
}
