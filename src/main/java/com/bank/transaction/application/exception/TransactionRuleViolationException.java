package com.bank.transaction.application.exception;

/**
 * Signals that a transaction violates a financial or product rule.
 */
public class TransactionRuleViolationException extends RuntimeException {

	/**
	 * Creates a business-rule error with a descriptive message.
	 *
	 * @param message violated rule description
	 */
	public TransactionRuleViolationException(String message) {
		super(message);
	}
}
