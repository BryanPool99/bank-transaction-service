package com.bank.transaction.application.exception;

/**
 * Signals that a transaction record does not exist.
 */
public class TransactionNotFoundException extends RuntimeException {

	/**
	 * Creates a not-found error for the requested identifier.
	 *
	 * @param id missing transaction identifier
	 */
	public TransactionNotFoundException(String id) {
		super("Transaction not found: " + id);
	}
}
