package com.bank.transaction.application.exception;

/**
 * Signals that the referenced credit product does not exist.
 */
public class CreditNotFoundException extends RuntimeException {

	/**
	 * Creates a not-found error for a credit identifier.
	 *
	 * @param id missing credit identifier
	 */
	public CreditNotFoundException(String id) {
		super("Credit product not found: " + id);
	}
}
