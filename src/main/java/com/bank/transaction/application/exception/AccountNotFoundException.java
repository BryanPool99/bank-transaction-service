package com.bank.transaction.application.exception;

/**
 * Signals that the referenced account does not exist.
 */
public class AccountNotFoundException extends RuntimeException {

	/**
	 * Creates a not-found error for an account identifier.
	 *
	 * @param id missing account identifier
	 */
	public AccountNotFoundException(String id) {
		super("Account not found: " + id);
	}
}
