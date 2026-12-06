package com.bank.transaction.application.exception;

/**
 * Signals that Account Service could not process a request.
 */
public class AccountServiceUnavailableException extends RuntimeException {

	/**
	 * Creates an error for an unavailable Account Service.
	 *
	 * @param cause original downstream error
	 */
	public AccountServiceUnavailableException(Throwable cause) {
		super("Account service is unavailable", cause);
	}

	/**
	 * Creates an error for an invalid response from Account Service.
	 *
	 * @param message failure description
	 */
	public AccountServiceUnavailableException(String message) {
		super(message);
	}
}
