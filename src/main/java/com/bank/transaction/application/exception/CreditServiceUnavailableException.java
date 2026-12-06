package com.bank.transaction.application.exception;

/**
 * Signals that Credit Service could not process a request.
 */
public class CreditServiceUnavailableException extends RuntimeException {

	/**
	 * Creates an error for an unavailable Credit Service.
	 *
	 * @param cause original downstream error
	 */
	public CreditServiceUnavailableException(Throwable cause) {
		super("Credit service is unavailable", cause);
	}

	/**
	 * Creates an error for an invalid response from Credit Service.
	 *
	 * @param message failure description
	 */
	public CreditServiceUnavailableException(String message) {
		super(message);
	}
}
