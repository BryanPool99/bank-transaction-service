package com.bank.transaction.infrastructure.rest;

import com.bank.transaction.application.exception.AccountNotFoundException;
import com.bank.transaction.application.exception.AccountServiceUnavailableException;
import com.bank.transaction.application.exception.CreditNotFoundException;
import com.bank.transaction.application.exception.CreditServiceUnavailableException;
import com.bank.transaction.application.exception.TransactionNotFoundException;
import com.bank.transaction.application.exception.TransactionRuleViolationException;
import jakarta.validation.ConstraintViolationException;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.codec.DecodingException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.bind.support.WebExchangeBindException;
import org.springframework.web.server.ServerWebInputException;

/**
 * Converts application and request errors to explicit HTTP responses.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

	private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

	/**
	 * Maps missing transactions and products to HTTP 404.
	 *
	 * @param exception missing resource error
	 * @return not-found response
	 */
	@ExceptionHandler({
			TransactionNotFoundException.class,
			AccountNotFoundException.class,
			CreditNotFoundException.class
	})
	public ResponseEntity<Map<String, String>> handleNotFound(RuntimeException exception) {
		return error(HttpStatus.NOT_FOUND, exception.getMessage());
	}

	/**
	 * Maps violated financial rules to HTTP 422.
	 *
	 * @param exception violated rule
	 * @return unprocessable response
	 */
	@ExceptionHandler(TransactionRuleViolationException.class)
	public ResponseEntity<Map<String, String>> handleRuleViolation(
			TransactionRuleViolationException exception) {
		return error(HttpStatus.UNPROCESSABLE_ENTITY, exception.getMessage());
	}

	/**
	 * Maps malformed request fields to HTTP 400.
	 *
	 * @param exception invalid request error
	 * @return bad-request response
	 */
	@ExceptionHandler({
			ServerWebInputException.class,
			WebExchangeBindException.class,
			ConstraintViolationException.class,
			DecodingException.class,
			IllegalArgumentException.class
	})
	public ResponseEntity<Map<String, String>> handleBadRequest(Exception exception) {
		return error(HttpStatus.BAD_REQUEST, "Request fields do not satisfy the API contract");
	}

	/**
	 * Maps unavailable downstream services to HTTP 503.
	 *
	 * @param exception downstream service error
	 * @return service-unavailable response
	 */
	@ExceptionHandler({
			AccountServiceUnavailableException.class,
			CreditServiceUnavailableException.class
	})
	public ResponseEntity<Map<String, String>> handleServiceUnavailable(RuntimeException exception) {
		log.warn("A downstream banking service failed: {}", exception.getMessage());
		return error(HttpStatus.SERVICE_UNAVAILABLE, "A required banking service is unavailable");
	}

	/**
	 * Logs unexpected failures and returns a generic HTTP 500 response.
	 *
	 * @param exception unexpected error
	 * @return internal-server-error response
	 */
	@ExceptionHandler(Exception.class)
	public ResponseEntity<Map<String, String>> handleUnexpected(Exception exception) {
		log.error("Unexpected transaction service failure", exception);
		return error(HttpStatus.INTERNAL_SERVER_ERROR, "An unexpected transaction service error occurred");
	}

	/**
	 * Creates a uniform error response.
	 *
	 * @param status response status
	 * @param message safe response message
	 * @return error response body
	 */
	private ResponseEntity<Map<String, String>> error(HttpStatus status, String message) {
		return ResponseEntity.status(status).body(Map.of("error", message));
	}
}
