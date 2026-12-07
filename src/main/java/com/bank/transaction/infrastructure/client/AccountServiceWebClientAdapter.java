package com.bank.transaction.infrastructure.client;

import com.bank.transaction.application.exception.AccountNotFoundException;
import com.bank.transaction.application.exception.AccountServiceUnavailableException;
import com.bank.transaction.application.exception.TransactionRuleViolationException;
import com.bank.transaction.application.port.out.AccountProductPort;
import com.bank.transaction.domain.AccountProduct;
import com.bank.transaction.domain.AccountType;
import com.bank.transaction.domain.CustomerSegment;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Single;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Map;
import org.springframework.cloud.client.loadbalancer.LoadBalanced;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

/**
 * Adapts the account product port to the Account Service REST API.
 */
@Component
public class AccountServiceWebClientAdapter implements AccountProductPort {

	private final CircuitBreaker circuitBreaker = CircuitBreaker.ofDefaults("transaction-account-service");

	private final WebClient webClient;

	/**
	 * Creates the adapter using the centrally configured Account Service URL.
	 *
	 * @param builder Spring-managed WebClient builder
	 * @param serviceUrl Account Service base URL
	 */
	public AccountServiceWebClientAdapter(
			@LoadBalanced WebClient.Builder builder,
			@Value("${services.account.url}") String serviceUrl) {
		this.webClient = builder.baseUrl(serviceUrl).build();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<AccountProduct> findById(String id) {
		Mono<AccountServiceResponse> response = webClient.get()
				.uri("/{id}", id)
				.retrieve()
				.onStatus(status -> status.value() == 404,
						clientResponse -> Mono.error(new AccountNotFoundException(id)))
				.onStatus(status -> status.value() == 422,
						this::mapRuleViolation)
				.onStatus(HttpStatusCode::isError, this::mapServiceUnavailable)
				.bodyToMono(AccountServiceResponse.class)
				.switchIfEmpty(Mono.error(new AccountServiceUnavailableException(
						"Account service returned an empty account response")))
				.timeout(Duration.ofSeconds(2))
				.transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
				.onErrorMap(this::mapUnexpectedFailure);

		return Single.fromPublisher(response.map(account -> toDomain(id, account)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Completable updateBalance(String id, BigDecimal balance) {
		Mono<Void> response = webClient.patch()
				.uri("/{id}", id)
				.bodyValue(Map.of("balance", balance))
				.retrieve()
				.onStatus(status -> status.value() == 404,
						clientResponse -> Mono.error(new AccountNotFoundException(id)))
				.onStatus(status -> status.value() == 422,
						this::mapRuleViolation)
				.onStatus(HttpStatusCode::isError, this::mapServiceUnavailable)
				.toBodilessEntity()
				.then()
				.timeout(Duration.ofSeconds(2))
				.transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
				.onErrorMap(this::mapUnexpectedFailure);
		return Completable.fromPublisher(response);
	}

	/**
	 * Converts the API response into a validated account domain object.
	 *
	 * @param requestedId requested account identifier
	 * @param response Account Service response
	 * @return account domain data
	 */
	private AccountProduct toDomain(String requestedId, AccountServiceResponse response) {
		if (response.id() == null
				|| !requestedId.equals(response.id())
				|| response.balance() == null
				|| response.balance().signum() < 0
				|| response.accountType() == null) {
			throw new AccountServiceUnavailableException("Account service returned an invalid account response");
		}
		AccountType accountType;
		try {
			accountType = AccountType.valueOf(response.accountType());
		} catch (IllegalArgumentException exception) {
			throw new AccountServiceUnavailableException("Account service returned an unknown account type");
		}
		if ((accountType == AccountType.SAVINGS
				&& (response.monthlyMovementLimit() == null || response.monthlyMovementLimit() < 1))
				|| (accountType == AccountType.FIXED_TERM
						&& (response.allowedDayOfMonth() == null
								|| response.allowedDayOfMonth() < 1
								|| response.allowedDayOfMonth() > 31))) {
			throw new AccountServiceUnavailableException(
					"Account service returned incomplete movement restrictions");
		}
		CustomerSegment customerSegment = customerSegment(response.customerSegment());
		return new AccountProduct(
				response.id(),
				accountType,
				response.balance(),
				response.monthlyMovementLimit(),
				response.allowedDayOfMonth(),
				customerSegment,
				response.openingBalance() == null ? response.balance() : response.openingBalance(),
				response.openedAt() == null ? Instant.EPOCH : response.openedAt().toInstant());
	}

	private CustomerSegment customerSegment(String value) {
		if (value == null) {
			return CustomerSegment.STANDARD;
		}
		try {
			return CustomerSegment.valueOf(value);
		} catch (IllegalArgumentException exception) {
			throw new AccountServiceUnavailableException("Account service returned an unknown customer segment");
		}
	}

	/**
	 * Maps a downstream 422 response to a transaction rule violation.
	 *
	 * @param response error response
	 * @return error signal
	 */
	private Mono<? extends Throwable> mapRuleViolation(ClientResponse response) {
		return Mono.just(new TransactionRuleViolationException(
				"Account service rejected the requested balance change"));
	}

	/**
	 * Maps downstream server and unexpected client errors to a service failure.
	 *
	 * @param response error response
	 * @return error signal
	 */
	private Mono<? extends Throwable> mapServiceUnavailable(ClientResponse response) {
		return Mono.just(new AccountServiceUnavailableException(
				"Account service could not process the request"));
	}

	/**
	 * Preserves known application errors and maps transport failures.
	 *
	 * @param failure downstream failure
	 * @return mapped failure
	 */
	private Throwable mapUnexpectedFailure(Throwable failure) {
		if (failure instanceof AccountNotFoundException
				|| failure instanceof AccountServiceUnavailableException
				|| failure instanceof TransactionRuleViolationException) {
			return failure;
		}
		return new AccountServiceUnavailableException(failure);
	}

	/**
	 * Minimal deserialization model for Account Service responses.
	 *
	 * @param id account identifier
	 * @param accountType account type name
	 * @param balance current balance
	 * @param monthlyMovementLimit savings movement limit
	 * @param allowedDayOfMonth fixed-term operation day
	 */
	private record AccountServiceResponse(
			String id,
			String accountType,
			BigDecimal balance,
			Integer monthlyMovementLimit,
			Integer allowedDayOfMonth,
			String customerSegment,
			BigDecimal openingBalance,
			OffsetDateTime openedAt) {
	}
}
