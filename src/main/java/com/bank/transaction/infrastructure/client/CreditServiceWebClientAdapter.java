package com.bank.transaction.infrastructure.client;

import com.bank.transaction.application.exception.CreditNotFoundException;
import com.bank.transaction.application.exception.CreditServiceUnavailableException;
import com.bank.transaction.application.exception.TransactionRuleViolationException;
import com.bank.transaction.application.port.out.CreditProductPort;
import com.bank.transaction.domain.CreditProduct;
import com.bank.transaction.domain.CreditType;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Single;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import org.springframework.cloud.client.loadbalancer.LoadBalanced;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

/**
 * Adapts the credit product port to the Credit Service REST API.
 */
@Component
public class CreditServiceWebClientAdapter implements CreditProductPort {

	private final CircuitBreaker circuitBreaker = CircuitBreaker.ofDefaults("transaction-credit-service");

	private final WebClient webClient;

	/**
	 * Creates the adapter using the centrally configured Credit Service URL.
	 *
	 * @param builder Spring-managed WebClient builder
	 * @param serviceUrl Credit Service base URL
	 */
	public CreditServiceWebClientAdapter(
			@LoadBalanced WebClient.Builder builder,
			@Value("${services.credit.url}") String serviceUrl) {
		this.webClient = builder.baseUrl(serviceUrl).build();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<CreditProduct> findById(String id) {
		Mono<CreditServiceResponse> response = webClient.get()
				.uri("/{id}", id)
				.retrieve()
				.onStatus(status -> status.value() == 404,
						clientResponse -> Mono.error(new CreditNotFoundException(id)))
				.onStatus(status -> status.value() == 422,
						this::mapRuleViolation)
				.onStatus(HttpStatusCode::isError, this::mapServiceUnavailable)
				.bodyToMono(CreditServiceResponse.class)
				.switchIfEmpty(Mono.error(new CreditServiceUnavailableException(
						"Credit service returned an empty product response")))
				.timeout(Duration.ofSeconds(2))
				.transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
				.onErrorMap(this::mapUnexpectedFailure);

		return Single.fromPublisher(response.map(credit -> toDomain(id, credit)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Completable updateBalances(
			String id,
			BigDecimal availableBalance,
			BigDecimal outstandingDebt) {
		Mono<Void> response = webClient.patch()
				.uri("/{id}", id)
				.bodyValue(Map.of(
						"availableBalance", availableBalance,
						"outstandingDebt", outstandingDebt))
				.retrieve()
				.onStatus(status -> status.value() == 404,
						clientResponse -> Mono.error(new CreditNotFoundException(id)))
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
	 * Converts and validates the Credit Service representation.
	 *
	 * @param requestedId requested credit identifier
	 * @param response Credit Service response
	 * @return credit domain data
	 */
	private CreditProduct toDomain(String requestedId, CreditServiceResponse response) {
		if (response.id() == null
				|| !requestedId.equals(response.id())
				|| response.creditLimit() == null
				|| response.availableBalance() == null
				|| response.outstandingDebt() == null
				|| response.creditType() == null
				|| response.creditLimit().signum() <= 0
				|| response.availableBalance().signum() < 0
				|| response.outstandingDebt().signum() < 0
				|| response.availableBalance().add(response.outstandingDebt())
						.compareTo(response.creditLimit()) > 0) {
			throw new CreditServiceUnavailableException("Credit service returned an invalid product response");
		}
		try {
			return new CreditProduct(
					response.id(),
					CreditType.valueOf(response.creditType()),
					response.creditLimit(),
					response.availableBalance(),
					response.outstandingDebt());
		} catch (IllegalArgumentException exception) {
			throw new CreditServiceUnavailableException("Credit service returned an unknown credit type");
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
				"Credit service rejected the requested balance change"));
	}

	/**
	 * Maps downstream server and unexpected client errors to a service failure.
	 *
	 * @param response error response
	 * @return error signal
	 */
	private Mono<? extends Throwable> mapServiceUnavailable(ClientResponse response) {
		return Mono.just(new CreditServiceUnavailableException(
				"Credit service could not process the request"));
	}

	/**
	 * Preserves known application errors and maps transport failures.
	 *
	 * @param failure downstream failure
	 * @return mapped failure
	 */
	private Throwable mapUnexpectedFailure(Throwable failure) {
		if (failure instanceof CreditNotFoundException
				|| failure instanceof CreditServiceUnavailableException
				|| failure instanceof TransactionRuleViolationException) {
			return failure;
		}
		return new CreditServiceUnavailableException(failure);
	}

	/**
	 * Minimal deserialization model for Credit Service responses.
	 *
	 * @param id credit product identifier
	 * @param creditType credit type name
	 * @param creditLimit approved limit
	 * @param availableBalance unused credit
	 * @param outstandingDebt current debt
	 */
	private record CreditServiceResponse(
			String id,
			String creditType,
			BigDecimal creditLimit,
			BigDecimal availableBalance,
			BigDecimal outstandingDebt) {
	}
}
