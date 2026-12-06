package com.bank.transaction;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.bank.transaction.application.port.out.TransactionPersistencePort;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * Verifies that the transaction application context starts successfully.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
		"spring.cloud.config.enabled=false",
		"spring.data.mongodb.auto-index-creation=false",
		"spring.webflux.base-path=/api/v1",
		"services.account.url=http://localhost:8082/api/v1/accounts",
		"services.credit.url=http://localhost:8083/api/v1/credits"
})
class TransactionServiceApplicationTests {

	@Autowired
	private TransactionPersistencePort transactionPersistencePort;

	private WebTestClient webTestClient;

	@LocalServerPort
	private int port;

	/**
	 * Connects the test client to the random application port.
	 */
	@BeforeEach
	void setUpWebTestClient() {
		webTestClient = WebTestClient.bindToServer()
				.baseUrl("http://localhost:" + port)
				.build();
	}

	/**
	 * Loads the application context and fails if bean configuration is invalid.
	 */
	@Test
	void contextLoads() {
	}

	/**
	 * Rejects an amount below the OpenAPI minimum with HTTP 400.
	 */
	@Test
	void invalidAmountReturnsBadRequest() {
		webTestClient.post()
				.uri("/api/v1/transactions/deposit")
				.contentType(MediaType.APPLICATION_JSON)
				.bodyValue("{\"productId\":\"account-1\",\"amount\":0.001}")
				.exchange()
				.expectStatus().isBadRequest()
				.expectBody()
				.jsonPath("$.error").isEqualTo("Request fields do not satisfy the API contract");
	}

	/**
	 * Serves the generated transaction listing endpoint through RxJava.
	 */
	@Test
	void transactionListEndpointReturnsAnArray() {
		webTestClient.get()
				.uri("/api/v1/transactions")
				.exchange()
				.expectStatus().isOk()
				.expectBody()
				.jsonPath("$").isArray();
	}

	/**
	 * Executes the derived MongoDB query used for monthly account movement limits.
	 */
	@Test
	void accountMovementCountQueryReturnsZeroForAnUnknownAccount() {
		Instant from = Instant.now().truncatedTo(ChronoUnit.DAYS);
		Instant until = from.plus(30, ChronoUnit.DAYS);

		assertEquals(
				0L,
				transactionPersistencePort
						.countAccountMovements(UUID.randomUUID().toString(), from, until)
						.blockingGet());
	}
}
