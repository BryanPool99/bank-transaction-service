package com.bank.transaction.infrastructure.configuration;

import java.time.Clock;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;
import org.springframework.web.reactive.function.client.WebClient;

/**
 * Provides the application clock for time-dependent transaction rules.
 */
@Configuration
public class ClockConfiguration {

	/**
	 * Creates a system clock using the JVM's configured time zone.
	 *
	 * @return application clock
	 */
	@Bean
	public Clock transactionClock() {
		return Clock.systemDefaultZone();
	}

	/**
	 * Creates an independent WebClient builder for each downstream adapter.
	 *
	 * @return WebClient builder
	 */
	@Bean
	@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
	public WebClient.Builder webClientBuilder() {
		return WebClient.builder();
	}
}
