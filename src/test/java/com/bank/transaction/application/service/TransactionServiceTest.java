package com.bank.transaction.application.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.bank.transaction.application.exception.TransactionRuleViolationException;
import com.bank.transaction.application.port.out.AccountProductPort;
import com.bank.transaction.application.port.out.CreditProductPort;
import com.bank.transaction.application.port.out.TransactionPersistencePort;
import com.bank.transaction.domain.AccountProduct;
import com.bank.transaction.domain.AccountType;
import com.bank.transaction.domain.CreditProduct;
import com.bank.transaction.domain.CreditType;
import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionCommand;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/**
 * Verifies transaction business rules and balance reconciliation.
 */
class TransactionServiceTest {

	private TransactionPersistencePort persistencePort;

	private AccountProductPort accountProductPort;

	private CreditProductPort creditProductPort;

	private TransactionService transactionService;

	/**
	 * Creates a service with isolated ports and a deterministic clock.
	 */
	@BeforeEach
	void setUp() {
		persistencePort = Mockito.mock(TransactionPersistencePort.class);
		accountProductPort = Mockito.mock(AccountProductPort.class);
		creditProductPort = Mockito.mock(CreditProductPort.class);
		transactionService = new TransactionService(
				persistencePort,
				accountProductPort,
				creditProductPort,
				Clock.fixed(Instant.parse("2026-03-15T12:00:00Z"), ZoneOffset.UTC));
	}

	/**
	 * Rejects withdrawals that exceed the current account balance.
	 */
	@Test
	void withdrawalRejectsInsufficientFunds() {
		AccountProduct account = new AccountProduct(
				"account-1", AccountType.CHECKING, new BigDecimal("50.00"), null, null);
		when(accountProductPort.findById("account-1")).thenReturn(Single.just(account));

		TransactionRuleViolationException exception = assertThrows(
				TransactionRuleViolationException.class,
				() -> transactionService.withdraw(command("account-1", "75.00")).blockingGet());

		assertEquals("Insufficient account funds", exception.getMessage());
		verify(accountProductPort, never()).updateBalance(anyString(), any(BigDecimal.class));
		verify(persistencePort, never()).save(any(Transaction.class));
	}

	/**
	 * Enforces the fixed-term account's configured operation day.
	 */
	@Test
	void fixedTermMovementIsRejectedOutsideAllowedDay() {
		AccountProduct account = new AccountProduct(
				"account-1", AccountType.FIXED_TERM, new BigDecimal("500.00"), null, 10);
		when(accountProductPort.findById("account-1")).thenReturn(Single.just(account));

		assertThrows(
				TransactionRuleViolationException.class,
				() -> transactionService.deposit(command("account-1", "25.00")).blockingGet());

		verify(persistencePort, never()).countAccountMovements(anyString(), any(), any());
		verify(accountProductPort, never()).updateBalance(anyString(), any(BigDecimal.class));
	}

	/**
	 * Rejects savings account movements once the monthly limit is reached.
	 */
	@Test
	void savingsMovementIsRejectedAtMonthlyLimit() {
		AccountProduct account = new AccountProduct(
				"account-1", AccountType.SAVINGS, new BigDecimal("500.00"), 2, null);
		when(accountProductPort.findById("account-1")).thenReturn(Single.just(account));
		when(persistencePort.countAccountMovements(eq("account-1"), any(), any())).thenReturn(Single.just(2L));

		assertThrows(
				TransactionRuleViolationException.class,
				() -> transactionService.withdraw(command("account-1", "25.00")).blockingGet());

		verify(accountProductPort, never()).updateBalance(anyString(), any(BigDecimal.class));
		verify(persistencePort, never()).save(any(Transaction.class));
	}

	/**
	 * Restores the product balance if saving the corresponding transaction fails.
	 */
	@Test
	void depositCompensatesAccountBalanceWhenPersistenceFails() {
		AccountProduct initialAccount = new AccountProduct(
				"account-1", AccountType.CHECKING, new BigDecimal("100.00"), null, null);
		AccountProduct updatedAccount = new AccountProduct(
				"account-1", AccountType.CHECKING, new BigDecimal("125.00"), null, null);
		RuntimeException persistenceFailure = new RuntimeException("Mongo write failed");
		when(accountProductPort.findById("account-1"))
				.thenReturn(Single.just(initialAccount), Single.just(updatedAccount));
		when(accountProductPort.updateBalance(eq("account-1"), any(BigDecimal.class)))
				.thenReturn(Completable.complete());
		when(persistencePort.save(any(Transaction.class))).thenReturn(Single.error(persistenceFailure));

		RuntimeException exception = assertThrows(
				RuntimeException.class,
				() -> transactionService.deposit(command("account-1", "25.00")).blockingGet());

		assertEquals(persistenceFailure, exception);
		ArgumentCaptor<BigDecimal> balances = ArgumentCaptor.forClass(BigDecimal.class);
		verify(accountProductPort, Mockito.times(2)).updateBalance(eq("account-1"), balances.capture());
		assertEquals(new BigDecimal("125.00"), balances.getAllValues().get(0));
		assertEquals(new BigDecimal("100.00"), balances.getAllValues().get(1));
	}

	/**
	 * Rejects a payment larger than the credit product's outstanding debt.
	 */
	@Test
	void creditPaymentCannotExceedOutstandingDebt() {
		CreditProduct credit = new CreditProduct(
				"credit-1",
				CreditType.PERSONAL,
				new BigDecimal("1000.00"),
				new BigDecimal("500.00"),
				new BigDecimal("500.00"));
		when(creditProductPort.findById("credit-1")).thenReturn(Single.just(credit));

		assertThrows(
				TransactionRuleViolationException.class,
				() -> transactionService.payCredit(command("credit-1", "600.00")).blockingGet());

		verify(creditProductPort, never()).updateBalances(anyString(), any(BigDecimal.class), any(BigDecimal.class));
		verify(persistencePort, never()).save(any(Transaction.class));
	}

	/**
	 * Creates a command with the requested product and positive amount.
	 *
	 * @param productId product identifier
	 * @param amount amount as a decimal string
	 * @return transaction command
	 */
	private TransactionCommand command(String productId, String amount) {
		return new TransactionCommand(productId, new BigDecimal(amount), "test transaction");
	}
}
