package com.bank.transaction.application.service;

import com.bank.transaction.application.exception.AccountNotFoundException;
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
import com.bank.transaction.domain.CustomerSegment;
import com.bank.transaction.domain.ProductCategory;
import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionCommand;
import com.bank.transaction.domain.TransactionType;
import com.bank.transaction.domain.TransferCommand;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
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
		when(persistencePort.countAccountMovements(eq("account-1"), any(), any())).thenReturn(Single.just(0L));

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
		when(persistencePort.countAccountMovements(eq("account-1"), any(), any())).thenReturn(Single.just(0L));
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

	@Test
	void depositChargesCommissionAfterMonthlyFreeMovements() {
		AccountProduct account = new AccountProduct(
				"account-1", AccountType.CHECKING, new BigDecimal("100.00"), null, null);
		when(accountProductPort.findById("account-1")).thenReturn(Single.just(account));
		when(persistencePort.countAccountMovements(eq("account-1"), any(), any())).thenReturn(Single.just(20L));
		when(accountProductPort.updateBalance("account-1", new BigDecimal("123.00")))
				.thenReturn(Completable.complete());
		when(persistencePort.save(any(Transaction.class)))
				.thenAnswer(invocation -> Single.just(invocation.getArgument(0)));

		transactionService.deposit(command("account-1", "25.00"))
				.test()
				.assertValue(transaction -> transaction.amount().compareTo(new BigDecimal("25.00")) == 0
						&& transaction.commission().compareTo(new BigDecimal("2.00")) == 0)
				.assertComplete()
				.assertNoErrors();
		verify(accountProductPort).updateBalance("account-1", new BigDecimal("123.00"));
	}

	@Test
	void transferUpdatesBothAccountsAndPersistsLinkedMovements() {
		AccountProduct source = new AccountProduct(
				"source", AccountType.CHECKING, new BigDecimal("100.00"), null, null);
		AccountProduct destination = new AccountProduct(
				"destination", AccountType.CHECKING, new BigDecimal("50.00"), null, null);
		when(accountProductPort.findById("source")).thenReturn(Single.just(source));
		when(accountProductPort.findById("destination")).thenReturn(Single.just(destination));
		when(persistencePort.countAccountMovements(eq("source"), any(), any())).thenReturn(Single.just(0L));
		when(accountProductPort.updateBalance("source", new BigDecimal("75.00")))
				.thenReturn(Completable.complete());
		when(accountProductPort.updateBalance("destination", new BigDecimal("75.00")))
				.thenReturn(Completable.complete());
		when(persistencePort.save(any(Transaction.class)))
				.thenAnswer(invocation -> Single.just(invocation.getArgument(0)));

		transactionService.transfer(new TransferCommand("source", "destination",
						new BigDecimal("25.00"), "own transfer"))
				.test()
				.assertValue(result -> result.debit().transactionType() == TransactionType.TRANSFER_OUT
						&& result.credit().transactionType() == TransactionType.TRANSFER_IN
						&& result.debit().transferId().equals(result.credit().transferId())
						&& result.commission().signum() == 0)
				.assertComplete()
				.assertNoErrors();

		verify(accountProductPort).updateBalance("source", new BigDecimal("75.00"));
		verify(accountProductPort).updateBalance("destination", new BigDecimal("75.00"));
	}

	@Test
	void productReportFiltersHalfOpenRangeAndAggregatesCommissions() {
		Instant from = Instant.parse("2026-03-01T00:00:00Z");
		Instant until = Instant.parse("2026-04-01T00:00:00Z");
		Transaction included = new Transaction(
				"tx-1", "account-1", ProductCategory.ACCOUNT, TransactionType.DEPOSIT,
				new BigDecimal("100.00"), "deposit", Instant.parse("2026-03-15T10:00:00Z"),
				new BigDecimal("2.00"), null);
		Transaction excluded = new Transaction(
				"tx-2", "account-1", ProductCategory.ACCOUNT, TransactionType.WITHDRAWAL,
				new BigDecimal("20.00"), "withdrawal", until);
		when(persistencePort.findByProductId("account-1"))
				.thenReturn(Flowable.fromIterable(List.of(included, excluded)));
		when(accountProductPort.findById("account-1"))
				.thenReturn(Single.error(new AccountNotFoundException("account-1")));

		transactionService.reportByProduct("account-1", from, until)
				.test()
				.assertValue(report -> report.transactions().size() == 1
						&& report.totalCredits().compareTo(new BigDecimal("100.00")) == 0
						&& report.totalDebits().signum() == 0
						&& report.totalCommissions().compareTo(new BigDecimal("2.00")) == 0)
				.assertComplete()
				.assertNoErrors();
	}

	@Test
	void productReportCalculatesVipTimeWeightedAverageBalance() {
		Instant from = Instant.parse("2026-03-01T00:00:00Z");
		Instant until = Instant.parse("2026-04-01T00:00:00Z");
		Instant openedAt = Instant.parse("2026-02-01T00:00:00Z");
		Transaction deposit = new Transaction(
				"tx-1", "account-1", ProductCategory.ACCOUNT, TransactionType.DEPOSIT,
				new BigDecimal("300.00"), "deposit", Instant.parse("2026-03-16T00:00:00Z"));
		when(persistencePort.findByProductId("account-1")).thenReturn(Flowable.just(deposit));
		when(accountProductPort.findById("account-1")).thenReturn(Single.just(new AccountProduct(
				"account-1",
				AccountType.SAVINGS,
				new BigDecimal("1300.00"),
				10,
				null,
				CustomerSegment.VIP,
				new BigDecimal("1000.00"),
				openedAt)));

		transactionService.reportByProduct("account-1", from, until)
				.test()
				.assertValue(report -> report.averageDailyBalance().compareTo(new BigDecimal("1154.84")) == 0
						&& report.minimumAverageDailyBalance().compareTo(new BigDecimal("500.00")) == 0
						&& Boolean.TRUE.equals(report.meetsVipAverageBalance()))
				.assertComplete()
				.assertNoErrors();
	}

	/**
	 * Rejects a payment larger than the credit product's outstanding debt.
	 */
	@Test
	void creditPaymentCannotExceedOutstandingDebt() {		CreditProduct credit = new CreditProduct(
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
	 * Debits the payer account and records both legs of a third-party credit payment.
	 */
	@Test
	void thirdPartyCreditPaymentDebitsSourceAccountAndUpdatesCredit() {
		CreditProduct credit = new CreditProduct(
				"credit-2",
				CreditType.PERSONAL,
				new BigDecimal("1000.00"),
				new BigDecimal("500.00"),
				new BigDecimal("500.00"));
		AccountProduct account = new AccountProduct(
				"payer-account", AccountType.CHECKING, new BigDecimal("200.00"), null, null);
		when(creditProductPort.findById("credit-2")).thenReturn(Single.just(credit));
		when(accountProductPort.findById("payer-account")).thenReturn(Single.just(account));
		when(persistencePort.countAccountMovements(eq("payer-account"), any(), any()))
				.thenReturn(Single.just(0L));
		when(accountProductPort.updateBalance(eq("payer-account"), any(BigDecimal.class)))
				.thenReturn(Completable.complete());
		when(creditProductPort.updateBalances(eq("credit-2"), any(BigDecimal.class), any(BigDecimal.class)))
				.thenReturn(Completable.complete());
		when(persistencePort.save(any(Transaction.class)))
				.thenAnswer(invocation -> Single.just(invocation.getArgument(0)));

		transactionService.payCredit(new TransactionCommand(
						"credit-2", new BigDecimal("100.00"), "third party payment", "payer-account"))
				.test()
				.assertValue(transaction -> transaction.transactionType() == TransactionType.CREDIT_PAYMENT
						&& "credit-2".equals(transaction.productId())
						&& transaction.transferId() != null)
				.assertComplete()
				.assertNoErrors();

		verify(accountProductPort).updateBalance("payer-account", new BigDecimal("100.00"));
		verify(creditProductPort).updateBalances(
				"credit-2", new BigDecimal("600.00"), new BigDecimal("400.00"));
		ArgumentCaptor<Transaction> saved = ArgumentCaptor.forClass(Transaction.class);
		verify(persistencePort, Mockito.times(2)).save(saved.capture());
		org.junit.jupiter.api.Assertions.assertTrue(saved.getAllValues().stream()
				.anyMatch(transaction -> transaction.transactionType() == TransactionType.CREDIT_PAYMENT_DEBIT
						&& "payer-account".equals(transaction.productId())));
	}

	/**
	 * Rejects a third-party payment when the payer account has insufficient funds.
	 */
	@Test
	void thirdPartyCreditPaymentRejectsInsufficientAccountFunds() {
		CreditProduct credit = new CreditProduct(
				"credit-2",
				CreditType.PERSONAL,
				new BigDecimal("1000.00"),
				new BigDecimal("500.00"),
				new BigDecimal("500.00"));
		AccountProduct account = new AccountProduct(
				"payer-account", AccountType.CHECKING, new BigDecimal("50.00"), null, null);
		when(creditProductPort.findById("credit-2")).thenReturn(Single.just(credit));
		when(accountProductPort.findById("payer-account")).thenReturn(Single.just(account));
		when(persistencePort.countAccountMovements(eq("payer-account"), any(), any()))
				.thenReturn(Single.just(0L));

		assertThrows(
				TransactionRuleViolationException.class,
				() -> transactionService.payCredit(new TransactionCommand(
						"credit-2", new BigDecimal("100.00"), "third party payment", "payer-account"))
						.blockingGet());

		verify(accountProductPort, never()).updateBalance(anyString(), any(BigDecimal.class));
		verify(creditProductPort, never()).updateBalances(
				anyString(), any(BigDecimal.class), any(BigDecimal.class));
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
