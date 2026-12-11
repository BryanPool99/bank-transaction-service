package com.bank.transaction.application.service;

import com.bank.transaction.application.exception.AccountServiceUnavailableException;
import com.bank.transaction.application.exception.CreditServiceUnavailableException;
import com.bank.transaction.application.exception.TransactionNotFoundException;
import com.bank.transaction.application.exception.AccountNotFoundException;
import com.bank.transaction.application.exception.TransactionRuleViolationException;
import com.bank.transaction.application.port.in.TransactionUseCase;
import com.bank.transaction.application.port.out.AccountProductPort;
import com.bank.transaction.application.port.out.CreditProductPort;
import com.bank.transaction.application.port.out.TransactionPersistencePort;
import com.bank.transaction.domain.AccountProduct;
import com.bank.transaction.domain.AccountType;
import com.bank.transaction.domain.CreditProduct;
import com.bank.transaction.domain.CreditType;
import com.bank.transaction.domain.ProductCategory;
import com.bank.transaction.domain.ProductReport;
import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionCommand;
import com.bank.transaction.domain.TransactionType;
import com.bank.transaction.domain.TransactionUpdate;
import com.bank.transaction.domain.TransferCommand;
import com.bank.transaction.domain.TransferResult;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.Duration;
import java.math.RoundingMode;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Processes transactions and coordinates balance changes with product services.
 */
@Service
public class TransactionService implements TransactionUseCase {

	private static final Logger log = LoggerFactory.getLogger(TransactionService.class);

	private final TransactionPersistencePort persistencePort;

	private final AccountProductPort accountProductPort;

	private final CreditProductPort creditProductPort;

	private final Clock clock;

	private final int freeMovementsPerMonth;

	private final BigDecimal commissionPerExcessMovement;

	private final BigDecimal vipMinimumAverageDailyBalance;

	/**
	 * Creates the transaction service with persistence, product, and clock ports.
	 *
	 * @param persistencePort transaction storage port
	 * @param accountProductPort Account Service adapter
	 * @param creditProductPort Credit Service adapter
	 * @param clock application clock
	 */
	public TransactionService(
			TransactionPersistencePort persistencePort,
			AccountProductPort accountProductPort,
			CreditProductPort creditProductPort,
			Clock clock) {
		this(persistencePort, accountProductPort, creditProductPort, clock,
				20, new BigDecimal("2.00"), new BigDecimal("500.00"));
	}

	@Autowired
	public TransactionService(
			TransactionPersistencePort persistencePort,
			AccountProductPort accountProductPort,
			CreditProductPort creditProductPort,
			Clock clock,
			@Value("${transaction.policy.free-movements-per-month:20}") int freeMovementsPerMonth,
			@Value("${transaction.policy.commission-per-excess-movement:2.00}")
			BigDecimal commissionPerExcessMovement,
			@Value("${transaction.policy.vip-minimum-average-daily-balance:500.00}")
			BigDecimal vipMinimumAverageDailyBalance) {
		this.persistencePort = persistencePort;
		this.accountProductPort = accountProductPort;
		this.creditProductPort = creditProductPort;
		this.clock = clock;
		if (freeMovementsPerMonth < 0
				|| commissionPerExcessMovement == null
				|| commissionPerExcessMovement.signum() < 0
				|| vipMinimumAverageDailyBalance == null
				|| vipMinimumAverageDailyBalance.signum() < 0) {
			throw new IllegalArgumentException("Transaction fee policy values must not be negative");
		}
		this.freeMovementsPerMonth = freeMovementsPerMonth;
		this.commissionPerExcessMovement = commissionPerExcessMovement;
		this.vipMinimumAverageDailyBalance = vipMinimumAverageDailyBalance;
	}

	/**
	 * Streams all transaction records.
	 *
	 * @return all transactions
	 */
	@Override
	public Flowable<Transaction> findAll() {
		return persistencePort.findAll()
				.doOnComplete(() -> log.debug("Completed transaction listing"));
	}

	/**
	 * Retrieves a transaction or signals that it does not exist.
	 *
	 * @param id transaction identifier
	 * @return the requested transaction
	 */
	@Override
	public Single<Transaction> findById(String id) {
		return persistencePort.findById(id)
				.switchIfEmpty(Maybe.error(new TransactionNotFoundException(id)))
				.toSingle();
	}

	/**
	 * Streams movements associated with a bank product.
	 *
	 * @param productId product identifier
	 * @return matching transactions
	 */
	@Override
	public Flowable<Transaction> findByProductId(String productId) {
		return persistencePort.findByProductId(productId);
	}

	@Override
	public Single<ProductReport> reportByProduct(String productId, Instant from, Instant until) {
		if (productId == null || productId.isBlank() || from == null || until == null || !from.isBefore(until)) {
			return Single.error(new TransactionRuleViolationException(
					"Product identifier and a valid half-open date interval are required"));
		}
		return persistencePort.findByProductId(productId)
				.toList()
				.flatMap(allTransactions -> {
					List<Transaction> transactions = allTransactions.stream()
							.filter(transaction -> !transaction.transactionDate().isBefore(from)
									&& transaction.transactionDate().isBefore(until))
							.toList();
					boolean accountProduct = allTransactions.stream()
							.anyMatch(transaction -> transaction.productCategory() == ProductCategory.ACCOUNT);
					if (!accountProduct) {
						return Single.just(toReport(productId, from, until, transactions, allTransactions, null));
					}
					return accountProductPort.findById(productId)
							.map(account -> toReport(
									productId, from, until, transactions, allTransactions, account))
							.onErrorResumeNext(failure -> failure instanceof AccountNotFoundException
									? Single.just(toReport(
											productId, from, until, transactions, allTransactions, null))
									: Single.error(failure));
				});
	}

	@Override
	public Single<List<Transaction>> latestDebitCardMovements(String accountId) {
		return accountProductPort.findById(accountId)
				.flatMap(ignored -> latestMovements(accountId));
	}

	@Override
	public Single<List<Transaction>> latestCreditCardMovements(String creditCardId) {
		return creditProductPort.findById(creditCardId)
				.flatMap(credit -> credit.creditType() == CreditType.CREDIT_CARD
						? latestMovements(creditCardId)
						: Single.error(new TransactionRuleViolationException(
								"Recent card movements require a credit card product")));
	}

	/**
	 * Processes an account deposit.
	 *
	 * @param command transaction data
	 * @return saved deposit record
	 */
	@Override
	public Single<Transaction> deposit(TransactionCommand command) {
		return createAccountMovement(command, TransactionType.DEPOSIT);
	}

	/**
	 * Processes an account withdrawal.
	 *
	 * @param command transaction data
	 * @return saved withdrawal record
	 */
	@Override
	public Single<Transaction> withdraw(TransactionCommand command) {
		return createAccountMovement(command, TransactionType.WITHDRAWAL);
	}

	@Override
	public Single<TransferResult> transfer(TransferCommand command) {
		if (command == null
				|| command.sourceAccountId() == null
				|| command.sourceAccountId().isBlank()
				|| command.destinationAccountId() == null
				|| command.destinationAccountId().isBlank()
				|| command.sourceAccountId().equals(command.destinationAccountId())
				|| command.amount() == null
				|| command.amount().signum() <= 0) {
			return Single.error(new TransactionRuleViolationException(
					"Transfer requires different account identifiers and a positive amount"));
		}

		return Single.zip(
						accountProductPort.findById(command.sourceAccountId()),
						accountProductPort.findById(command.destinationAccountId()),
						AccountPair::new)
				.flatMap(accounts -> validateAccountMovement(accounts.source())
						.andThen(validateAccountMovement(accounts.destination()))
						.andThen(Single.defer(() -> countCurrentMonthMovements(accounts.source().id())))
						.flatMap(count -> applyTransfer(command, accounts.source(), accounts.destination(),
								commissionForMovement(count))));
	}

	/**
	 * Processes a payment towards an existing credit debt.
	 *
	 * <p>When a source account is supplied the payment is funded from that account,
	 * which allows a customer to pay a third-party credit product.</p>
	 *
	 * @param command transaction data
	 * @return saved credit payment
	 */
	@Override
	public Single<Transaction> payCredit(TransactionCommand command) {
		if (command != null && command.sourceAccountId() != null && !command.sourceAccountId().isBlank()) {
			return payCreditFromAccount(command);
		}
		return createCreditMovement(command, TransactionType.CREDIT_PAYMENT);
	}

	/**
	 * Processes a consumption against a credit card's available balance.
	 *
	 * @param command transaction data
	 * @return saved card consumption
	 */
	@Override
	public Single<Transaction> consumeCard(TransactionCommand command) {
		return createCreditMovement(command, TransactionType.CARD_CONSUMPTION);
	}

	/**
	 * Updates a transaction and adjusts its product by the amount difference.
	 *
	 * @param id transaction identifier
	 * @param update requested changes
	 * @return updated transaction
	 */
	@Override
	public Single<Transaction> update(String id, TransactionUpdate update) {
		return findById(id)
				.flatMap(transaction -> updateTransaction(transaction, update))
				.doOnSuccess(transaction -> log.info("Updated transaction id={}", transaction.id()));
	}

	/**
	 * Reverses the product effect before deleting a transaction record.
	 *
	 * @param id transaction identifier
	 * @return completion signal
	 */
	@Override
	public Completable delete(String id) {
		return findById(id)
				.flatMapCompletable(this::deleteTransaction)
				.doOnComplete(() -> log.info("Deleted transaction id={}", id));
	}

	/**
	 * Loads the account, applies its restrictions, and persists the movement.
	 *
	 * @param command requested transaction data
	 * @param type deposit or withdrawal
	 * @return saved transaction
	 */
	private Single<Transaction> createAccountMovement(TransactionCommand command, TransactionType type) {
		TransactionRuleViolationException validationError = validateCommand(command);
		if (validationError != null) {
			return Single.error(validationError);
		}
		return accountProductPort.findById(command.productId())
				.flatMap(account -> validateAccountMovement(account)
						.andThen(Single.defer(() -> countCurrentMonthMovements(account.id())))
						.flatMap(count -> applyNewAccountMovement(
								command, account, type, commissionForMovement(count))));
	}

	/**
	 * Checks savings and fixed-term movement limits before processing a movement.
	 *
	 * @param account account product
	 * @param type requested movement type
	 * @return completion signal when the movement is allowed
	 */
	private Completable validateAccountMovement(AccountProduct account) {
		if (account.accountType() == null || account.balance() == null) {
			return Completable.error(new AccountServiceUnavailableException(
					"Account service returned an incomplete account"));
		}
		if (account.accountType() == AccountType.SAVINGS) {
			if (account.monthlyMovementLimit() == null || account.monthlyMovementLimit() < 1) {
				return Completable.error(new AccountServiceUnavailableException(
						"Savings account is missing its monthly movement limit"));
			}
			return countCurrentMonthMovements(account.id())
					.flatMapCompletable(count -> count >= account.monthlyMovementLimit()
							? Completable.error(new TransactionRuleViolationException(
									"Savings account monthly movement limit has been reached"))
							: Completable.complete());
		}
		if (account.accountType() == AccountType.FIXED_TERM) {
			if (account.allowedDayOfMonth() == null
					|| account.allowedDayOfMonth() < 1
					|| account.allowedDayOfMonth() > 31) {
				return Completable.error(new AccountServiceUnavailableException(
						"Fixed-term account is missing its allowed operation day"));
			}
			if (LocalDate.now(clock).getDayOfMonth() != account.allowedDayOfMonth()) {
				return Completable.error(new TransactionRuleViolationException(
						"Fixed-term movements are allowed only on the configured day of the month"));
			}
			return countCurrentMonthMovements(account.id())
					.flatMapCompletable(count -> count > 0
							? Completable.error(new TransactionRuleViolationException(
									"Fixed-term accounts allow only one movement per month"))
							: Completable.complete());
		}
		return Completable.complete();
	}

	private ProductReport toReport(
			String productId,
			Instant from,
			Instant until,
			List<Transaction> transactions,
			List<Transaction> allTransactions,
			AccountProduct account) {
		BigDecimal totalCredits = BigDecimal.ZERO;
		BigDecimal totalDebits = BigDecimal.ZERO;
		BigDecimal totalCommissions = BigDecimal.ZERO;
		for (Transaction transaction : transactions) {
			totalCommissions = totalCommissions.add(transaction.commission());
			switch (transaction.transactionType()) {
				case DEPOSIT, TRANSFER_IN, CREDIT_PAYMENT ->
					totalCredits = totalCredits.add(transaction.amount());
				case WITHDRAWAL, TRANSFER_OUT, CARD_CONSUMPTION, CREDIT_PAYMENT_DEBIT ->
					totalDebits = totalDebits.add(transaction.amount());
			}
		}
		List<Transaction> newestFirst = transactions.stream()
				.sorted(Comparator.comparing(Transaction::transactionDate).reversed())
				.toList();
		BigDecimal averageDailyBalance = account == null
				? null
				: calculateAverageDailyBalance(account, from, until, allTransactions);
		BigDecimal minimumAverageDailyBalance = account != null
				&& account.customerSegment() == com.bank.transaction.domain.CustomerSegment.VIP
						? vipMinimumAverageDailyBalance
						: null;
		Boolean meetsVipAverageBalance = minimumAverageDailyBalance == null || averageDailyBalance == null
				? null
				: averageDailyBalance.compareTo(minimumAverageDailyBalance) >= 0;
		return new ProductReport(
				productId,
				from,
				until,
				newestFirst,
				totalCredits,
				totalDebits,
				totalCommissions,
				averageDailyBalance,
				minimumAverageDailyBalance,
				meetsVipAverageBalance);
	}

	private BigDecimal calculateAverageDailyBalance(
			AccountProduct account,
			Instant from,
			Instant until,
			List<Transaction> transactions) {
		if (account.openedAt().equals(Instant.EPOCH)) {
			return null;
		}

		List<BalanceChange> changes = new java.util.ArrayList<>();
		changes.add(new BalanceChange(account.openedAt(), account.openingBalance()));
		for (Transaction transaction : transactions) {
			if (transaction.productCategory() == ProductCategory.ACCOUNT) {
				changes.add(new BalanceChange(
						transaction.transactionDate(), accountBalanceChange(transaction)));
			}
		}
		changes.sort(Comparator.comparing(BalanceChange::at));

		BigDecimal balance = BigDecimal.ZERO;
		BigDecimal weightedBalance = BigDecimal.ZERO;
		Instant cursor = from;
		for (BalanceChange change : changes) {
			if (!change.at().isAfter(from)) {
				balance = balance.add(change.amount());
				continue;
			}
			if (!change.at().isBefore(until)) {
				break;
			}
			weightedBalance = weightedBalance.add(
					balance.multiply(durationSeconds(cursor, change.at())));
			cursor = change.at();
			balance = balance.add(change.amount());
		}
		weightedBalance = weightedBalance.add(balance.multiply(durationSeconds(cursor, until)));
		return weightedBalance.divide(durationSeconds(from, until), 2, RoundingMode.HALF_UP);
	}

	private BigDecimal accountBalanceChange(Transaction transaction) {
		return switch (transaction.transactionType()) {
			case DEPOSIT -> transaction.amount().subtract(transaction.commission());
			case WITHDRAWAL, TRANSFER_OUT -> transaction.amount().add(transaction.commission()).negate();
			case CREDIT_PAYMENT_DEBIT -> transaction.amount().add(transaction.commission()).negate();
			case TRANSFER_IN -> transaction.amount();
			case CREDIT_PAYMENT, CARD_CONSUMPTION -> BigDecimal.ZERO;
		};
	}

	private BigDecimal durationSeconds(Instant start, Instant end) {
		Duration duration = Duration.between(start, end);
		return BigDecimal.valueOf(duration.getSeconds())
				.add(BigDecimal.valueOf(duration.getNano(), 9));
	}

	private Single<List<Transaction>> latestMovements(String productId) {
		return persistencePort.findByProductId(productId)
				.toList()
				.map(transactions -> transactions.stream()
						.sorted(Comparator.comparing(Transaction::transactionDate).reversed())
						.limit(10)
						.toList());
	}

	private BigDecimal commissionForMovement(long completedMovementsThisMonth) {
		return completedMovementsThisMonth >= freeMovementsPerMonth
				? commissionPerExcessMovement
				: BigDecimal.ZERO;
	}

	private Single<TransferResult> applyTransfer(
			TransferCommand command,
			AccountProduct source,
			AccountProduct destination,
			BigDecimal commission) {
		BigDecimal totalDebit = command.amount().add(commission);
		if (source.balance().compareTo(totalDebit) < 0) {
			return Single.error(new TransactionRuleViolationException("Insufficient account funds"));
		}

		BigDecimal sourceBalance = source.balance().subtract(totalDebit);
		BigDecimal destinationBalance = destination.balance().add(command.amount());
		String transferId = UUID.randomUUID().toString().replace("-", "");
		Transaction debit = new Transaction(
				UUID.randomUUID().toString().replace("-", ""),
				source.id(),
				ProductCategory.ACCOUNT,
				TransactionType.TRANSFER_OUT,
				command.amount(),
				command.description(),
				clock.instant(),
				commission,
				transferId);
		Transaction credit = new Transaction(
				UUID.randomUUID().toString().replace("-", ""),
				destination.id(),
				ProductCategory.ACCOUNT,
				TransactionType.TRANSFER_IN,
				command.amount(),
				command.description(),
				clock.instant(),
				BigDecimal.ZERO,
				transferId);

		Completable restoreBalances = restoreBalances(source, destination);
		Completable updateBalances = accountProductPort.updateBalance(source.id(), sourceBalance)
				.andThen(accountProductPort.updateBalance(destination.id(), destinationBalance))
				.onErrorResumeNext(failure -> restoreBalances
						.onErrorResumeNext(restoreFailure -> {
							failure.addSuppressed(restoreFailure);
							return Completable.complete();
						})
						.andThen(Completable.error(failure)));

		return updateBalances.andThen(compensateOnFailure(
				saveTransferRecords(debit, credit, transferId, commission),
				restoreBalances));
	}

	private Single<TransferResult> saveTransferRecords(
			Transaction debit,
			Transaction credit,
			String transferId,
			BigDecimal commission) {
		return persistencePort.save(debit)
				.flatMap(savedDebit -> persistencePort.save(credit)
						.map(savedCredit -> new TransferResult(transferId, savedDebit, savedCredit, commission))
						.onErrorResumeNext(failure -> persistencePort.deleteById(savedDebit.id())
								.onErrorResumeNext(cleanupFailure -> {
									failure.addSuppressed(cleanupFailure);
									return Completable.complete();
								})
								.andThen(Single.error(failure))));
	}

	private Completable restoreBalances(AccountProduct source, AccountProduct destination) {
		return Completable.mergeArray(
				accountProductPort.updateBalance(source.id(), source.balance()),
				accountProductPort.updateBalance(destination.id(), destination.balance()));
	}

	/**
	 * Counts account movements from the start of this month to the next month.
	 *
	 * @param accountId account identifier
	 * @return count of deposits and withdrawals in the current month
	 */
	private Single<Long> countCurrentMonthMovements(String accountId) {
		LocalDate monthStart = LocalDate.now(clock).withDayOfMonth(1);
		Instant from = monthStart.atStartOfDay(clock.getZone()).toInstant();
		Instant until = monthStart.plusMonths(1).atStartOfDay(clock.getZone()).toInstant();
		return persistencePort.countAccountMovements(accountId, from, until);
	}

	/**
	 * Calculates and applies a deposit or withdrawal to an account.
	 *
	 * @param command transaction data
	 * @param account loaded account
	 * @param type movement type
	 * @return persisted transaction
	 */
	private Single<Transaction> applyNewAccountMovement(
			TransactionCommand command,
			AccountProduct account,
			TransactionType type,
			BigDecimal commission) {
		BigDecimal newBalance = type == TransactionType.DEPOSIT
				? account.balance().add(command.amount()).subtract(commission)
				: account.balance().subtract(command.amount()).subtract(commission);
		if (newBalance.signum() < 0) {
			return Single.error(new TransactionRuleViolationException("Insufficient account funds"));
		}

		Transaction transaction = createTransaction(command, type, commission, null);
		return accountProductPort.updateBalance(account.id(), newBalance)
				.andThen(compensateOnFailure(
						persistencePort.save(transaction),
						applyProductEffect(
								transaction, command.amount().negate(), transaction.commission())));
	}

	/**
	 * Loads a credit product and validates a payment or card consumption.
	 *
	 * @param command requested transaction data
	 * @param type credit payment or card consumption
	 * @return saved credit transaction
	 */
	private Single<Transaction> createCreditMovement(TransactionCommand command, TransactionType type) {
		TransactionRuleViolationException validationError = validateCommand(command);
		if (validationError != null) {
			return Single.error(validationError);
		}
		return creditProductPort.findById(command.productId())
				.flatMap(credit -> applyNewCreditMovement(command, credit, type));
	}

	/**
	 * Validates a credit operation, updates the credit, and saves its transaction.
	 *
	 * @param command transaction data
	 * @param credit loaded credit product
	 * @param type credit operation type
	 * @return saved transaction
	 */
	private Single<Transaction> applyNewCreditMovement(
			TransactionCommand command,
			CreditProduct credit,
			TransactionType type) {
		if (credit.creditType() == null
				|| credit.availableBalance() == null
				|| credit.outstandingDebt() == null
				|| credit.creditLimit() == null) {
			return Single.error(new CreditServiceUnavailableException(
					"Credit service returned an incomplete credit product"));
		}

		BigDecimal newAvailableBalance;
		BigDecimal newOutstandingDebt;
		if (type == TransactionType.CREDIT_PAYMENT) {
			if (command.amount().compareTo(credit.outstandingDebt()) > 0) {
				return Single.error(new TransactionRuleViolationException(
						"Credit payment must not exceed the outstanding debt"));
			}
			newAvailableBalance = credit.availableBalance().add(command.amount());
			newOutstandingDebt = credit.outstandingDebt().subtract(command.amount());
		} else {
			if (credit.creditType() != CreditType.CREDIT_CARD) {
				return Single.error(new TransactionRuleViolationException(
						"Card consumptions require a credit card product"));
			}
			if (command.amount().compareTo(credit.availableBalance()) > 0) {
				return Single.error(new TransactionRuleViolationException(
						"Card consumption exceeds the available credit"));
			}
			newAvailableBalance = credit.availableBalance().subtract(command.amount());
			newOutstandingDebt = credit.outstandingDebt().add(command.amount());
		}

		Transaction transaction = createTransaction(command, type);
		return creditProductPort.updateBalances(credit.id(), newAvailableBalance, newOutstandingDebt)
				.andThen(compensateOnFailure(
						persistencePort.save(transaction),
						applyProductEffect(transaction, command.amount().negate())));
	}

	/**
	 * Funds a third-party credit payment from the payer's account.
	 *
	 * @param command transaction data including the source account
	 * @return saved credit payment
	 */
	private Single<Transaction> payCreditFromAccount(TransactionCommand command) {
		TransactionRuleViolationException validationError = validateCommand(command);
		if (validationError != null) {
			return Single.error(validationError);
		}
		if (command.sourceAccountId().equals(command.productId())) {
			return Single.error(new TransactionRuleViolationException(
					"Source account and credit product must be different"));
		}
		return Single.zip(
						creditProductPort.findById(command.productId()),
						accountProductPort.findById(command.sourceAccountId()),
						CreditAccountPair::new)
				.flatMap(pair -> validateAccountMovement(pair.account())
						.andThen(Single.defer(() -> countCurrentMonthMovements(pair.account().id())))
						.flatMap(count -> applyThirdPartyPayment(
								command, pair.credit(), pair.account(), commissionForMovement(count))));
	}

	/**
	 * Validates the payer balance and credit debt, then moves the funds and records both movements.
	 *
	 * @param command transaction data
	 * @param credit target credit product
	 * @param account payer account
	 * @param commission movement commission charged to the payer account
	 * @return saved credit payment
	 */
	private Single<Transaction> applyThirdPartyPayment(
			TransactionCommand command,
			CreditProduct credit,
			AccountProduct account,
			BigDecimal commission) {
		if (credit.creditType() == null
				|| credit.availableBalance() == null
				|| credit.outstandingDebt() == null
				|| credit.creditLimit() == null) {
			return Single.error(new CreditServiceUnavailableException(
					"Credit service returned an incomplete credit product"));
		}
		if (command.amount().compareTo(credit.outstandingDebt()) > 0) {
			return Single.error(new TransactionRuleViolationException(
					"Credit payment must not exceed the outstanding debt"));
		}
		BigDecimal totalDebit = command.amount().add(commission);
		if (account.balance().compareTo(totalDebit) < 0) {
			return Single.error(new TransactionRuleViolationException("Insufficient account funds"));
		}
		BigDecimal newAccountBalance = account.balance().subtract(totalDebit);
		BigDecimal newAvailableBalance = credit.availableBalance().add(command.amount());
		BigDecimal newOutstandingDebt = credit.outstandingDebt().subtract(command.amount());

		String paymentId = UUID.randomUUID().toString().replace("-", "");
		Transaction accountDebit = new Transaction(
				UUID.randomUUID().toString().replace("-", ""),
				account.id(),
				ProductCategory.ACCOUNT,
				TransactionType.CREDIT_PAYMENT_DEBIT,
				command.amount(),
				command.description(),
				clock.instant(),
				commission,
				paymentId);
		Transaction creditPayment = new Transaction(
				UUID.randomUUID().toString().replace("-", ""),
				credit.id(),
				ProductCategory.CREDIT,
				TransactionType.CREDIT_PAYMENT,
				command.amount(),
				command.description(),
				clock.instant(),
				BigDecimal.ZERO,
				paymentId);

		Completable restore = restoreThirdPartyBalances(account, credit);
		Completable updateBalances = accountProductPort.updateBalance(account.id(), newAccountBalance)
				.andThen(creditProductPort.updateBalances(
						credit.id(), newAvailableBalance, newOutstandingDebt))
				.onErrorResumeNext(failure -> restore
						.onErrorResumeNext(restoreFailure -> {
							failure.addSuppressed(restoreFailure);
							return Completable.complete();
						})
						.andThen(Completable.error(failure)));

		return updateBalances.andThen(compensateOnFailure(
				saveThirdPartyRecords(accountDebit, creditPayment),
				restore));
	}

	/**
	 * Persists the payer debit and the credit payment, removing the debit if the payment fails.
	 *
	 * @param accountDebit payer account movement
	 * @param creditPayment credit payment movement
	 * @return saved credit payment
	 */
	private Single<Transaction> saveThirdPartyRecords(
			Transaction accountDebit,
			Transaction creditPayment) {
		return persistencePort.save(accountDebit)
				.flatMap(savedDebit -> persistencePort.save(creditPayment)
						.onErrorResumeNext(failure -> persistencePort.deleteById(savedDebit.id())
								.onErrorResumeNext(cleanupFailure -> {
									failure.addSuppressed(cleanupFailure);
									return Completable.complete();
								})
								.andThen(Single.error(failure))));
	}

	/**
	 * Restores the payer account balance and the credit balances.
	 *
	 * @param account payer account before the payment
	 * @param credit credit product before the payment
	 * @return completion signal
	 */
	private Completable restoreThirdPartyBalances(AccountProduct account, CreditProduct credit) {
		return Completable.mergeArray(
				accountProductPort.updateBalance(account.id(), account.balance()),
				creditProductPort.updateBalances(
						credit.id(), credit.availableBalance(), credit.outstandingDebt()));
	}

	/**
	 * Applies an amount change to the associated product before saving the record.
	 *
	 * @param transaction existing transaction
	 * @param update requested changes
	 * @return updated transaction
	 */
	private Single<Transaction> updateTransaction(Transaction transaction, TransactionUpdate update) {
		if (isLinked(transaction)) {
			return Single.error(new TransactionRuleViolationException(
					"Linked records cannot be changed independently"));
		}
		Transaction updated = transaction.apply(update);
		BigDecimal amountDifference = updated.amount().subtract(transaction.amount());
		if (amountDifference.signum() == 0) {
			return persistencePort.save(updated);
		}
		return applyProductEffect(transaction, amountDifference)
				.andThen(compensateOnFailure(
						persistencePort.save(updated),
						applyProductEffect(transaction, amountDifference.negate())));
	}

	/**
	 * Reverses the product balance effect before deleting the transaction record.
	 *
	 * @param transaction transaction to remove
	 * @return completion signal
	 */
	private Completable deleteTransaction(Transaction transaction) {
		if (isLinked(transaction)) {
			return Completable.error(new TransactionRuleViolationException(
					"Linked records cannot be deleted independently"));
		}
		return applyProductEffect(transaction, transaction.amount().negate(), transaction.commission())
				.andThen(compensateCompletionOnFailure(
						persistencePort.deleteById(transaction.id()),
						applyProductEffect(
								transaction, transaction.amount(), transaction.commission().negate())));
	}

	/**
	 * Applies an amount delta according to the original transaction type.
	 *
	 * @param transaction transaction whose effect is being adjusted
	 * @param amountDelta positive to increase the transaction amount, negative to reverse it
	 * @return completion signal after the external product update
	 */
	private Completable applyProductEffect(Transaction transaction, BigDecimal amountDelta) {
		return applyProductEffect(transaction, amountDelta, BigDecimal.ZERO);
	}

	private Completable applyProductEffect(
			Transaction transaction,
			BigDecimal amountDelta,
			BigDecimal commissionAdjustment) {
		return switch (transaction.transactionType()) {
			case DEPOSIT -> accountProductPort.findById(transaction.productId())
					.flatMapCompletable(account -> updateAccountBalance(
							account, account.balance().add(amountDelta).add(commissionAdjustment)));
			case WITHDRAWAL -> accountProductPort.findById(transaction.productId())
					.flatMapCompletable(account -> updateAccountBalance(
							account, account.balance().subtract(amountDelta).add(commissionAdjustment)));
			case TRANSFER_IN -> accountProductPort.findById(transaction.productId())
					.flatMapCompletable(account -> updateAccountBalance(
							account, account.balance().add(amountDelta).add(commissionAdjustment)));
			case TRANSFER_OUT -> accountProductPort.findById(transaction.productId())
					.flatMapCompletable(account -> updateAccountBalance(
							account, account.balance().subtract(amountDelta).add(commissionAdjustment)));
			case CREDIT_PAYMENT_DEBIT -> accountProductPort.findById(transaction.productId())
					.flatMapCompletable(account -> updateAccountBalance(
							account, account.balance().subtract(amountDelta).add(commissionAdjustment)));
			case CREDIT_PAYMENT -> creditProductPort.findById(transaction.productId())
					.flatMapCompletable(credit -> updateCreditBalances(
							credit,
							credit.availableBalance().add(amountDelta),
							credit.outstandingDebt().subtract(amountDelta)));
			case CARD_CONSUMPTION -> creditProductPort.findById(transaction.productId())
					.flatMapCompletable(credit -> updateCreditBalances(
							credit,
							credit.availableBalance().subtract(amountDelta),
							credit.outstandingDebt().add(amountDelta)));
		};
	}

	/**
	 * Validates and sends an account balance update to Account Service.
	 *
	 * @param account loaded account
	 * @param newBalance proposed account balance
	 * @return completion signal
	 */
	private Completable updateAccountBalance(AccountProduct account, BigDecimal newBalance) {
		if (account.balance() == null || newBalance.signum() < 0) {
			return Completable.error(new TransactionRuleViolationException(
					"Account balance cannot become negative"));
		}
		return accountProductPort.updateBalance(account.id(), newBalance);
	}

	/**
	 * Validates and sends credit balance changes to Credit Service.
	 *
	 * @param credit loaded credit product
	 * @param availableBalance proposed available balance
	 * @param outstandingDebt proposed debt
	 * @return completion signal
	 */
	private Completable updateCreditBalances(
			CreditProduct credit,
			BigDecimal availableBalance,
			BigDecimal outstandingDebt) {
		if (credit.creditLimit() == null
				|| availableBalance.signum() < 0
				|| outstandingDebt.signum() < 0
				|| availableBalance.add(outstandingDebt).compareTo(credit.creditLimit()) > 0) {
			return Completable.error(new TransactionRuleViolationException(
					"Credit balance change violates the product's credit limit"));
		}
		return creditProductPort.updateBalances(credit.id(), availableBalance, outstandingDebt);
	}

	/**
	 * Attempts to restore a product when saving a transaction record fails.
	 *
	 * @param operation transaction persistence operation
	 * @param compensation product balance rollback
	 * @param <T> result type
	 * @return operation result, or the original failure with rollback failure suppressed
	 */
	private <T> Single<T> compensateOnFailure(Single<T> operation, Completable compensation) {
		return operation.onErrorResumeNext(originalFailure -> compensation
				.onErrorResumeNext(compensationFailure -> {
					originalFailure.addSuppressed(compensationFailure);
					return Completable.complete();
				})
				.andThen(Single.<T>error(originalFailure)));
	}

	/**
	 * Attempts to restore a product when deleting a transaction record fails.
	 *
	 * @param operation transaction deletion
	 * @param compensation product balance rollback
	 * @return completion, or the original failure with rollback failure suppressed
	 */
	private Completable compensateCompletionOnFailure(Completable operation, Completable compensation) {
		return operation.onErrorResumeNext(originalFailure -> compensation
				.onErrorResumeNext(compensationFailure -> {
					originalFailure.addSuppressed(compensationFailure);
					return Completable.complete();
				})
				.andThen(Completable.error(originalFailure)));
	}

	/**
	 * Validates command fields before any downstream call.
	 *
	 * @param command requested transaction data
	 * @return validation error, or null when valid
	 */
	private TransactionRuleViolationException validateCommand(TransactionCommand command) {
		if (command == null || command.productId() == null || command.productId().isBlank()) {
			return new TransactionRuleViolationException("Product identifier is required");
		}
		if (command.amount() == null || command.amount().signum() <= 0) {
			return new TransactionRuleViolationException("Transaction amount must be greater than zero");
		}
		return null;
	}

	/**
	 * Creates a transaction record using the injected clock.
	 *
	 * @param command transaction details
	 * @param type transaction type
	 * @return validated transaction
	 */
	private Transaction createTransaction(TransactionCommand command, TransactionType type) {
		return createTransaction(command, type, BigDecimal.ZERO, null);
	}

	private Transaction createTransaction(
			TransactionCommand command,
			TransactionType type,
			BigDecimal commission,
			String transferId) {
		return new Transaction(
				UUID.randomUUID().toString().replace("-", ""),
				command.productId(),
				type.productCategory(),
				type,
				command.amount(),
				command.description(),
				clock.instant(),
				commission,
				transferId);
	}

	private boolean isLinked(Transaction transaction) {
		TransactionType type = transaction.transactionType();
		boolean transfer = type == TransactionType.TRANSFER_IN
				|| type == TransactionType.TRANSFER_OUT;
		boolean payment = type == TransactionType.CREDIT_PAYMENT
				|| type == TransactionType.CREDIT_PAYMENT_DEBIT;
		return transfer || (payment && transaction.transferId() != null
				&& !transaction.transferId().isBlank());
	}

	private record AccountPair(AccountProduct source, AccountProduct destination) {
	}

	private record CreditAccountPair(CreditProduct credit, AccountProduct account) {
	}

	private record BalanceChange(Instant at, BigDecimal amount) {
	}
}
