package com.bank.transaction.application.service;

import com.bank.transaction.application.exception.AccountServiceUnavailableException;
import com.bank.transaction.application.exception.CreditServiceUnavailableException;
import com.bank.transaction.application.exception.TransactionNotFoundException;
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
import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionCommand;
import com.bank.transaction.domain.TransactionType;
import com.bank.transaction.domain.TransactionUpdate;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;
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
		this.persistencePort = persistencePort;
		this.accountProductPort = accountProductPort;
		this.creditProductPort = creditProductPort;
		this.clock = clock;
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

	/**
	 * Processes a payment towards an existing credit debt.
	 *
	 * @param command transaction data
	 * @return saved credit payment
	 */
	@Override
	public Single<Transaction> payCredit(TransactionCommand command) {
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
						.andThen(Single.defer(() -> applyNewAccountMovement(command, account, type))));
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
			TransactionType type) {
		BigDecimal newBalance = type == TransactionType.DEPOSIT
				? account.balance().add(command.amount())
				: account.balance().subtract(command.amount());
		if (newBalance.signum() < 0) {
			return Single.error(new TransactionRuleViolationException("Insufficient account funds"));
		}

		Transaction transaction = createTransaction(command, type);
		return accountProductPort.updateBalance(account.id(), newBalance)
				.andThen(compensateOnFailure(
						persistencePort.save(transaction),
						applyProductEffect(transaction, command.amount().negate())));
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
	 * Applies an amount change to the associated product before saving the record.
	 *
	 * @param transaction existing transaction
	 * @param update requested changes
	 * @return updated transaction
	 */
	private Single<Transaction> updateTransaction(Transaction transaction, TransactionUpdate update) {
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
		return applyProductEffect(transaction, transaction.amount().negate())
				.andThen(compensateCompletionOnFailure(
						persistencePort.deleteById(transaction.id()),
						applyProductEffect(transaction, transaction.amount())));
	}

	/**
	 * Applies an amount delta according to the original transaction type.
	 *
	 * @param transaction transaction whose effect is being adjusted
	 * @param amountDelta positive to increase the transaction amount, negative to reverse it
	 * @return completion signal after the external product update
	 */
	private Completable applyProductEffect(Transaction transaction, BigDecimal amountDelta) {
		return switch (transaction.transactionType()) {
			case DEPOSIT -> accountProductPort.findById(transaction.productId())
					.flatMapCompletable(account -> updateAccountBalance(
							account, account.balance().add(amountDelta)));
			case WITHDRAWAL -> accountProductPort.findById(transaction.productId())
					.flatMapCompletable(account -> updateAccountBalance(
							account, account.balance().subtract(amountDelta)));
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
		return new Transaction(
				UUID.randomUUID().toString().replace("-", ""),
				command.productId(),
				type.productCategory(),
				type,
				command.amount(),
				command.description(),
				clock.instant());
	}
}
