package com.bank.transaction.application.port.in;

import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionCommand;
import com.bank.transaction.domain.TransactionUpdate;
import com.bank.transaction.domain.ProductReport;
import com.bank.transaction.domain.TransferCommand;
import com.bank.transaction.domain.TransferResult;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;
import java.time.Instant;
import java.util.List;

/**
 * Declares transaction operations exposed by the application.
 */
public interface TransactionUseCase {

	/**
	 * Streams all transaction records.
	 *
	 * @return all transactions
	 */
	Flowable<Transaction> findAll();

	/**
	 * Finds a transaction by identifier.
	 *
	 * @param id transaction identifier
	 * @return matching transaction
	 */
	Single<Transaction> findById(String id);

	/**
	 * Streams movements for a bank product.
	 *
	 * @param productId product identifier
	 * @return matching transactions
	 */
	Flowable<Transaction> findByProductId(String productId);

	Single<ProductReport> reportByProduct(String productId, Instant from, Instant until);

	Single<List<Transaction>> latestDebitCardMovements(String accountId);

	Single<List<Transaction>> latestCreditCardMovements(String creditCardId);

	/**
	 * Processes a deposit into an account.
	 *
	 * @param command transaction data
	 * @return persisted transaction
	 */
	Single<Transaction> deposit(TransactionCommand command);

	/**
	 * Processes a withdrawal from an account.
	 *
	 * @param command transaction data
	 * @return persisted transaction
	 */
	Single<Transaction> withdraw(TransactionCommand command);

	Single<TransferResult> transfer(TransferCommand command);

	/**
	 * Processes a payment towards a credit product.
	 *
	 * @param command transaction data
	 * @return persisted transaction
	 */
	Single<Transaction> payCredit(TransactionCommand command);

	/**
	 * Processes a consumption on a credit card.
	 *
	 * @param command transaction data
	 * @return persisted transaction
	 */
	Single<Transaction> consumeCard(TransactionCommand command);

	/**
	 * Updates a transaction and reconciles the associated product balance.
	 *
	 * @param id transaction identifier
	 * @param update requested changes
	 * @return updated transaction
	 */
	Single<Transaction> update(String id, TransactionUpdate update);

	/**
	 * Deletes a transaction and reverses its product balance effect.
	 *
	 * @param id transaction identifier
	 * @return completion signal
	 */
	Completable delete(String id);
}
