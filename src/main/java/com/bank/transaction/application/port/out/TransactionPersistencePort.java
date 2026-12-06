package com.bank.transaction.application.port.out;

import com.bank.transaction.domain.Transaction;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Single;
import java.time.Instant;

/**
 * Defines transaction storage operations required by the application.
 */
public interface TransactionPersistencePort {

	/**
	 * Stores a transaction record.
	 *
	 * @param transaction transaction to persist
	 * @return persisted transaction
	 */
	Single<Transaction> save(Transaction transaction);

	/**
	 * Streams all transaction records.
	 *
	 * @return all transactions
	 */
	Flowable<Transaction> findAll();

	/**
	 * Finds a transaction record by identifier.
	 *
	 * @param id transaction identifier
	 * @return matching transaction or empty
	 */
	Maybe<Transaction> findById(String id);

	/**
	 * Streams transactions associated with a product.
	 *
	 * @param productId product identifier
	 * @return matching transactions
	 */
	Flowable<Transaction> findByProductId(String productId);

	/**
	 * Counts account deposits and withdrawals within a time interval.
	 *
	 * @param productId account identifier
	 * @param from inclusive interval start
	 * @param until exclusive interval end
	 * @return movement count
	 */
	Single<Long> countAccountMovements(String productId, Instant from, Instant until);

	/**
	 * Deletes a transaction record by identifier.
	 *
	 * @param id transaction identifier
	 * @return completion signal
	 */
	Completable deleteById(String id);
}
