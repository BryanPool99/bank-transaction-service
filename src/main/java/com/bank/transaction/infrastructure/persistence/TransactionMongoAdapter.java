package com.bank.transaction.infrastructure.persistence;

import com.bank.transaction.application.port.out.TransactionPersistencePort;
import com.bank.transaction.domain.ProductCategory;
import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionType;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Single;
import java.time.Instant;
import java.util.List;
import org.springframework.stereotype.Repository;

/**
 * Adapts the application persistence port to reactive MongoDB.
 */
@Repository
public class TransactionMongoAdapter implements TransactionPersistencePort {

	private final TransactionMongoRepository repository;

	/**
	 * Creates the adapter with the transaction repository.
	 *
	 * @param repository reactive Mongo repository
	 */
	public TransactionMongoAdapter(TransactionMongoRepository repository) {
		this.repository = repository;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<Transaction> save(Transaction transaction) {
		return Single.fromPublisher(repository.save(TransactionDocument.fromDomain(transaction)))
				.map(TransactionDocument::toDomain);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Flowable<Transaction> findAll() {
		return Flowable.fromPublisher(repository.findAll()).map(TransactionDocument::toDomain);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Maybe<Transaction> findById(String id) {
		return Maybe.fromPublisher(repository.findById(id)).map(TransactionDocument::toDomain);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Flowable<Transaction> findByProductId(String productId) {
		return Flowable.fromPublisher(repository.findByProductId(productId))
				.map(TransactionDocument::toDomain);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<Long> countAccountMovements(String productId, Instant from, Instant until) {
		// Mongo dates have millisecond precision; the derived Between query is inclusive.
		return Single.fromPublisher(repository
				.countByProductIdAndProductCategoryAndTransactionTypeInAndTransactionDateBetween(
						productId,
						ProductCategory.ACCOUNT,
						List.of(
								TransactionType.DEPOSIT,
								TransactionType.WITHDRAWAL,
								TransactionType.TRANSFER_OUT,
								TransactionType.TRANSFER_IN),
						from,
						until.minusMillis(1)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Completable deleteById(String id) {
		return Completable.fromPublisher(repository.deleteById(id));
	}
}
