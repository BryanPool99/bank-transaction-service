package com.bank.transaction.infrastructure.persistence;

import com.bank.transaction.domain.TransactionType;
import com.bank.transaction.domain.ProductCategory;
import java.time.Instant;
import java.util.Collection;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Provides reactive MongoDB queries for transaction documents.
 */
public interface TransactionMongoRepository extends ReactiveMongoRepository<TransactionDocument, String> {

	/**
	 * Finds all transaction documents belonging to a product.
	 *
	 * @param productId product identifier
	 * @return matching documents
	 */
	Flux<TransactionDocument> findByProductId(String productId);

	/**
	 * Counts account movements during an inclusive date interval.
	 *
	 * @param productId account identifier
	 * @param productCategory account category
	 * @param transactionTypes movement types to include
	 * @param from inclusive start time
	 * @param until inclusive end time
	 * @return movement count
	 */
	Mono<Long> countByProductIdAndProductCategoryAndTransactionTypeInAndTransactionDateBetween(
			String productId,
			ProductCategory productCategory,
			Collection<TransactionType> transactionTypes,
			Instant from,
			Instant until);
}
