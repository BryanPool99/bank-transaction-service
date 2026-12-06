package com.bank.transaction.infrastructure.rest;

import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionCommand;
import com.bank.transaction.domain.TransactionUpdate;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionRequest;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionResponse;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionUpdateRequest;
import java.time.ZoneOffset;
import org.springframework.stereotype.Component;

/**
 * Maps generated REST models to and from transaction domain objects.
 */
@Component
public class TransactionRestMapper {

	/**
	 * Converts an API create request into a transaction command.
	 *
	 * @param request generated transaction request
	 * @return domain transaction command
	 */
	public TransactionCommand toCommand(TransactionRequest request) {
		return new TransactionCommand(request.getProductId(), request.getAmount(), request.getDescription());
	}

	/**
	 * Converts a partial update request into domain update data.
	 *
	 * @param request generated partial-update request
	 * @return domain transaction update
	 */
	public TransactionUpdate toUpdate(TransactionUpdateRequest request) {
		return new TransactionUpdate(request.getAmount(), request.getDescription());
	}

	/**
	 * Converts a transaction domain object into its generated API response.
	 *
	 * @param transaction domain transaction
	 * @return generated API response
	 */
	public TransactionResponse toResponse(Transaction transaction) {
		return new TransactionResponse()
				.id(transaction.id())
				.productId(transaction.productId())
				.productCategory(TransactionResponse.ProductCategoryEnum.valueOf(
						transaction.productCategory().name()))
				.transactionType(TransactionResponse.TransactionTypeEnum.valueOf(
						transaction.transactionType().name()))
				.amount(transaction.amount())
				.description(transaction.description())
				.transactionDate(transaction.transactionDate().atOffset(ZoneOffset.UTC));
	}
}
