package com.bank.transaction.infrastructure.rest;

import com.bank.transaction.application.port.in.TransactionUseCase;
import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionCommand;
import com.bank.transaction.domain.TransactionUpdate;
import com.bank.transaction.infrastructure.rest.generated.api.TransactionsApi;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionRequest;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionResponse;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionUpdateRequest;
import io.reactivex.rxjava3.core.Single;
import java.time.ZoneOffset;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;

/**
 * Implements the generated REST contract and maps HTTP models to domain data.
 */
@RestController
public class TransactionRestAdapter implements TransactionsApi {

	private final TransactionUseCase transactionUseCase;

	/**
	 * Creates the REST adapter with the transaction use case.
	 *
	 * @param transactionUseCase application use case
	 */
	public TransactionRestAdapter(TransactionUseCase transactionUseCase) {
		this.transactionUseCase = transactionUseCase;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createCardConsumption(
			TransactionRequest transactionRequest) {
		return transactionUseCase.consumeCard(toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createCreditPayment(
			TransactionRequest transactionRequest) {
		return transactionUseCase.payCredit(toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createDeposit(TransactionRequest transactionRequest) {
		return transactionUseCase.deposit(toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createWithdrawal(TransactionRequest transactionRequest) {
		return transactionUseCase.withdraw(toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<Void>> deleteTransaction(String id) {
		return transactionUseCase.delete(id)
				.toSingleDefault(ResponseEntity.noContent().<Void>build());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<List<TransactionResponse>>> getAllTransactions() {
		return transactionUseCase.findAll()
				.map(this::toResponse)
				.toList()
				.map(ResponseEntity::ok);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> getTransactionById(String id) {
		return transactionUseCase.findById(id)
				.map(transaction -> ResponseEntity.ok(toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<List<TransactionResponse>>> getTransactionsByProductId(String productId) {
		return transactionUseCase.findByProductId(productId)
				.map(this::toResponse)
				.toList()
				.map(ResponseEntity::ok);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> patchTransaction(
			String id,
			TransactionUpdateRequest transactionUpdateRequest) {
		return transactionUseCase.update(id, toUpdate(transactionUpdateRequest))
				.map(transaction -> ResponseEntity.ok(toResponse(transaction)));
	}

	/**
	 * Maps a generated API request to the domain command.
	 *
	 * @param request generated request model
	 * @return domain transaction command
	 */
	private TransactionCommand toCommand(TransactionRequest request) {
		return new TransactionCommand(request.getProductId(), request.getAmount(), request.getDescription());
	}

	/**
	 * Maps a generated API request to an optional domain update.
	 *
	 * @param request generated partial-update model
	 * @return domain transaction update
	 */
	private TransactionUpdate toUpdate(TransactionUpdateRequest request) {
		return new TransactionUpdate(request.getAmount(), request.getDescription());
	}

	/**
	 * Maps a domain transaction to the generated API response model.
	 *
	 * @param transaction domain transaction
	 * @return generated API response
	 */
	private TransactionResponse toResponse(Transaction transaction) {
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
