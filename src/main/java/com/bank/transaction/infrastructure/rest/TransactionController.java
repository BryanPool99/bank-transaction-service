package com.bank.transaction.infrastructure.rest;

import com.bank.transaction.application.port.in.TransactionUseCase;
import com.bank.transaction.infrastructure.rest.generated.api.TransactionsApi;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionRequest;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionResponse;
import com.bank.transaction.infrastructure.rest.generated.model.TransactionUpdateRequest;
import com.bank.transaction.infrastructure.rest.generated.model.TransferRequest;
import com.bank.transaction.infrastructure.rest.generated.model.TransferResult;
import com.bank.transaction.infrastructure.rest.generated.model.ProductReport;
import io.reactivex.rxjava3.core.Single;
import java.util.List;
import java.time.OffsetDateTime;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Exposes transaction use cases through the generated REST contract.
 */
@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class TransactionController implements TransactionsApi {

	private final TransactionUseCase transactionUseCase;

	private final TransactionRestMapper mapper;

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createCardConsumption(
			TransactionRequest transactionRequest) {
		return transactionUseCase.consumeCard(mapper.toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(mapper.toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createCreditPayment(
			TransactionRequest transactionRequest) {
		return transactionUseCase.payCredit(mapper.toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(mapper.toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createDeposit(TransactionRequest transactionRequest) {
		return transactionUseCase.deposit(mapper.toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(mapper.toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> createWithdrawal(TransactionRequest transactionRequest) {
		return transactionUseCase.withdraw(mapper.toCommand(transactionRequest))
				.map(transaction -> ResponseEntity.status(HttpStatus.CREATED).body(mapper.toResponse(transaction)));
	}

	@Override
	public Single<ResponseEntity<TransferResult>> createTransfer(TransferRequest transferRequest) {
		return transactionUseCase.transfer(mapper.toTransferCommand(transferRequest))
				.map(mapper::toResponse)
				.map(response -> ResponseEntity.status(HttpStatus.CREATED).body(response));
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
				.map(mapper::toResponse)
				.toList()
				.map(ResponseEntity::ok);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> getTransactionById(String id) {
		return transactionUseCase.findById(id)
				.map(transaction -> ResponseEntity.ok(mapper.toResponse(transaction)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<List<TransactionResponse>>> getTransactionsByProductId(String productId) {
		return transactionUseCase.findByProductId(productId)
				.map(mapper::toResponse)
				.toList()
				.map(ResponseEntity::ok);
	}

	@Override
	public Single<ResponseEntity<ProductReport>> getProductReport(
			String productId,
			OffsetDateTime from,
			OffsetDateTime until) {
		return transactionUseCase.reportByProduct(productId, from.toInstant(), until.toInstant())
				.map(mapper::toResponse)
				.map(ResponseEntity::ok);
	}

	@Override
	public Single<ResponseEntity<List<TransactionResponse>>> getRecentDebitCardMovements(String accountId) {
		return transactionUseCase.latestDebitCardMovements(accountId)
				.map(transactions -> transactions.stream().map(mapper::toResponse).toList())
				.map(ResponseEntity::ok);
	}

	@Override
	public Single<ResponseEntity<List<TransactionResponse>>> getRecentCreditCardMovements(String creditCardId) {
		return transactionUseCase.latestCreditCardMovements(creditCardId)
				.map(transactions -> transactions.stream().map(mapper::toResponse).toList())
				.map(ResponseEntity::ok);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Single<ResponseEntity<TransactionResponse>> patchTransaction(
			String id,
			TransactionUpdateRequest transactionUpdateRequest) {
		return transactionUseCase.update(id, mapper.toUpdate(transactionUpdateRequest))
				.map(transaction -> ResponseEntity.ok(mapper.toResponse(transaction)));
	}
}
