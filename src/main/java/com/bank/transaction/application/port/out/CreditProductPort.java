package com.bank.transaction.application.port.out;

import com.bank.transaction.domain.CreditProduct;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;

/**
 * Defines the Credit Service operations needed to process credit movements.
 */
public interface CreditProductPort {

	/**
	 * Retrieves current credit limit, available balance, and debt.
	 *
	 * @param id credit product identifier
	 * @return credit product data
	 */
	Single<CreditProduct> findById(String id);

	/**
	 * Updates a credit product's balance and debt through Credit Service.
	 *
	 * @param id credit product identifier
	 * @param availableBalance replacement available balance
	 * @param outstandingDebt replacement debt
	 * @return completion signal
	 */
	Completable updateBalances(String id, BigDecimal availableBalance, BigDecimal outstandingDebt);
}
