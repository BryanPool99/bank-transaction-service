package com.bank.transaction.application.port.out;

import com.bank.transaction.domain.AccountProduct;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;

/**
 * Defines the Account Service operations needed to process account movements.
 */
public interface AccountProductPort {

	/**
	 * Retrieves an account's current balance and movement restrictions.
	 *
	 * @param id account identifier
	 * @return account product data
	 */
	Single<AccountProduct> findById(String id);

	/**
	 * Updates an account balance through Account Service.
	 *
	 * @param id account identifier
	 * @param balance replacement balance
	 * @return completion signal
	 */
	Completable updateBalance(String id, BigDecimal balance);
}
