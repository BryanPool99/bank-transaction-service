package com.bank.transaction.domain;

/**
 * Identifies the financial operation recorded by a transaction.
 */
public enum TransactionType {
	DEPOSIT(ProductCategory.ACCOUNT),
	WITHDRAWAL(ProductCategory.ACCOUNT),
	TRANSFER_OUT(ProductCategory.ACCOUNT),
	TRANSFER_IN(ProductCategory.ACCOUNT),
	CREDIT_PAYMENT_DEBIT(ProductCategory.ACCOUNT),
	CREDIT_PAYMENT(ProductCategory.CREDIT),
	CARD_CONSUMPTION(ProductCategory.CREDIT);

	private final ProductCategory productCategory;

	TransactionType(ProductCategory productCategory) {
		this.productCategory = productCategory;
	}

	/**
	 * Returns the category of product that supports this operation.
	 *
	 * @return associated product category
	 */
	public ProductCategory productCategory() {
		return productCategory;
	}
}
