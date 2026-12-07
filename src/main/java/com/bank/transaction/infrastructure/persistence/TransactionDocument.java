package com.bank.transaction.infrastructure.persistence;

import com.bank.transaction.domain.ProductCategory;
import com.bank.transaction.domain.Transaction;
import com.bank.transaction.domain.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;
import lombok.Getter;
import lombok.Setter;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * MongoDB representation of a transaction record.
 */
@Document(collection = "transactions")
@Getter
@Setter
public class TransactionDocument {

	@Id
	private String id;

	@Indexed
	private String productId;

	private ProductCategory productCategory;

	private TransactionType transactionType;

	private BigDecimal amount;

	private BigDecimal commission;

	private String description;

	private String transferId;

	@Indexed
	private Instant transactionDate;

	/**
	 * Creates a persistence document from a domain transaction.
	 *
	 * @param transaction domain transaction
	 * @return MongoDB document
	 */
	public static TransactionDocument fromDomain(Transaction transaction) {
		TransactionDocument document = new TransactionDocument();
		document.id = transaction.id();
		document.productId = transaction.productId();
		document.productCategory = transaction.productCategory();
		document.transactionType = transaction.transactionType();
		document.amount = transaction.amount();
		document.commission = transaction.commission();
		document.description = transaction.description();
		document.transferId = transaction.transferId();
		document.transactionDate = transaction.transactionDate();
		return document;
	}

	/**
	 * Recreates a domain transaction from this document.
	 *
	 * @return domain transaction
	 */
	public Transaction toDomain() {
		return new Transaction(
				id,
				productId,
				productCategory,
				transactionType,
				amount,
				description,
				transactionDate,
				commission,
				transferId);
	}

}
