package com.bank.transaction.domain;

import java.math.BigDecimal;

/**
 * Contains the data required to execute a transaction.
 *
 * @param productId target account or credit identifier
 * @param amount amount to process
 * @param description optional transaction description
 */
public record TransactionCommand(String productId, BigDecimal amount, String description) {
}
