package com.bank.transaction.domain;

import java.math.BigDecimal;

/**
 * Contains optional fields that can be changed on a transaction.
 *
 * @param amount replacement transaction amount
 * @param description replacement description
 */
public record TransactionUpdate(BigDecimal amount, String description) {
}
