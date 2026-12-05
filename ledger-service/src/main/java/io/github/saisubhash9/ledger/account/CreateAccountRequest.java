package io.github.saisubhash9.ledger.account;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/** A customer account cannot go below zero. An external account stands for money outside the ledger. */
public record CreateAccountRequest(
		@NotNull @Pattern(regexp = "customer|external") String kind,
		@NotNull @Pattern(regexp = "[A-Z]{3}") String currency) {
}
