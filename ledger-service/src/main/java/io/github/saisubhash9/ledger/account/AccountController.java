package io.github.saisubhash9.ledger.account;

import java.net.URI;
import java.util.Currency;
import java.util.UUID;

import io.github.saisubhash9.ledger.web.ApiException;
import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/accounts")
class AccountController {

	private final AccountRepository accounts;

	AccountController(AccountRepository accounts) {
		this.accounts = accounts;
	}

	@PostMapping
	ResponseEntity<Account> create(@Valid @RequestBody CreateAccountRequest request) {
		if (!isIsoCurrency(request.currency())) {
			throw ApiException.badRequest("currency " + request.currency() + " is not an ISO 4217 code");
		}
		Account account = accounts.create(request.kind(), request.currency());
		return ResponseEntity.created(URI.create("/accounts/" + account.id())).body(account);
	}

	@GetMapping("/{id}")
	Account get(@PathVariable UUID id) {
		return accounts.find(id).orElseThrow(() -> ApiException.notFound("account " + id + " not found"));
	}

	private static boolean isIsoCurrency(String code) {
		return Currency.getAvailableCurrencies().stream().anyMatch(c -> c.getCurrencyCode().equals(code));
	}
}
