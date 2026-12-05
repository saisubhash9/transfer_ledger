package io.github.saisubhash9.ledger.account;

import java.time.Instant;
import java.util.UUID;

public record Account(UUID id, String kind, String currency, long balanceMinor, Instant createdAt) {
}
