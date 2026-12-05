package io.github.saisubhash9.ledger.support;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** A small HTTP client for the tests. Real HTTP, so the tests see exactly what a caller sees. */
public final class LedgerApi {

	private static final JsonMapper JSON = JsonMapper.builder().build();

	private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
	private final String baseUrl;

	LedgerApi(int port) {
		this.baseUrl = "http://localhost:" + port;
	}

	public static String newKey() {
		return "test-" + UUID.randomUUID();
	}

	public record Response(int status, String body, java.net.http.HttpHeaders headers) {

		public JsonNode json() {
			return JSON.readTree(body);
		}

		public boolean replayed() {
			return headers.firstValue("Idempotent-Replayed").map("true"::equals).orElse(false);
		}

		public Response expectStatus(int expected) {
			if (status != expected) {
				throw new AssertionError("expected HTTP " + expected + " but got " + status + ": " + body);
			}
			return this;
		}
	}

	public UUID createAccount(String kind, String currency) {
		Response response = post("/accounts", Map.of("kind", kind, "currency", currency), null).expectStatus(201);
		return UUID.fromString(response.json().get("id").asString());
	}

	public long balance(UUID account) {
		return get("/accounts/" + account).expectStatus(200).json().get("balanceMinor").asLong();
	}

	public Response transfer(String idempotencyKey, UUID from, UUID to, long amountMinor, String currency) {
		Map<String, Object> body = new LinkedHashMap<>();
		body.put("fromAccountId", from);
		body.put("toAccountId", to);
		body.put("amountMinor", amountMinor);
		body.put("currency", currency);
		return post("/transfers", body, idempotencyKey);
	}

	/** Like a well-behaved client: on 503 (busy), retry with the same key until there is a final answer. */
	public Response transferUntilFinal(String idempotencyKey, UUID from, UUID to, long amountMinor, String currency) {
		Response response = transfer(idempotencyKey, from, to, amountMinor, currency);
		for (int attempt = 1; response.status() == 503 && attempt < 50; attempt++) {
			try {
				Thread.sleep(10L * attempt);
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IllegalStateException(e);
			}
			response = transfer(idempotencyKey, from, to, amountMinor, currency);
		}
		return response;
	}

	public Response post(String path, Object body, String idempotencyKey) {
		HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + path))
			.header("Content-Type", "application/json")
			.POST(HttpRequest.BodyPublishers.ofString(body instanceof String s ? s : JSON.writeValueAsString(body)));
		if (idempotencyKey != null) {
			request.header("Idempotency-Key", idempotencyKey);
		}
		return send(request.build());
	}

	public Response get(String path) {
		return send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET().build());
	}

	private Response send(HttpRequest request) {
		try {
			HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
			return new Response(response.statusCode(), response.body(), response.headers());
		}
		catch (IOException e) {
			throw new IllegalStateException(e);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException(e);
		}
	}
}
