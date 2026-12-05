package io.github.saisubhash9.ledger.transfer;

import java.net.URI;
import java.util.UUID;

import io.github.saisubhash9.ledger.web.ApiException;
import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/transfers")
class TransferController {

	static final String REPLAYED_HEADER = "Idempotent-Replayed";

	private final TransferService transfers;
	private final TransferReader reader;

	TransferController(TransferService transfers, TransferReader reader) {
		this.transfers = transfers;
		this.reader = reader;
	}

	/** 201 posted, 422 rejected for funds. A replay answers the same, plus Idempotent-Replayed: true. */
	@PostMapping
	ResponseEntity<TransferResponse> post(@RequestHeader("Idempotency-Key") String idempotencyKey,
			@Valid @RequestBody TransferRequest request) {
		TransferResult result = transfers.post(idempotencyKey, request);
		ResponseEntity.BodyBuilder response = ResponseEntity.status(result.httpStatus())
			.location(URI.create("/transfers/" + result.transfer().id()));
		if (result.replayed()) {
			response.header(REPLAYED_HEADER, "true");
		}
		return response.body(result.transfer());
	}

	@GetMapping("/{id}")
	TransferResponse get(@PathVariable UUID id) {
		return reader.findById(id).orElseThrow(() -> ApiException.notFound("transfer " + id + " not found"));
	}
}
