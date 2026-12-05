package io.github.saisubhash9.ledger.transfer;

import org.springframework.http.HttpStatus;

/** What POST /transfers answers: the stored transfer, and whether this call only replayed it. */
public record TransferResult(TransferResponse transfer, boolean replayed) {

	public HttpStatus httpStatus() {
		return transfer.posted() ? HttpStatus.CREATED : HttpStatus.UNPROCESSABLE_CONTENT;
	}
}
