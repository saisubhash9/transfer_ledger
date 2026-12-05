package io.github.saisubhash9.ledger.web;

import java.util.List;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Every error leaves as RFC 9457 problem+json. Extending ResponseEntityExceptionHandler covers
 * Spring's own errors too (missing header, unreadable JSON, a bad UUID in the path).
 */
@RestControllerAdvice
class ApiExceptionHandler extends ResponseEntityExceptionHandler {

	@ExceptionHandler(ApiException.class)
	ResponseEntity<ProblemDetail> handleApiException(ApiException e) {
		ProblemDetail body = ProblemDetail.forStatusAndDetail(e.status(), e.getMessage());
		body.setProperty("code", e.code());
		ResponseEntity.BodyBuilder response = ResponseEntity.status(e.status());
		if (e.status() == HttpStatus.SERVICE_UNAVAILABLE) {
			response.header(HttpHeaders.RETRY_AFTER, "1");
		}
		return response.body(body);
	}

	/** Lists which fields failed, instead of Spring's generic "Invalid request content." */
	@Override
	protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex,
			HttpHeaders headers, HttpStatusCode status, WebRequest request) {
		List<String> errors = ex.getBindingResult()
			.getFieldErrors()
			.stream()
			.map(error -> error.getField() + " " + error.getDefaultMessage())
			.sorted()
			.toList();
		ProblemDetail body = ex.getBody();
		body.setDetail(String.join("; ", errors));
		body.setProperty("code", "invalid_request");
		return handleExceptionInternal(ex, body, headers, status, request);
	}
}
