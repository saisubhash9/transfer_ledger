package io.github.saisubhash9.statements.event;

/** A record that can never be applied, however often it is retried. It goes to the dead-letter topic. */
public class InvalidEventException extends RuntimeException {

	public InvalidEventException(String message) {
		super(message);
	}

	public InvalidEventException(String message, Throwable cause) {
		super(message, cause);
	}
}
