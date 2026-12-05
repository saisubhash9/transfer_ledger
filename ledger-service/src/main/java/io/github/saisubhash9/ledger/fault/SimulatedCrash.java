package io.github.saisubhash9.ledger.fault;

/** Thrown by a fault hook in tests, where halting the JVM would kill the test run itself. */
public class SimulatedCrash extends RuntimeException {

	public SimulatedCrash(String point) {
		super("simulated crash at " + point);
	}
}
