package io.github.saisubhash9.statements.fault;

/** Thrown by a fault hook in tests, where halting the JVM would kill the test run itself. */
public class SimulatedCrash extends RuntimeException {

	public SimulatedCrash(String point) {
		super("simulated crash at " + point);
	}
}
