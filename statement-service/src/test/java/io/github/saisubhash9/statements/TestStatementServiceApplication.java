package io.github.saisubhash9.statements;

import org.springframework.boot.SpringApplication;

public class TestStatementServiceApplication {

	public static void main(String[] args) {
		SpringApplication.from(StatementServiceApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
