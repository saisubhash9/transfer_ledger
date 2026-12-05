package io.github.saisubhash9.ledger.fault;

import java.util.Map;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Lets the chaos run arm a hook in a running process: {@code POST /internal/faults/relay-after-ack}.
 * Exists only with {@code ledger.fault-admin.enabled=true}, which only the chaos run sets. Never
 * enable it anywhere real: it lets any caller crash the process.
 */
@RestController
@ConditionalOnProperty(name = "ledger.fault-admin.enabled", havingValue = "true")
class FaultController {

	private final Faults faults;

	FaultController(Faults faults) {
		this.faults = faults;
	}

	@PostMapping("/internal/faults/{point}")
	Map<String, Object> arm(@PathVariable String point, @RequestParam(defaultValue = "1") int times) {
		faults.arm(point, times);
		return Map.of("armed", point, "times", times);
	}
}
