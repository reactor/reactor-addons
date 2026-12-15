/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.swing;

import java.time.Duration;

import org.junit.Test;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Scheduler;
import reactor.test.StepVerifier;

/**
 * @author Stephane Maldini
 * @deprecated To be removed in 3.6.0. See https://github.com/reactor/reactor-addons/issues/273
 */
@Deprecated
public class SwingAdapterTest {

	@Test
	public void normal() {
		Scheduler swingScheduler = SwingScheduler.create();

		Flux<Integer> swingFlux = Flux.range(0, 1_000_000)
		                              .publishOn(swingScheduler);

		StepVerifier.create(swingFlux)
		            .expectNextCount(1_000_000)
		            .expectComplete()
		            .verify();
	}

	@Test
	public void timed() {
		Scheduler swingScheduler = SwingScheduler.create();

		Flux<Long> swingFlux = Flux.interval(Duration.ofMillis(100), swingScheduler)
		                           .take(3);

		StepVerifier.create(swingFlux)
		            .expectNext(0L, 1L, 2L)
		            .expectComplete()
		            .verify();
	}
}
