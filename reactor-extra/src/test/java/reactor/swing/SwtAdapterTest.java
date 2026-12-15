/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.swing;

import org.eclipse.swt.widgets.Display;
import org.junit.Ignore;
import org.junit.Test;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Scheduler;
import reactor.test.StepVerifier;

/**
 * @author Stephane Maldini
 * @deprecated To be removed in 3.6.0. See https://github.com/reactor/reactor-addons/issues/273
 */
@Deprecated
public class SwtAdapterTest {

	@Test
	@Ignore("cannot test without display")
	public void normal() {
		Scheduler swtScheduler = SwtScheduler.from(new Display());

		Flux<Integer> swtFlux = Flux.range(0, 1_000_000)
		                              .publishOn(swtScheduler);

		StepVerifier.create(swtFlux)
		            .expectNextCount(1_000_000)
		            .expectComplete()
		            .verify();
	}
}
