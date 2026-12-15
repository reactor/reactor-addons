/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.adapter.akka;

import akka.actor.ActorSystem;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.junit.Test;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Scheduler;
import reactor.test.StepVerifier;

/**
 * @author Stephane Maldini
 * @deprecated To be removed in 3.7.0 at the earliest.
 */
@Deprecated
public class ActorAdapterTest {

	@Test
	public void normal() {
		Config cfg =
				ConfigFactory.parseResources(ActorAdapterTest.class, "/akka-streams.conf")
				             .resolve();

		Scheduler actorScheduler = ActorScheduler.from(ActorSystem.create("sys", cfg));

		Flux<Integer> actorFlux = Flux.range(0, 1_000_000)
		                              .publishOn(actorScheduler);

		StepVerifier.create(actorFlux)
		            .expectNextCount(1_000_000)
		            .expectComplete()
		            .verify();
	}

}
