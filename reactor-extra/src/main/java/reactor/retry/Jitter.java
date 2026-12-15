/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.retry;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

/**
 * Jitter function that is applied to the backoff delay.
 *
 * @deprecated To be removed in 3.7.0 at the earliest. Use reactor.util.repeat or
 * reactor.util.retry available since reactor-core 3.8.0 which provides similar
 * capabilities.
 */
@Deprecated
public interface Jitter extends Function<BackoffDelay, Duration> {

	Jitter NO_JITTER = new Jitter() {
		@Override
		public Duration apply(BackoffDelay delay) {
			return delay.delay();
		}

		@Override
		public String toString() {
			return "Jitter{NONE}";
		}
	};

	Jitter RANDOM_JITTER = new RandomJitter(0.5);

	/**
	 * Jitter function that is a no-op.
	 * @return Jitter function that does not apply any jitter
	 */
	static Jitter noJitter() {
		return NO_JITTER;
	}

	/**
	 * Jitter function that applies a random jitter with a factor of 0.5, generating a
	 * backoff between {@code [d - d*0.5; d + d*0.5]} (but still within the limits of
	 * [{@link BackoffDelay#minDelay()}; {@link BackoffDelay#maxDelay()}].
	 * @return Jitter function to randomize backoff delay
	 */
	static Jitter random() {
		return RANDOM_JITTER;
	}

	/**
	 * Jitter function that applies a random jitter with a provided [0; 1] factor (default 0.5),
	 * generating a backoff between {@code [d - d*factor; d + d*factor]} (but still within
	 * the limits of [{@link BackoffDelay#minDelay()}; {@link BackoffDelay#maxDelay()}].
	 * @return Jitter function to randomize backoff delay
	 */
	static Jitter random(double randomFactor) {
		return new RandomJitter(randomFactor);
	}
}
