/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.retry;

import java.time.Duration;

/*
 * @deprecated To be removed in 3.7.0 at the earliest. Use reactor.util.repeat or
 * reactor.util.retry available since reactor-core 3.8.0 which provides similar
 * capabilities.
 */
@Deprecated
public class BackoffDelay {

	static final BackoffDelay ZERO = new BackoffDelay(Duration.ZERO) {
		@Override
		public String toString() {
			return "{ZERO}";
		}
	};

	final Duration min;
	final Duration max;
	final Duration delay;

	public BackoffDelay(Duration fixedBackoff) {
		this(fixedBackoff, fixedBackoff, fixedBackoff);
	}

	public BackoffDelay(Duration min, Duration max, Duration delay) {
		this.min = min;
		this.max = max;
		this.delay = delay;
	}

	public Duration minDelay() {
		return min;
	}

	public Duration maxDelay() {
		return max;
	}

	public Duration delay() {
		return delay;
	}

	@Override
	public String toString() {
		if (min == max && max == delay) {
			return "{" + delay.toMillis() + "ms}";
		}
		else {
			return "{" + delay.toMillis() + "ms/" + max.toMillis() + "ms}";
		}
	}
}
