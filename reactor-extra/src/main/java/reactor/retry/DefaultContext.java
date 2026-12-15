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
public class DefaultContext<T> implements RetryContext<T>, RepeatContext<T> {

	final T applicationContext;
	final long iteration;
	final Long repeatCompanionValue;
	final Throwable exception;
	final BackoffDelay backoff;
	BackoffDelay lastBackoff;

	public DefaultContext(T applicationContext,
			long iteration,
			BackoffDelay backoff,
			long repeatCompanionValue) {
		this(applicationContext, iteration, backoff, repeatCompanionValue, null);
	}

	public DefaultContext(T applicationContext,
			long iteration,
			BackoffDelay backoff,
			Throwable exception) {
		this(applicationContext, iteration, backoff, null, exception);
	}

	private DefaultContext(T applicationContext,
			long iteration,
			BackoffDelay backoff,
			Long repeatCompanionValue,
			Throwable exception) {
		this.applicationContext = applicationContext;
		this.iteration = iteration;
		this.backoff = backoff;
		this.repeatCompanionValue = repeatCompanionValue;
		this.exception = exception;
	}

	@Override
	public T applicationContext() {
		return applicationContext;
	}

	@Override
	public long iteration() {
		return iteration;
	}

	@Override
	public Long companionValue() {
		return repeatCompanionValue;
	}

	@Override
	public Throwable exception() {
		return exception;
	}

	@Override
	public Duration backoff() {
		return backoff == null ? null : backoff.delay;
	}

	@Override
	public String toString() {
		if (exception != null)
			return String.format("iteration=%d exception=%s backoff=%s", iteration, exception, backoff);
		else
			return String.format("iteration=%d repeatCompanionValue=%s backoff=%s", iteration, repeatCompanionValue, backoff);
	}
}
