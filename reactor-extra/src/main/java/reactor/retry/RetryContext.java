/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.retry;

/**
 * Context provided to retry predicate {@link Retry#onlyIf(java.util.function.Predicate)} and
 * the retry callback {@link Retry#doOnRetry(java.util.function.Consumer)}.
 *
 * @param <T> Application context type
 * @deprecated To be removed in 3.6.0 at the earliest. Use equivalent features of reactor-core like
 * {@link reactor.util.retry.RetrySpec} and {@link reactor.util.retry.RetryBackoffSpec} instead.
 */
@Deprecated
public interface RetryContext<T> extends IterationContext<T> {

	/**
	 * Returns the exception from the last iteration.
	 * @return exception that resulted in retry
	 */
	public Throwable exception();
}
