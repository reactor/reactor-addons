/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.math;

import java.util.Comparator;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;
import reactor.core.publisher.Flux;

/**
 * Computes the maximum or minimum of source items and returns the result.
 *
 * @param <T> the input value type
 */
final class MonoMinMax<T> extends MonoFromFluxOperator<T, T> implements Fuseable {

	final Comparator<? super T> comparator;

	final int comparisonMultiplier;

	MonoMinMax(Publisher<? extends T> source, Comparator<? super T> comparator, int comparisonMultiplier) {
		super(Flux.from(source));
		this.comparator = comparator;
		this.comparisonMultiplier = comparisonMultiplier;
	}

	@Override
	public void subscribe(CoreSubscriber<? super T> s) {
		source.subscribe(new MinMaxSubscriber<T>(s, comparator, comparisonMultiplier));
	}

	static final class MinMaxSubscriber<T> extends MathSubscriber<T, T> {

		final Comparator<? super T> comparator;

		final int comparisonMultiplier;

		@Nullable T result;

		MinMaxSubscriber(CoreSubscriber<? super T> actual, Comparator<? super T> comparator, int comparisonMultiplier) {
			super(actual);
			this.comparator = comparator;
			this.comparisonMultiplier = comparisonMultiplier;
		}

		@Override
		protected void updateResult(T newValue) {
			T r = result;
			if (r == null || comparator.compare(newValue, result) * comparisonMultiplier > 0) {
				r = newValue;
			}
			result = r;
		}

		@Override
		protected @Nullable T result() {
			return result;
		}

		@Override
		protected void reset() {
			result = null;
		}
	}
}
