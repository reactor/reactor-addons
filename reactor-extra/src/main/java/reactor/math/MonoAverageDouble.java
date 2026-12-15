/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.math;

import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;
import reactor.core.publisher.Flux;

/**
 * Computes the average of source numbers and returns the result as a double.
 *
 * @param <T> the input value type
 */
final class MonoAverageDouble<T> extends MonoFromFluxOperator<T, Double> implements Fuseable {

	final Function<? super T, ? extends Number> mapping;

	MonoAverageDouble(Publisher<? extends T> source, Function<? super T, ? extends Number> mapping) {
		super(Flux.from(source));
		this.mapping = mapping;
	}

	@Override
	public void subscribe(CoreSubscriber<? super Double> s) {
		source.subscribe(new AverageDoubleSubscriber<T>(s, mapping));
	}

	static final class AverageDoubleSubscriber<T> extends MathSubscriber<T, Double> {

		final Function<? super T, ? extends Number> mapping;

		int count;

		double sum;

		AverageDoubleSubscriber(CoreSubscriber<? super Double> actual, Function<? super T, ? extends Number> mapping) {
			super(actual);
			this.mapping = mapping;
		}

		@Override
		protected void updateResult(T newValue) {
			count++;
			double doubleValue = mapping.apply(newValue).doubleValue();
			sum += doubleValue;
		}

		@Override
		protected @Nullable Double result() {
			return count == 0 ? null : sum / count;
		}

		@Override
		protected void reset() {
			count = 0;
			sum = 0.0;
		}
	}
}
