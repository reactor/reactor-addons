/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.math;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.publisher.Operators;

abstract class MathSubscriber<T, R> extends Operators.MonoSubscriber<T, R> {

	@SuppressWarnings("DataFlowIssue") // s is initialized in onSubscribe
	Subscription s;

	boolean done;

	MathSubscriber(CoreSubscriber<? super R> actual) {
		super(actual);
	}

	@Override
	public void onSubscribe(Subscription s) {
		if (Operators.validate(this.s, s)) {
			this.s = s;
			actual.onSubscribe(this);
			s.request(Long.MAX_VALUE);
		}
	}

	@Override
	public void onNext(T t) {
		if (done) {
			Operators.onNextDropped(t, actual.currentContext());
			return;
		}

		try {
			updateResult(t);
		}
		catch (Throwable ex) {
			reset();
			done = true;
			actual.onError(Operators.onOperatorError(s, ex, t, actual.currentContext()));
			return;
		}
	}

	@Override
	public void onError(Throwable t) {
		if (done) {
			Operators.onErrorDropped(t, actual.currentContext());
			return;
		}
		done = true;
		reset();
		actual.onError(t);
	}

	@Override
	public void onComplete() {
		if (done) {
			return;
		}
		done = true;
		R r = result();
		if (r != null) {
			complete(r);
		}
		else {
			actual.onComplete();
		}
	}

	@Override
	public void cancel() {
		super.cancel();
		s.cancel();
	}

	protected abstract void reset();

	protected abstract @Nullable R result();

	protected abstract void updateResult(T newValue);
}
