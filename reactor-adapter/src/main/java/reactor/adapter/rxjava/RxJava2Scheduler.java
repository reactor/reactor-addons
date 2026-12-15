/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.adapter.rxjava;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

import io.reactivex.disposables.Disposable;
import reactor.core.scheduler.Scheduler;

/**
 * Wraps an RxJava scheduler and exposes it as a Reactor-Core Scheduler.
 */
public final class RxJava2Scheduler implements Scheduler {

	/**
	 *
	 * @param scheduler an rxjava 2 {@link io.reactivex.Scheduler}
	 * @return a new {@link Scheduler}
	 */
	public static Scheduler from(io.reactivex.Scheduler scheduler) {
		return new RxJava2Scheduler(scheduler);
	}

	final io.reactivex.Scheduler scheduler;

	RxJava2Scheduler(io.reactivex.Scheduler scheduler) {
		this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
	}

	@Override
	public reactor.core.Disposable schedule(Runnable task) {
		Disposable s = scheduler.scheduleDirect(task);
		return s::dispose;
	}

    @Override
    public reactor.core.Disposable schedule(Runnable task, long delay, TimeUnit unit) {
	    Disposable s = scheduler.scheduleDirect(task, delay, unit);
	    return s::dispose;
    }

    @Override
    public reactor.core.Disposable schedulePeriodically(Runnable task, long initialDelay, long period, TimeUnit unit) {
	    Disposable s =
			    scheduler.schedulePeriodicallyDirect(task, initialDelay, period, unit);
	    return s::dispose;
    }

    @Override
    public Worker createWorker() {
        return new RxSchedulerWorker(scheduler.createWorker());
    }
    
    static final class RxSchedulerWorker implements Worker {
        final io.reactivex.Scheduler.Worker w;
        
        RxSchedulerWorker(io.reactivex.Scheduler.Worker w) {
            this.w = w;
        }

        @Override
        public reactor.core.Disposable schedule(Runnable task) {
            Disposable s = w.schedule(task);
            return s::dispose;
        }

        @Override
        public void dispose() {
            w.dispose();
        }

        @Override
        public reactor.core.Disposable schedule(Runnable task, long delay, TimeUnit unit) {
            Disposable s = w.schedule(task, delay, unit);
            return s::dispose;
        }

        @Override
        public reactor.core.Disposable schedulePeriodically(Runnable task, long initialDelay, long period, TimeUnit unit) {
            Disposable s = w.schedulePeriodically(task, initialDelay, period, unit);
            return s::dispose;
        }
    }
}
