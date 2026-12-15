/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.function;

/**
 * Represents a predicate (boolean-valued function) of eight arguments.
 *
 * @param <T1> The type of the first input to the predicate
 * @param <T2> The type of the second input to the predicate
 * @param <T3> The type of the third input to the predicate
 * @param <T4> The type of the fourth input to the predicate
 * @param <T5> The type of the fifth input to the predicate
 * @param <T6> The type of the sixth input to the predicate
 * @param <T7> The type of the seventh input to the predicate
 * @param <T8> The type of the eighth input to the predicate
 * @author Ben Hale
 */
@FunctionalInterface
public interface Predicate8<T1, T2, T3, T4, T5, T6, T7, T8> {

    /**
     * Evaluates this predicate on the given arguments.
     *
     * @param t1 the first input argument
     * @param t2 the second input argument
     * @param t3 the third input argument
     * @param t4 the fourth input argument
     * @param t5 the fifth input argument
     * @param t6 the sixth input argument
     * @param t7 the seventh input argument
     * @param t8 the eighth input argument
     * @return {@code true} if the input arguments match the predicate, otherwise {@code false}
     */
    boolean test(T1 t1, T2 t2, T3 t3, T4 t4, T5 t5, T6 t6, T7 t7, T8 t8);

}
