/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.function;

/**
 * Represents a predicate (boolean-valued function) of three arguments.
 *
 * @param <T1> The type of the first input to the predicate
 * @param <T2> The type of the second input to the predicate
 * @param <T3> The type of the third input to the predicate
 * @author Ben Hale
 */
@FunctionalInterface
public interface Predicate3<T1, T2, T3> {

    /**
     * Evaluates this predicate on the given arguments.
     *
     * @param t1 the first input argument
     * @param t2 the second input argument
     * @param t3 the third input argument
     * @return {@code true} if the input arguments match the predicate, otherwise {@code false}
     */
    boolean test(T1 t1, T2 t2, T3 t3);

}
