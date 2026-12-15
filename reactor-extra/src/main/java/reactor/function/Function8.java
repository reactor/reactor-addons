/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.function;

/**
 * Represents a function that accepts eight arguments and produces a result.
 *
 * @param <T1> The type of the first input to the function
 * @param <T2> The type of the second input to the function
 * @param <T3> The type of the third input to the function
 * @param <T4> The type of the fourth input to the function
 * @param <T5> The type of the fifth input to the function
 * @param <T6> The type of the sixth input to the function
 * @param <T7> The type of the seventh input to the function
 * @param <T8> The type of the eighth input to the function
 * @param <R>  the type of the result of the function
 * @author Ben Hale
 */
@FunctionalInterface
public interface Function8<T1, T2, T3, T4, T5, T6, T7, T8, R> {

    /**
     * Applies this function to the given arguments.
     *
     * @param t1 the first input argument
     * @param t2 the second input argument
     * @param t3 the third input argument
     * @param t4 the fourth input argument
     * @param t5 the fifth input argument
     * @param t6 the sixth input argument
     * @param t7 the seventh input argument
     * @param t8 the eighth input argument
     * @return the function result
     */
    R apply(T1 t1, T2 t2, T3 t3, T4 t4, T5 t5, T6 t6, T7 t7, T8 t8);

}
