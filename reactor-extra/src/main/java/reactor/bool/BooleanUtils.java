/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.bool;

import reactor.core.publisher.Mono;

/**
 * Functions to help compose results with {@link Mono}-wrapped {@literal boolean} values.
 *
 * @author Greg Turnquist
 */
public final class BooleanUtils {

	private BooleanUtils() {
	}

	/**
	 * A boolean, wrapped in a {@link Mono}, inverted by the NOT operator.
	 *
	 * @param value boolean
	 * @return {@literal !value} wrapped in a {@link Mono}
	 */
	public static Mono<Boolean> not(Mono<Boolean> value) {
		return value.map(bool -> !bool);
	}

	/**
	 * Two booleans, wrapped in {@link Mono}, combined with the AND operator.
	 *
	 * @param value1 first boolean
	 * @param value2 second boolean
	 * @return {@literal value1 && value2} wrapped in a {@link Mono}
	 */
	public static Mono<Boolean> and(Mono<Boolean> value1, Mono<Boolean> value2) {
		return Mono.zip(value1, value2, (bool1, bool2) -> bool1 && bool2);
	}


	/**
	 * Two booleans, wrapped in {@link Mono}, combined with the exclusive-OR operator.
	 *
	 * @param value1 first boolean
	 * @param value2 second boolean
	 * @return {@literal value1 XOR value2} wrapped in a {@link Mono}
	 */
	public static Mono<Boolean> xor(Mono<Boolean> value1, Mono<Boolean> value2) {
		return Mono.zip(value1, value2, (bool1, bool2) -> (bool1 != bool2) && (bool1 || bool2));
	}
	
	/**
	 * Two booleans, wrapped in {@link Mono}, combined with the OR operator.
	 *
	 * @param value1 first boolean
	 * @param value2 second boolean
	 * @return {@literal value1 || value2} wrapped in a {@link Mono}
	 */
	public static Mono<Boolean> or(Mono<Boolean> value1, Mono<Boolean> value2) {
		return Mono.zip(value1, value2, (bool1, bool2) -> bool1 || bool2);
	}

	/**
	 * Two booleans, wrapped in {@link Mono}, combined with the NOT-AND (NAND) operator.
	 *
	 * @param value1 first boolean
	 * @param value2 second boolean
	 * @return {@literal !(value1 && value2)} wrapped in a {@link Mono}
	 */
	public static Mono<Boolean> nand(Mono<Boolean> value1, Mono<Boolean> value2) {
		return not(and(value1, value2));
	}

	/**
	 * Two booleans, wrapped in {@link Mono}, combined with the NOT-OR (NOR) operator.
	 *
	 * @param value1 first boolean
	 * @param value2 second boolean
	 * @return {@literal !(value1 || value2)} wrapped in a {@link Mono}
	 */
	public static Mono<Boolean> nor(Mono<Boolean> value1, Mono<Boolean> value2) {
		return not(or(value1, value2));
	}
}
