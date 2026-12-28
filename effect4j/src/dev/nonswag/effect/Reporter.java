package dev.nonswag.effect;

import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.lang.System.Logger.Level;

/**
 * Receives the failures of effects whose outcome nobody observed, so that no problem goes unnoticed.
 * Implementations must be thread-safe and must not throw.
 */
@FunctionalInterface
public interface Reporter {
    /**
     * Reports a failure nobody observed.
     *
     * @param cause the failure
     */
    void report(Cause cause);

    /**
     * Reports a failure nobody observed, of an effect that may have a name. Calls {@link #report(Cause)} by default.
     *
     * @param cause the failure
     * @param name  the name given with {@link Effect#named(String)}, or {@code null}
     */
    default void report(final Cause cause, @Nullable final String name) {
        report(cause);
    }

    /**
     * Returns a reporter that logs through {@link System.Logger} {@code dev.nonswag.effect}: defects as errors,
     * everything else as warnings.
     *
     * @return the default reporter
     */
    @Contract(pure = true)
    static Reporter system() {
        final var logger = System.getLogger("dev.nonswag.effect");
        return new Reporter() {
            @Override
            public void report(final Cause cause) {
                report(cause, null);
            }

            @Override
            public void report(final Cause cause, @Nullable final String name) {
                final var level = cause.kind() == Cause.Kind.DEFECT ? Level.ERROR : Level.WARNING;
                logger.log(level, describe(cause, name), cause.error());
            }
        };
    }

    /**
     * Describes an unobserved failure in one line, for reporters that write to a log.
     *
     * @param cause the failure
     * @return a message such as {@code "An effect failed unexpectedly and nobody handled it"}
     */
    @Contract(pure = true)
    static String describe(final Cause cause) {
        return describe(cause, null);
    }

    /**
     * Describes an unobserved failure in one line, for reporters that write to a log.
     *
     * @param cause the failure
     * @param name  the name of the effect, or {@code null}
     * @return a message such as {@code "The effect 'load profile' failed unexpectedly and nobody handled it"}
     */
    @Contract(pure = true)
    static String describe(final Cause cause, @Nullable final String name) {
        final var effect = name == null ? "An effect" : "The effect '" + name + "'";
        return effect + switch (cause.kind()) {
            case FAILURE -> " failed and nobody handled it";
            case DEFECT -> " failed unexpectedly and nobody handled it";
            case INTERRUPTION -> " was interrupted before it finished: " + cause.error().getMessage();
            case TIMEOUT -> " timed out and nobody handled it";
        };
    }
}
