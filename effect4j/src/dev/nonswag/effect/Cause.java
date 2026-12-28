package dev.nonswag.effect;

import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Why an effect did not produce a value.
 *
 * @param kind  the classification of the problem
 * @param error the throwable describing the problem
 */
public record Cause(Kind kind, Throwable error) implements Serializable {
    /**
     * Creates a cause.
     *
     * @param kind  the classification of the problem
     * @param error the throwable describing the problem
     */
    public Cause {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(error, "error");
    }

    /**
     * The classification of a {@link Cause}.
     */
    public enum Kind {
        /**
         * An expected problem: raised with {@link Effect#fail(Throwable)}, a checked exception thrown by a step,
         * a failed future, or work that a {@link Context} refused.
         */
        FAILURE,
        /**
         * An unexpected problem: an unchecked exception or error thrown by a step, which usually is a bug.
         */
        DEFECT,
        /**
         * The effect was cancelled, for example with {@link Handle#cancel()} or because its runtime was closed.
         */
        INTERRUPTION,
        /**
         * The effect did not finish within the limit given to {@link Effect#timeout(Duration)} or an await.
         */
        TIMEOUT
    }

    /**
     * Creates an expected failure.
     *
     * @param error the problem
     * @return a cause of kind {@link Kind#FAILURE}
     */
    @Contract(value = "_ -> new", pure = true)
    public static Cause failure(final Throwable error) {
        return new Cause(Kind.FAILURE, error);
    }

    /**
     * Creates an unexpected failure.
     *
     * @param error the problem
     * @return a cause of kind {@link Kind#DEFECT}
     */
    @Contract(value = "_ -> new", pure = true)
    public static Cause defect(final Throwable error) {
        return new Cause(Kind.DEFECT, error);
    }

    /**
     * Creates an interruption.
     *
     * @param reason why the effect was interrupted
     * @return a cause of kind {@link Kind#INTERRUPTION} carrying a {@link CancellationException}
     */
    @Contract(value = "_ -> new", pure = true)
    public static Cause interruption(final String reason) {
        return new Cause(Kind.INTERRUPTION, new CancellationException(reason));
    }

    /**
     * Creates a timeout.
     *
     * @param limit the limit that was exceeded
     * @return a cause of kind {@link Kind#TIMEOUT} carrying a {@link TimeoutException}
     */
    @Contract(value = "_ -> new", pure = true)
    public static Cause timeout(final Duration limit) {
        return timeout(limit, null);
    }

    @Contract(value = "_, _ -> new", pure = true)
    static Cause timeout(final Duration limit, @Nullable final String name) {
        final var message = "Timed out after " + limit;
        return new Cause(Kind.TIMEOUT, new TimeoutException(name == null ? message : message + ": " + name));
    }

    /**
     * Classifies a throwable thrown by user code: checked exceptions are failures, a
     * {@link CancellationException} is an interruption, and everything else is a defect.
     * {@link CompletionException} and {@link ExecutionException} wrappers are removed first.
     *
     * @param thrown the throwable
     * @return the matching cause
     */
    @Contract(value = "_ -> new", pure = true)
    public static Cause of(final Throwable thrown) {
        final var error = unwrap(thrown);
        if (error instanceof CancellationException) return new Cause(Kind.INTERRUPTION, error);
        if (error instanceof RuntimeException || error instanceof Error) return defect(error);
        return failure(error);
    }

    /**
     * Classifies the failure of a future: like {@link #of(Throwable)}, except that unchecked exceptions are
     * failures too, because a future cannot tell expected from unexpected problems.
     *
     * @param thrown the throwable the future completed with
     * @return the matching cause
     */
    @Contract(value = "_ -> new", pure = true)
    static Cause ofFuture(final Throwable thrown) {
        final var error = unwrap(thrown);
        if (error instanceof CancellationException) return new Cause(Kind.INTERRUPTION, error);
        if (error instanceof Error) return defect(error);
        return failure(error);
    }

    private static Throwable unwrap(final Throwable thrown) {
        var error = thrown;
        while ((error instanceof CompletionException || error instanceof ExecutionException) && error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    /**
     * Returns whether the virtual machine itself is in trouble, for example out of memory or stack.
     *
     * @return {@code true} if the error is a {@link VirtualMachineError}
     */
    @Contract(pure = true)
    public boolean isFatal() {
        return error instanceof VirtualMachineError;
    }

    /**
     * Returns whether this cause can be handled by recovery operators such as {@link Effect#recover}.
     * Everything except an interruption and a {@linkplain #isFatal() fatal error} can.
     *
     * @return {@code true} unless this is an interruption or a fatal error
     */
    @Contract(pure = true)
    public boolean isRecoverable() {
        return kind != Kind.INTERRUPTION && !isFatal();
    }

    /**
     * Returns a cause of the same kind carrying another throwable.
     *
     * @param error the new throwable
     * @return a new cause
     */
    @Contract(value = "_ -> new", pure = true)
    public Cause withError(final Throwable error) {
        return new Cause(kind, error);
    }
}
