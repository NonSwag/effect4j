package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.io.Serial;
import java.util.Arrays;

/**
 * Where a step was built, attached to its problem as suppressed exception. Only recorded when the system property
 * {@code effect4j.trace} is {@code true} as the library is loaded, because it is slow.
 */
final class Origin extends Throwable {
    static final boolean ENABLED = Boolean.getBoolean("effect4j.trace");

    @Serial
    private static final long serialVersionUID = 1L;

    Origin() {
        super("The step that failed was built here", null, false, true);
        final var trace = getStackTrace();
        var first = 0;
        while (first < trace.length - 1 && isInternal(trace[first])) first++;
        setStackTrace(Arrays.copyOfRange(trace, first, trace.length));
    }

    private static boolean isInternal(final StackTraceElement element) {
        final var name = element.getClassName();
        return name.equals(Effect.class.getName()) || name.equals(Op.class.getName())
                || name.startsWith(Op.class.getName() + "$") || name.equals(Origin.class.getName());
    }

    /**
     * Attaches an origin to a problem, unless a step closer to the problem already did.
     */
    static void attach(final Throwable problem, @Nullable final Origin origin) {
        if (origin == null) return;
        for (final var suppressed : problem.getSuppressed()) if (suppressed instanceof Origin) return;
        problem.addSuppressed(origin);
    }
}
