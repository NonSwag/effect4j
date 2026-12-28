import org.jspecify.annotations.NullMarked;

/**
 * Lazy, composable descriptions of work with first-class thread contexts.
 */
@NullMarked
module dev.nonswag.effect {
    exports dev.nonswag.effect;

    requires static org.jetbrains.annotations;
    requires static org.jspecify;
}
