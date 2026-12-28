import org.jspecify.annotations.NullMarked;

/**
 * Helps to test code that uses effects.
 */
@NullMarked
module dev.nonswag.effect.test {
    exports dev.nonswag.effect.test;

    requires transitive dev.nonswag.effect;

    requires static org.jspecify;
}
