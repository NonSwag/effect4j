package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.time.Duration;

/**
 * What an effect was doing when {@link EffectRuntime#effects()} was called.
 *
 * @param name    the name given with {@link Effect#named(String)}, or {@code null}
 * @param context the name of the {@link Context} it is in, or {@code null} if it has not entered one
 * @param age     how long ago it started, or for an awaited effect, how long ago it first had to wait
 * @param state   {@code "running"}, or what it waits for, such as {@code "waiting for a timeout"}
 */
public record RunningEffect(@Nullable String name, @Nullable String context, Duration age, String state) {
}
