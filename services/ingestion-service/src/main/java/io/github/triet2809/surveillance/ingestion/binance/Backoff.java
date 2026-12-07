package io.github.triet2809.surveillance.ingestion.binance;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Exponential backoff with "equal jitter": the n-th delay is random in [cap/2, cap] where
 * cap = min(max, initial × 2ⁿ). Exponential → we don't hammer a server that is down;
 * jitter → many clients that dropped at the same moment don't all reconnect at the same moment.
 */
final class Backoff {

    private final long initialMillis;
    private final long maxMillis;
    private int attempt;

    Backoff(Duration initial, Duration max) {
        if (initial.isNegative() || initial.isZero() || max.compareTo(initial) < 0) {
            throw new IllegalArgumentException("Need 0 < initial <= max, got " + initial + " / " + max);
        }
        this.initialMillis = initial.toMillis();
        this.maxMillis = max.toMillis();
    }

    synchronized long nextDelayMillis() {
        long cap = Math.min(maxMillis, initialMillis << Math.min(attempt, 20)); // shift limit: no overflow
        attempt++;
        long half = cap / 2;
        return half + ThreadLocalRandom.current().nextLong(cap - half + 1);
    }

    /** Called once a connection actually delivers data. */
    synchronized void reset() {
        attempt = 0;
    }
}
