package io.github.triet2809.surveillance.ingestion.binance;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class BackoffTest {

    // Random → repeat to cover many draws
    @RepeatedTest(50)
    void delayDoublesUpToMaxWithJitter() {
        Backoff backoff = new Backoff(Duration.ofSeconds(1), Duration.ofSeconds(10));

        assertThat(backoff.nextDelayMillis()).isBetween(500L, 1_000L);   // cap 1 s
        assertThat(backoff.nextDelayMillis()).isBetween(1_000L, 2_000L); // cap 2 s
        assertThat(backoff.nextDelayMillis()).isBetween(2_000L, 4_000L); // cap 4 s
        assertThat(backoff.nextDelayMillis()).isBetween(4_000L, 8_000L); // cap 8 s
        for (int i = 0; i < 100; i++) {                                  // cap stays 10 s
            assertThat(backoff.nextDelayMillis()).isBetween(5_000L, 10_000L);
        }
    }

    @Test
    void resetStartsOverFromInitialDelay() {
        Backoff backoff = new Backoff(Duration.ofSeconds(1), Duration.ofSeconds(60));
        for (int i = 0; i < 10; i++) {
            backoff.nextDelayMillis();
        }

        backoff.reset();

        assertThat(backoff.nextDelayMillis()).isBetween(500L, 1_000L);
    }

    @Test
    void rejectsMaxSmallerThanInitial() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Backoff(Duration.ofSeconds(10), Duration.ofSeconds(1)));
    }
}
