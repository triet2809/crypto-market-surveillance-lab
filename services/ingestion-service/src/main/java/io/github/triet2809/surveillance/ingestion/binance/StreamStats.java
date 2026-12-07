package io.github.triet2809.surveillance.ingestion.binance;

import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Counters written by the WebSocket thread and read + reset by the logging thread every few
 * seconds. Temporary: replaced by Micrometer metrics (Actuator) later in Phase 1.
 * Reading and resetting are not one atomic step; a few messages may land in the next window,
 * which is fine for a log line.
 */
final class StreamStats {

    private final LongAdder frames = new LongAdder();
    private final LongAdder closedKlines = new LongAdder();
    private final LongAdder parseErrors = new LongAdder();
    private final Map<String, LongAdder> tradesBySymbol = new ConcurrentHashMap<>();
    private final AtomicLong maxLagMillis = new AtomicLong(Long.MIN_VALUE);
    private final AtomicLong reconnectsTotal = new AtomicLong();

    void onFrame() {
        frames.increment();
    }

    /** @param lagMillis our receive time − exchange trade time (includes clock difference!) */
    void onTrade(String symbol, long lagMillis) {
        tradesBySymbol.computeIfAbsent(symbol, s -> new LongAdder()).increment();
        maxLagMillis.accumulateAndGet(lagMillis, Math::max);
    }

    void onClosedKline() {
        closedKlines.increment();
    }

    void onParseError() {
        parseErrors.increment();
    }

    void onReconnect() {
        reconnectsTotal.incrementAndGet();
    }

    String snapshotAndReset(Duration window) {
        double seconds = window.toMillis() / 1000.0;
        StringBuilder tradesPerSecond = new StringBuilder();
        new TreeMap<>(tradesBySymbol).forEach((symbol, count) ->
                tradesPerSecond.append(' ').append(symbol).append('=')
                        .append(String.format("%.1f", count.sumThenReset() / seconds)));
        long lag = maxLagMillis.getAndSet(Long.MIN_VALUE);
        return "last %ds: frames=%d | trades/s:%s | closed klines=%d | max lag=%s | parse errors=%d | reconnects total=%d"
                .formatted(window.toSeconds(), frames.sumThenReset(),
                        tradesPerSecond.isEmpty() ? " -" : tradesPerSecond,
                        closedKlines.sumThenReset(), lag == Long.MIN_VALUE ? "-" : lag + " ms",
                        parseErrors.sumThenReset(), reconnectsTotal.get());
    }
}
