package io.github.triet2809.surveillance.common;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Value of topic {@code klines.1m} (key = symbol). Only CLOSED candles are published, so a
 * consumer may use a kline as soon as it receives it without look-ahead.
 * All timestamps are epoch milliseconds (UTC).
 */
public record KlineMessage(
        Source source,
        String runId,
        String symbol,
        long openTime,
        long closeTime,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal open,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal high,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal low,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal close,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal volume,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal quoteVolume,
        long trades,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal takerBuyBase,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal takerBuyQuote) implements MarketMessage {

    public KlineMessage {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(symbol, "symbol");
        Objects.requireNonNull(open, "open");
        Objects.requireNonNull(high, "high");
        Objects.requireNonNull(low, "low");
        Objects.requireNonNull(close, "close");
        Objects.requireNonNull(volume, "volume");
        Objects.requireNonNull(quoteVolume, "quoteVolume");
        Objects.requireNonNull(takerBuyBase, "takerBuyBase");
        Objects.requireNonNull(takerBuyQuote, "takerBuyQuote");
    }
}
