package io.github.triet2809.surveillance.common;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Value of topic {@code trades.raw} (key = symbol).
 * Prices and quantities are JSON strings to avoid floating-point rounding (see PLAN.md).
 * All timestamps are epoch milliseconds (UTC).
 *
 * @param runId       null for live data; identifies the replay run otherwise
 * @param tradeTime   exchange time of the trade (event time)
 * @param ingestTime  wall-clock time when our service received the trade
 */
public record TradeMessage(
        Source source,
        String runId,
        String symbol,
        long tradeId,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal price,
        @JsonFormat(shape = JsonFormat.Shape.STRING) BigDecimal qty,
        long tradeTime,
        TakerSide takerSide,
        long ingestTime) implements MarketMessage {

    public TradeMessage {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(symbol, "symbol");
        Objects.requireNonNull(price, "price");
        Objects.requireNonNull(qty, "qty");
        Objects.requireNonNull(takerSide, "takerSide");
    }
}
