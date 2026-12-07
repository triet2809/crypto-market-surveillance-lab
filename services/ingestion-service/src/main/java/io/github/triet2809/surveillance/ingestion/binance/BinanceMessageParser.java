package io.github.triet2809.surveillance.ingestion.binance;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.triet2809.surveillance.common.KlineMessage;
import io.github.triet2809.surveillance.common.MarketMessage;
import io.github.triet2809.surveillance.common.Source;
import io.github.triet2809.surveillance.common.TakerSide;
import io.github.triet2809.surveillance.common.TradeMessage;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Turns one combined-stream frame {@code {"stream": "...", "data": {...}}} into our own message
 * types. Pure function (no I/O, no clock) → easy to unit test with recorded frames.
 */
@Component
public class BinanceMessageParser {

    private final JsonMapper mapper;

    public BinanceMessageParser(JsonMapper mapper) {
        this.mapper = mapper;
    }

    /**
     * @param ingestTime wall-clock millis when the frame was received (stored in TradeMessage)
     * @return the message to publish, or empty for frames we drop on purpose: klines that are
     *         still open (would be look-ahead) and event types we don't subscribe to
     * @throws tools.jackson.core.JacksonException if the frame is not valid JSON or a required field is missing
     * @throws IllegalArgumentException if the frame is not a combined-stream frame
     */
    public Optional<MarketMessage> parse(String frame, long ingestTime) {
        JsonNode data = mapper.readTree(frame).get("data");
        if (data == null) {
            throw new IllegalArgumentException("Not a combined-stream frame (no 'data' field)");
        }
        JsonNode eventType = data.get("e");
        return switch (eventType == null ? "" : eventType.asString()) {
            case "trade" -> Optional.of(toTradeMessage(mapper.treeToValue(data, Trade.class), ingestTime));
            case "kline" -> {
                Kline k = mapper.treeToValue(data, KlineEvent.class).kline();
                yield k.closed() ? Optional.of(toKlineMessage(k)) : Optional.empty();
            }
            default -> Optional.empty();
        };
    }

    private static TradeMessage toTradeMessage(Trade t, long ingestTime) {
        return new TradeMessage(Source.LIVE, null, t.symbol(), t.tradeId(), t.price(), t.qty(),
                t.tradeTime(), TakerSide.fromBuyerIsMaker(t.buyerIsMaker()), ingestTime);
    }

    private static KlineMessage toKlineMessage(Kline k) {
        return new KlineMessage(Source.LIVE, null, k.symbol(), k.openTime(), k.closeTime(),
                k.open(), k.high(), k.low(), k.close(), k.volume(), k.quoteVolume(), k.trades(),
                k.takerBuyBase(), k.takerBuyQuote());
    }

    // ---- Binance wire format. Field names are single letters and CASE-SENSITIVE: "t" ≠ "T", "q" ≠ "Q".
    // required = true: a missing field fails parsing instead of silently becoming 0 / false.

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Trade(
            @JsonProperty(value = "s", required = true) String symbol,
            @JsonProperty(value = "t", required = true) long tradeId,
            @JsonProperty(value = "p", required = true) BigDecimal price,
            @JsonProperty(value = "q", required = true) BigDecimal qty,
            @JsonProperty(value = "T", required = true) long tradeTime,
            @JsonProperty(value = "m", required = true) boolean buyerIsMaker) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record KlineEvent(@JsonProperty(value = "k", required = true) Kline kline) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Kline(
            @JsonProperty(value = "s", required = true) String symbol,
            @JsonProperty(value = "t", required = true) long openTime,
            @JsonProperty(value = "T", required = true) long closeTime,
            @JsonProperty(value = "o", required = true) BigDecimal open,
            @JsonProperty(value = "h", required = true) BigDecimal high,
            @JsonProperty(value = "l", required = true) BigDecimal low,
            @JsonProperty(value = "c", required = true) BigDecimal close,
            @JsonProperty(value = "v", required = true) BigDecimal volume,
            @JsonProperty(value = "q", required = true) BigDecimal quoteVolume,
            @JsonProperty(value = "n", required = true) long trades,
            @JsonProperty(value = "V", required = true) BigDecimal takerBuyBase,
            @JsonProperty(value = "Q", required = true) BigDecimal takerBuyQuote,
            @JsonProperty(value = "x", required = true) boolean closed) {
    }
}
