package io.github.triet2809.surveillance.ingestion.binance;

import io.github.triet2809.surveillance.common.KlineMessage;
import io.github.triet2809.surveillance.common.MarketMessage;
import io.github.triet2809.surveillance.common.Source;
import io.github.triet2809.surveillance.common.TakerSide;
import io.github.triet2809.surveillance.common.TradeMessage;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Frames follow the format of Binance's combined stream; the values are made up. */
class BinanceMessageParserTest {

    private static final long INGEST_TIME = 1733300000150L;

    private final BinanceMessageParser parser = new BinanceMessageParser(JsonMapper.builder().build());

    private static String tradeFrame(boolean buyerIsMaker) {
        return """
                {"stream":"btcusdt@trade","data":{"e":"trade","E":1733300000125,"s":"BTCUSDT",
                 "t":4321098765,"p":"97123.45000000","q":"0.00150000","T":1733300000123,
                 "m":%s,"M":true}}
                """.formatted(buyerIsMaker);
    }

    private static String klineFrame(boolean closed) {
        // v/V and q/Q have different values on purpose: catches a case-insensitive mix-up
        return """
                {"stream":"ethusdt@kline_1m","data":{"e":"kline","E":1733300040001,"s":"ETHUSDT",
                 "k":{"t":1733299980000,"T":1733300039999,"s":"ETHUSDT","i":"1m","f":100,"L":200,
                      "o":"3600.10","c":"3605.50","h":"3610.00","l":"3599.90",
                      "v":"12.5000","n":101,"x":%s,"q":"45050.75","V":"7.2500","Q":"26130.40","B":"0"}}}
                """.formatted(closed);
    }

    @Test
    void parsesTrade() {
        Optional<MarketMessage> parsed = parser.parse(tradeFrame(false), INGEST_TIME);

        assertThat(parsed).contains(new TradeMessage(Source.LIVE, null, "BTCUSDT", 4321098765L,
                new BigDecimal("97123.45000000"), new BigDecimal("0.00150000"),
                1733300000123L, TakerSide.BUY, INGEST_TIME));
    }

    @Test
    void buyerIsMakerMeansTakerSold() {
        TradeMessage trade = (TradeMessage) parser.parse(tradeFrame(true), INGEST_TIME).orElseThrow();

        assertThat(trade.takerSide()).isEqualTo(TakerSide.SELL);
    }

    @Test
    void usesTradeTimeNotEventTime() {
        // "E" = when Binance sent the event, "T" = when the trade happened. We want "T".
        TradeMessage trade = (TradeMessage) parser.parse(tradeFrame(false), INGEST_TIME).orElseThrow();

        assertThat(trade.tradeTime()).isEqualTo(1733300000123L);
    }

    @Test
    void parsesClosedKline() {
        Optional<MarketMessage> parsed = parser.parse(klineFrame(true), INGEST_TIME);

        assertThat(parsed).contains(new KlineMessage(Source.LIVE, null, "ETHUSDT",
                1733299980000L, 1733300039999L,
                new BigDecimal("3600.10"), new BigDecimal("3610.00"),
                new BigDecimal("3599.90"), new BigDecimal("3605.50"),
                new BigDecimal("12.5000"), new BigDecimal("45050.75"), 101L,
                new BigDecimal("7.2500"), new BigDecimal("26130.40")));
    }

    @Test
    void dropsKlineThatIsStillOpen() {
        // Using an unfinished candle would be look-ahead: its close/volume will still change
        assertThat(parser.parse(klineFrame(false), INGEST_TIME)).isEmpty();
    }

    @Test
    void ignoresUnknownEventType() {
        String frame = """
                {"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT"}}""";

        assertThat(parser.parse(frame, INGEST_TIME)).isEmpty();
    }

    @Test
    void rejectsFrameWithoutData() {
        assertThatThrownBy(() -> parser.parse("{\"result\":null,\"id\":1}", INGEST_TIME))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidJson() {
        assertThatThrownBy(() -> parser.parse("{not json", INGEST_TIME))
                .isInstanceOf(JacksonException.class);
    }

    @Test
    void rejectsTradeWithMissingField() {
        String withoutTradeId = tradeFrame(false).replace("\"t\":4321098765,", "");

        assertThatThrownBy(() -> parser.parse(withoutTradeId, INGEST_TIME))
                .isInstanceOf(JacksonException.class)
                .hasMessageContaining("'t'");
    }
}
