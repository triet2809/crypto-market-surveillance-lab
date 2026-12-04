package io.github.triet2809.surveillance.common;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

class MessageJsonTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static TradeMessage sampleTrade() {
        return new TradeMessage(Source.LIVE, null, "PEPEUSDT", 123456789L,
                new BigDecimal("0.00001234"), new BigDecimal("1500000"),
                1733300000123L, TakerSide.BUY, 1733300000150L);
    }

    @Test
    void tradePricesAreSerializedAsStrings() {
        JsonNode json = mapper.readTree(mapper.writeValueAsString(sampleTrade()));

        assertThat(json.get("price").isString()).isTrue();
        assertThat(json.get("price").asString()).isEqualTo("0.00001234");
        assertThat(json.get("qty").asString()).isEqualTo("1500000");
        assertThat(json.get("source").asString()).isEqualTo("live");
        assertThat(json.get("runId").isNull()).isTrue();
    }

    @Test
    void tradeRoundTripIsLossless() {
        TradeMessage original = sampleTrade();

        TradeMessage parsed = mapper.readValue(mapper.writeValueAsString(original), TradeMessage.class);

        // Record equals compares BigDecimal with equals(): value AND scale must survive
        assertThat(parsed).isEqualTo(original);
    }

    @Test
    void klineRoundTripIsLossless() {
        KlineMessage original = new KlineMessage(Source.REPLAY, "run-1", "PEPEUSDT",
                1733299980000L, 1733300039999L,
                new BigDecimal("0.00001230"), new BigDecimal("0.00001250"),
                new BigDecimal("0.00001220"), new BigDecimal("0.00001234"),
                new BigDecimal("98000000"), new BigDecimal("1209.5"), 412L,
                new BigDecimal("51000000"), new BigDecimal("629.1"));

        KlineMessage parsed = mapper.readValue(mapper.writeValueAsString(original), KlineMessage.class);

        assertThat(parsed).isEqualTo(original);
    }

    @Test
    void takerSideFollowsBinanceBuyerIsMakerFlag() {
        assertThat(TakerSide.fromBuyerIsMaker(true)).isEqualTo(TakerSide.SELL);
        assertThat(TakerSide.fromBuyerIsMaker(false)).isEqualTo(TakerSide.BUY);
    }

    @Test
    void missingRequiredFieldFailsFast() {
        assertThatNullPointerException()
                .isThrownBy(() -> new TradeMessage(Source.LIVE, null, null, 1L,
                        BigDecimal.ONE, BigDecimal.ONE, 0L, TakerSide.BUY, 0L))
                .withMessage("symbol");
    }
}
