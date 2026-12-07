package io.github.triet2809.surveillance.ingestion.binance;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class BinancePropertiesTest {

    private static BinanceProperties withSymbols(List<String> symbols) {
        return new BinanceProperties(URI.create("wss://example.invalid/stream"), symbols,
                Duration.ofSeconds(60), Duration.ofSeconds(1), Duration.ofSeconds(60));
    }

    @Test
    void buildsCombinedStreamUriWithLowercaseSymbols() {
        BinanceProperties props = withSymbols(List.of("BTCUSDT", " ethusdt "));

        assertThat(props.symbols()).containsExactly("BTCUSDT", "ETHUSDT");
        assertThat(props.streamUri()).hasToString("wss://example.invalid/stream?streams="
                + "btcusdt@trade/btcusdt@kline_1m/ethusdt@trade/ethusdt@kline_1m");
    }

    @Test
    void removesDuplicateSymbols() {
        assertThat(withSymbols(List.of("BTCUSDT", "btcusdt")).symbols()).containsExactly("BTCUSDT");
    }

    @Test
    void rejectsSymbolThatCouldAlterTheUrl() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> withSymbols(List.of("BTCUSDT/evil@trade")))
                .withMessageContaining("Invalid symbol");
    }

    @Test
    void rejectsEmptyWatchlist() {
        assertThatIllegalArgumentException().isThrownBy(() -> withSymbols(List.of()));
    }
}
