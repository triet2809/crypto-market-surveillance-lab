package io.github.triet2809.surveillance.ingestion.binance;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Settings under {@code binance.*} in application.yml. Validated at startup: a bad watchlist
 * stops the service immediately instead of failing later inside the WebSocket.
 */
@ConfigurationProperties(prefix = "binance")
public record BinanceProperties(
        URI baseUri,
        List<String> symbols,
        Duration idleTimeout,
        Duration initialBackoff,
        Duration maxBackoff) {

    // Symbols end up inside a URL: allow-list the characters instead of escaping them
    private static final Pattern SYMBOL = Pattern.compile("[A-Z0-9]{2,20}");
    private static final int MAX_STREAMS_PER_CONNECTION = 1024;
    private static final int STREAMS_PER_SYMBOL = 2; // @trade + @kline_1m

    public BinanceProperties {
        Objects.requireNonNull(baseUri, "binance.base-uri");
        Objects.requireNonNull(idleTimeout, "binance.idle-timeout");
        Objects.requireNonNull(initialBackoff, "binance.initial-backoff");
        Objects.requireNonNull(maxBackoff, "binance.max-backoff");
        if (symbols == null || symbols.isEmpty()) {
            throw new IllegalArgumentException("binance.symbols must not be empty");
        }
        // Locale.ROOT: toUpperCase() with a Turkish locale turns "i" into "İ"
        symbols = symbols.stream().map(s -> s.trim().toUpperCase(Locale.ROOT)).distinct().toList();
        for (String symbol : symbols) {
            if (!SYMBOL.matcher(symbol).matches()) {
                throw new IllegalArgumentException("Invalid symbol in binance.symbols: '" + symbol + "'");
            }
        }
        if (symbols.size() * STREAMS_PER_SYMBOL > MAX_STREAMS_PER_CONNECTION) {
            throw new IllegalArgumentException("Too many symbols for one connection: " + symbols.size());
        }
    }

    /** e.g. {@code wss://.../stream?streams=btcusdt@trade/btcusdt@kline_1m/ethusdt@trade/...} */
    public URI streamUri() {
        String streams = symbols.stream()
                .map(s -> s.toLowerCase(Locale.ROOT))
                .flatMap(s -> Stream.of(s + "@trade", s + "@kline_1m"))
                .collect(Collectors.joining("/"));
        return URI.create(baseUri + "?streams=" + streams);
    }
}
