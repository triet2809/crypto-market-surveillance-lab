package io.github.triet2809.surveillance.ingestion.binance;

import io.github.triet2809.surveillance.common.KlineMessage;
import io.github.triet2809.surveillance.common.MarketMessage;
import io.github.triet2809.surveillance.common.TradeMessage;
import io.github.triet2809.surveillance.ingestion.MarketMessageSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Keeps one WebSocket connection to Binance's combined stream alive and hands every parsed
 * message to the {@link MarketMessageSink}.
 *
 * <p>Connection lifecycle: connect → receive frames → (server close | network error | silence
 * longer than idle-timeout) → wait with backoff → connect again. Binance also closes every
 * connection after 24 h, so reconnecting is normal operation, not an exceptional case.
 *
 * <p>Threads: WebSocket callbacks run on HttpClient threads; everything that changes the
 * connection (connect, reconnect, watchdog) runs on one scheduler thread, so two failure
 * signals for the same connection (e.g. onError then onClose) cannot start two reconnects.
 */
@Component
@ConditionalOnProperty(prefix = "binance", name = "enabled", havingValue = "true", matchIfMissing = true)
public class BinanceStreamClient implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BinanceStreamClient.class);
    private static final Duration STATS_INTERVAL = Duration.ofSeconds(10);
    private static final Duration WATCHDOG_INTERVAL = Duration.ofSeconds(5);
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);

    private final BinanceProperties props;
    private final BinanceMessageParser parser;
    private final MarketMessageSink sink;
    private final Backoff backoff;
    private final StreamStats stats = new StreamStats();
    private final HttpClient httpClient = HttpClient.newHttpClient();
    // Non-daemon on purpose: this service has no web server yet, and this thread is what keeps
    // the JVM running after main() returns.
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "binance-ws");
        thread.setDaemon(false);
        return thread;
    });

    private volatile boolean running;
    private volatile Connection current; // null while waiting to reconnect

    public BinanceStreamClient(BinanceProperties props, BinanceMessageParser parser, MarketMessageSink sink) {
        this.props = props;
        this.parser = parser;
        this.sink = sink;
        this.backoff = new Backoff(props.initialBackoff(), props.maxBackoff());
    }

    // ---- SmartLifecycle: Spring calls start() after all beans are ready, stop() on shutdown

    @Override
    public void start() {
        running = true;
        log.info("Watchlist ({}): {}", props.symbols().size(), props.symbols());
        scheduler.execute(this::connect);
        long watchdogMs = WATCHDOG_INTERVAL.toMillis();
        scheduler.scheduleAtFixedRate(this::checkIdle, watchdogMs, watchdogMs, TimeUnit.MILLISECONDS);
        long statsMs = STATS_INTERVAL.toMillis();
        scheduler.scheduleAtFixedRate(() -> log.info(stats.snapshotAndReset(STATS_INTERVAL)),
                statsMs, statsMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        running = false;
        Connection connection = current;
        if (connection != null) {
            connection.close();
        }
        scheduler.shutdownNow();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    // ---- connection management (scheduler thread only)

    private void connect() {
        if (!running) {
            return;
        }
        Connection connection = new Connection();
        current = connection;
        log.info("Connecting to {}", props.baseUri());
        log.debug("Stream URI: {}", props.streamUri());
        httpClient.newWebSocketBuilder()
                .connectTimeout(CONNECT_TIMEOUT)
                .buildAsync(props.streamUri(), connection)
                .whenComplete((webSocket, error) -> {
                    if (error != null) {
                        reconnect(connection, "connect failed: " + error);
                    }
                });
    }

    /** Safe to call from any thread, any number of times per connection. */
    private void reconnect(Connection failed, String reason) {
        try {
            scheduler.execute(() -> {
                if (!running || failed != current) {
                    return; // shutting down, or this connection was already replaced
                }
                current = null;
                failed.abort();
                stats.onReconnect();
                long delay = backoff.nextDelayMillis();
                log.warn("WebSocket down ({}); reconnecting in {} ms", reason, delay);
                scheduler.schedule(this::connect, delay, TimeUnit.MILLISECONDS);
            });
        } catch (RejectedExecutionException e) {
            // scheduler already shut down → application is stopping, nothing to do
        }
    }

    /**
     * A dead network often does NOT produce an error: TCP just stays silent. Binance pings
     * every ~20 s, so if nothing at all arrived for idle-timeout, the connection is dead.
     */
    private void checkIdle() {
        Connection connection = current;
        if (connection != null && connection.idleFor().compareTo(props.idleTimeout()) > 0) {
            reconnect(connection, "nothing received for " + connection.idleFor().toSeconds() + " s");
        }
    }

    // ---- frame handling (WebSocket thread)

    private void handle(String frame) {
        long ingestTime = System.currentTimeMillis();
        stats.onFrame();
        Optional<MarketMessage> parsed;
        try {
            parsed = parser.parse(frame, ingestTime);
        } catch (RuntimeException e) {
            // One bad frame must not kill the connection: count it, log it, keep going
            stats.onParseError();
            log.warn("Unparseable frame ({}): {}", e.getMessage(), abbreviate(frame));
            return;
        }
        parsed.ifPresent(message -> {
            switch (message) {
                case TradeMessage t -> stats.onTrade(t.symbol(), ingestTime - t.tradeTime());
                case KlineMessage k -> stats.onClosedKline();
            }
            sink.accept(message);
        });
    }

    private static String abbreviate(String s) {
        return s.length() <= 300 ? s : s.substring(0, 300) + "...";
    }

    /** One WebSocket connection attempt. A new instance per (re)connect. */
    private final class Connection implements WebSocket.Listener {

        private final StringBuilder partial = new StringBuilder(); // only touched by the WebSocket thread
        private volatile WebSocket webSocket;
        private volatile long lastActivityNanos = System.nanoTime();
        private boolean receivedData;

        @Override
        public void onOpen(WebSocket webSocket) {
            this.webSocket = webSocket;
            log.info("Connected");
            webSocket.request(1); // flow control: "send me 1 more message"
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            touch();
            partial.append(data); // a large message may arrive in several parts
            if (last) {
                if (!receivedData) {
                    receivedData = true;
                    backoff.reset(); // only a connection that delivers data counts as healthy
                }
                String frame = partial.toString();
                partial.setLength(0);
                handle(frame);
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
            // The JDK client replies Pong automatically; we only note that the link is alive
            touch();
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            reconnect(this, "closed by server: " + statusCode + " " + reason);
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            reconnect(this, error.toString());
        }

        Duration idleFor() {
            return Duration.ofNanos(System.nanoTime() - lastActivityNanos);
        }

        void abort() {
            WebSocket ws = webSocket;
            if (ws != null) {
                ws.abort();
            }
        }

        void close() {
            WebSocket ws = webSocket;
            if (ws != null) {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "shutdown");
            }
        }

        private void touch() {
            lastActivityNanos = System.nanoTime();
        }
    }
}
