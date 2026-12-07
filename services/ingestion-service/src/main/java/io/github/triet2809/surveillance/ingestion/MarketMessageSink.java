package io.github.triet2809.surveillance.ingestion;

import io.github.triet2809.surveillance.common.MarketMessage;

/** Where parsed messages go. Session 2: the log. Session 3: Kafka. The WebSocket code doesn't care. */
public interface MarketMessageSink {

    void accept(MarketMessage message);
}
