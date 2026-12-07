package io.github.triet2809.surveillance.common;

/**
 * Any message produced from market data. {@code sealed}: the compiler knows every subtype, so a
 * {@code switch} over a MarketMessage without {@code default} fails to compile when a new type
 * is added and not handled.
 */
public sealed interface MarketMessage permits TradeMessage, KlineMessage {

    Source source();

    String runId();

    /** Also the Kafka key: one symbol → one partition → per-symbol ordering. */
    String symbol();
}
