package io.github.triet2809.surveillance.ingestion;

import io.github.triet2809.surveillance.common.KlineMessage;
import io.github.triet2809.surveillance.common.MarketMessage;
import io.github.triet2809.surveillance.common.TradeMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;

/** Temporary sink: prints messages. Replaced by a Kafka producer in session 3. */
@Component
public class LoggingSink implements MarketMessageSink {

    private static final Logger log = LoggerFactory.getLogger(LoggingSink.class);

    @Override
    public void accept(MarketMessage message) {
        // No `default` branch: MarketMessage is sealed, so the compiler checks all cases are covered
        switch (message) {
            case TradeMessage t -> log.debug("trade {} {} qty={} price={} lag={}ms",
                    t.symbol(), t.takerSide(), t.qty(), t.price(), t.ingestTime() - t.tradeTime());
            case KlineMessage k -> log.info("kline {} {} O={} H={} L={} C={} vol={} trades={} takerBuy={}",
                    k.symbol(), Instant.ofEpochMilli(k.openTime()), k.open(), k.high(), k.low(), k.close(),
                    k.volume(), k.trades(), k.takerBuyBase());
        }
    }
}
