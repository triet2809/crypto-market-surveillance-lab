package io.github.triet2809.surveillance.ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Binance WebSocket → Kafka topics {@code trades.raw} and {@code klines.1m}. */
@SpringBootApplication
@ConfigurationPropertiesScan // registers @ConfigurationProperties records such as BinanceProperties
public class IngestionApplication {

    public static void main(String[] args) {
        SpringApplication.run(IngestionApplication.class, args);
    }
}
