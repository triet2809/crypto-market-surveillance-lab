package io.github.triet2809.surveillance.ingestion;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

// binance.enabled=false: a unit test must not depend on the internet or on Binance being up
@SpringBootTest(properties = "binance.enabled=false")
class IngestionApplicationTest {

    @Test
    void contextLoads() {
        // Fails if the Spring context cannot start (bad config, missing bean, ...)
    }
}
