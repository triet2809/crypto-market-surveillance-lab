package io.github.triet2809.surveillance.persister;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** All Kafka topics → TimescaleDB (idempotent writes, see D-008). */
@SpringBootApplication
public class PersisterApplication {

    public static void main(String[] args) {
        SpringApplication.run(PersisterApplication.class, args);
    }
}
