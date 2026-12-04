package io.github.triet2809.surveillance.common;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Where a message came from. Live and replay share topics, so every message carries this. */
public enum Source {
    @JsonProperty("live") LIVE,
    @JsonProperty("replay") REPLAY
}
