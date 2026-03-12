package com.example.websocketdemo.handler;

import com.example.websocketdemo.model.StockPrice;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Random;

/**
 * Demonstrates reactive server-push over WebSocket.
 *
 * On connect, the server streams simulated stock price ticks as JSON to
 * the client using Flux.interval() — no messages from the client are needed.
 * This is a classic "hot" stream pattern in reactive programming.
 *
 * Operators demonstrated:
 *   - Flux.interval()       : emit on a fixed schedule
 *   - scan()                : accumulate previous price for delta calculation
 *   - map()                 : transform tick index into domain objects
 *   - onErrorResume()       : survive serialization failures gracefully
 */
@Component
public class StockTickerWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(StockTickerWebSocketHandler.class);

    static final List<String> SYMBOLS = List.of("AAPL", "GOOG", "MSFT", "AMZN");
    static final double TICK_INTERVAL_MS = 500;

    // Base prices indexed parallel to SYMBOLS
    private static final double[] BASE_PRICES = {175.0, 140.0, 380.0, 185.0};

    private final ObjectMapper mapper;
    private final Random random = new Random();

    public StockTickerWebSocketHandler() {
        this.mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    // Package-visible for testing
    ObjectMapper getMapper() {
        return mapper;
    }

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        log.info("Ticker session opened: {}", session.getId());

        // Cycle through symbols on each tick; each symbol gets a separate price walk
        double[] prices = BASE_PRICES.clone();

        Flux<String> priceStream = Flux.interval(Duration.ofMillis((long) TICK_INTERVAL_MS))
                .map(tick -> {
                    int idx = (int) (tick % SYMBOLS.size());
                    double delta = (random.nextDouble() - 0.5) * 2.0; // ±$1 per tick
                    double prev = prices[idx];
                    prices[idx] = Math.max(1.0, prev + delta);
                    return StockPrice.of(SYMBOLS.get(idx), prices[idx], prev);
                })
                .map(this::toJson)
                .onErrorResume(e -> {
                    log.warn("Serialization error, skipping tick: {}", e.getMessage());
                    return Flux.empty();
                })
                .doFinally(sig -> log.info("Ticker session closed: {} ({})", session.getId(), sig));

        return session.send(priceStream.map(session::textMessage));
    }

    String toJson(StockPrice price) {
        try {
            return mapper.writeValueAsString(price);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }
}
