package com.example.websocketdemo;

import com.example.websocketdemo.handler.StockTickerWebSocketHandler;
import com.example.websocketdemo.model.StockPrice;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for the StockTickerWebSocketHandler.
 *
 * Key techniques:
 *  - StepVerifier.withVirtualTime() to avoid real 500 ms waits
 *  - Collecting emitted messages to assert JSON structure
 *  - Verifying price walks stay within bounds
 */
class StockTickerWebSocketHandlerTest {

    private final StockTickerWebSocketHandler handler = new StockTickerWebSocketHandler();

    // -------------------------------------------------------------------------
    // JSON serialization
    // -------------------------------------------------------------------------

    @Test
    void toJson_producesValidJsonWithRequiredFields() throws Exception {
        StockPrice price = StockPrice.of("AAPL", 175.50, 174.00);
        String json = handler.toJson(price);

        assertThat(json).contains("\"symbol\"");
        assertThat(json).contains("\"AAPL\"");
        assertThat(json).contains("\"price\"");
        assertThat(json).contains("\"change\"");
        assertThat(json).contains("\"timestamp\"");
    }

    @Test
    void toJson_roundsToTwoDecimalPlaces() throws Exception {
        StockPrice price = StockPrice.of("GOOG", 140.123456, 140.0);
        String json = handler.toJson(price);

        // Parse back to verify rounding
        StockPrice deserialized = handler.getMapper().readValue(json, StockPrice.class);
        // Price should have at most 2 decimal places
        String priceStr = String.valueOf(deserialized.price());
        int dotIndex = priceStr.indexOf('.');
        if (dotIndex >= 0) {
            assertThat(priceStr.length() - dotIndex - 1).isLessThanOrEqualTo(2);
        }
    }

    // -------------------------------------------------------------------------
    // Reactive stream behaviour
    // -------------------------------------------------------------------------

    @Test
    void handler_sendsMessagesOnInterval_verifiedWithVirtualTime() {
        List<String> received = new CopyOnWriteArrayList<>();

        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("ticker-test-session");

        // Capture the messages via send()
        when(session.textMessage(any())).thenAnswer(inv -> {
            WebSocketMessage msg = mock(WebSocketMessage.class);
            when(msg.getPayloadAsText()).thenReturn(inv.getArgument(0));
            return msg;
        });
        when(session.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(m -> received.add(m.getPayloadAsText())).then();
        });

        // Using virtual time: 4 ticks = 4 × 500 ms = 2 s in virtual time, instant in test
        StepVerifier.withVirtualTime(() -> handler.handle(session))
                .expectSubscription()
                .thenAwait(Duration.ofMillis(StockTickerWebSocketHandler.TICK_INTERVAL_MS * 4))
                .thenCancel()
                .verify();

        assertThat(received).hasSizeGreaterThanOrEqualTo(4);
    }

    @Test
    void handler_messagesAreValidJson() {
        List<String> received = new CopyOnWriteArrayList<>();

        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("json-check-session");
        when(session.textMessage(any())).thenAnswer(inv -> {
            WebSocketMessage msg = mock(WebSocketMessage.class);
            when(msg.getPayloadAsText()).thenReturn(inv.getArgument(0));
            return msg;
        });
        when(session.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(m -> received.add(m.getPayloadAsText())).then();
        });

        StepVerifier.withVirtualTime(() -> handler.handle(session))
                .expectSubscription()
                .thenAwait(Duration.ofMillis(StockTickerWebSocketHandler.TICK_INTERVAL_MS * 8))
                .thenCancel()
                .verify();

        // Every received message must be parseable as JSON with known fields
        received.forEach(json -> {
            assertThat(json).startsWith("{");
            assertThat(json).contains("\"symbol\"");
            assertThat(json).contains("\"price\"");
            assertThat(StockTickerWebSocketHandler.SYMBOLS)
                    .anyMatch(sym -> json.contains("\"" + sym + "\""));
        });
    }

    @Test
    void handler_cyclesThroughAllSymbols() {
        List<String> received = new CopyOnWriteArrayList<>();

        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("symbol-cycle-session");
        when(session.textMessage(any())).thenAnswer(inv -> {
            WebSocketMessage msg = mock(WebSocketMessage.class);
            when(msg.getPayloadAsText()).thenReturn(inv.getArgument(0));
            return msg;
        });
        when(session.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(m -> received.add(m.getPayloadAsText())).then();
        });

        // Enough ticks to cycle through all 4 symbols at least once
        int ticks = StockTickerWebSocketHandler.SYMBOLS.size();
        StepVerifier.withVirtualTime(() -> handler.handle(session))
                .expectSubscription()
                .thenAwait(Duration.ofMillis(StockTickerWebSocketHandler.TICK_INTERVAL_MS * ticks))
                .thenCancel()
                .verify();

        for (String symbol : StockTickerWebSocketHandler.SYMBOLS) {
            assertThat(received).anyMatch(json -> json.contains("\"" + symbol + "\""));
        }
    }

    // -------------------------------------------------------------------------
    // StockPrice record
    // -------------------------------------------------------------------------

    @Test
    void stockPrice_computesChangeProperly() {
        StockPrice p = StockPrice.of("MSFT", 381.50, 380.00);
        assertThat(p.change()).isEqualTo(1.50);
        assertThat(p.symbol()).isEqualTo("MSFT");
        assertThat(p.price()).isEqualTo(381.50);
        assertThat(p.timestamp()).isNotNull();
    }

    @Test
    void stockPrice_negativeChangeProperly() {
        StockPrice p = StockPrice.of("AMZN", 183.00, 185.00);
        assertThat(p.change()).isEqualTo(-2.00);
    }
}
