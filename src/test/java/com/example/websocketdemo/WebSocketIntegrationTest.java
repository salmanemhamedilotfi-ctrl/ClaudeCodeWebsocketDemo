package com.example.websocketdemo;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.client.ReactorNettyWebSocketClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Full end-to-end integration tests using a real embedded Netty server
 * and ReactorNettyWebSocketClient.
 *
 * These tests start the actual Spring application on a random port and
 * exercise every WebSocket endpoint over the wire.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WebSocketIntegrationTest {

    @LocalServerPort
    private int port;

    private final ReactorNettyWebSocketClient client = new ReactorNettyWebSocketClient();

    // -------------------------------------------------------------------------
    // Echo endpoint
    // -------------------------------------------------------------------------

    @Test
    void echoEndpoint_reflectsMessageWithPrefix() {
        Sinks.One<String> resultSink = Sinks.one();

        Mono<Void> session = client.execute(
                wsUri("/ws/echo"),
                ws -> {
                    Mono<Void> send = ws.send(Mono.just(ws.textMessage("Hello")));
                    Mono<Void> receive = ws.receive()
                            .map(WebSocketMessage::getPayloadAsText)
                            .next()
                            .doOnNext(resultSink::tryEmitValue)
                            .then();
                    return Mono.zip(send, receive).then();
                }
        );

        StepVerifier.create(session.timeout(Duration.ofSeconds(5)))
                .verifyComplete();

        assertThat(resultSink.asMono().block(Duration.ofSeconds(1)))
                .isEqualTo("Echo: Hello");
    }

    @Test
    void echoEndpoint_handlesMultipleMessages() {
        CopyOnWriteArrayList<String> responses = new CopyOnWriteArrayList<>();

        Mono<Void> session = client.execute(
                wsUri("/ws/echo"),
                ws -> {
                    Flux<WebSocketMessage> outgoing = Flux.just("one", "two", "three")
                            .map(ws::textMessage);
                    Mono<Void> send = ws.send(outgoing);
                    Mono<Void> receive = ws.receive()
                            .map(WebSocketMessage::getPayloadAsText)
                            .take(3)
                            .doOnNext(responses::add)
                            .then();
                    return Mono.zip(send, receive).then();
                }
        );

        StepVerifier.create(session.timeout(Duration.ofSeconds(5)))
                .verifyComplete();

        assertThat(responses).containsExactlyInAnyOrder(
                "Echo: one", "Echo: two", "Echo: three");
    }

    // -------------------------------------------------------------------------
    // Ticker endpoint
    // -------------------------------------------------------------------------

    @Test
    void tickerEndpoint_streamsJsonPriceUpdates() {
        CopyOnWriteArrayList<String> ticks = new CopyOnWriteArrayList<>();

        Mono<Void> session = client.execute(
                wsUri("/ws/ticker"),
                ws -> ws.receive()
                        .map(WebSocketMessage::getPayloadAsText)
                        .take(4)
                        .doOnNext(ticks::add)
                        .then()
        );

        StepVerifier.create(session.timeout(Duration.ofSeconds(10)))
                .verifyComplete();

        assertThat(ticks).hasSize(4);
        ticks.forEach(json -> {
            assertThat(json).contains("\"symbol\"");
            assertThat(json).contains("\"price\"");
            assertThat(json).contains("\"change\"");
            assertThat(json).contains("\"timestamp\"");
        });
    }

    @Test
    void tickerEndpoint_allKnownSymbolsAppearOverTime() {
        CopyOnWriteArrayList<String> ticks = new CopyOnWriteArrayList<>();

        // Collect enough ticks to have seen every symbol (4 symbols, take 8 ticks)
        Mono<Void> session = client.execute(
                wsUri("/ws/ticker"),
                ws -> ws.receive()
                        .map(WebSocketMessage::getPayloadAsText)
                        .take(8)
                        .doOnNext(ticks::add)
                        .then()
        );

        StepVerifier.create(session.timeout(Duration.ofSeconds(10)))
                .verifyComplete();

        for (String symbol : com.example.websocketdemo.handler.StockTickerWebSocketHandler.SYMBOLS) {
            assertThat(ticks).anyMatch(json -> json.contains("\"" + symbol + "\""));
        }
    }

    // -------------------------------------------------------------------------
    // Chat endpoint
    // -------------------------------------------------------------------------

    @Test
    void chatEndpoint_broadcastsToAllConnectedClients() throws Exception {
        CopyOnWriteArrayList<String> client1Received = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> client2Received = new CopyOnWriteArrayList<>();

        // Client 2 connects and waits for 1 message
        Mono<Void> client2 = client.execute(
                wsUri("/ws/chat"),
                ws -> ws.receive()
                        .map(WebSocketMessage::getPayloadAsText)
                        .take(1)
                        .doOnNext(client2Received::add)
                        .then()
        );

        // Client 1 connects, sends one message, and waits for 1 message (its own echo)
        Mono<Void> client1 = client.execute(
                wsUri("/ws/chat"),
                ws -> {
                    Mono<Void> send = ws.send(Flux.just(ws.textMessage("Broadcast test")));
                    Mono<Void> receive = ws.receive()
                            .map(WebSocketMessage::getPayloadAsText)
                            .take(1)
                            .doOnNext(client1Received::add)
                            .then();
                    return Mono.zip(send, receive).then();
                }
        );

        // Run both clients concurrently
        StepVerifier.create(
                        Mono.zip(client2.subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()),
                                        client1.subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()))
                                .then()
                                .timeout(Duration.ofSeconds(10))
                )
                .verifyComplete();

        assertThat(client1Received).anyMatch(m -> m.contains("Broadcast test"));
        assertThat(client2Received).anyMatch(m -> m.contains("Broadcast test"));
    }

    // -------------------------------------------------------------------------
    // Room endpoint
    // -------------------------------------------------------------------------

    @Test
    void roomEndpoint_messagesIsolatedByRoom() throws Exception {
        CopyOnWriteArrayList<String> sportsReceived = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> musicReceived = new CopyOnWriteArrayList<>();

        // Sports client: receives its own echo
        Mono<Void> sportsClient = client.execute(
                wsUri("/ws/room/sports"),
                ws -> Mono.zip(
                        ws.send(Flux.just(ws.textMessage("goal scored!"))),
                        ws.receive()
                                .map(WebSocketMessage::getPayloadAsText)
                                .take(1)
                                .doOnNext(sportsReceived::add)
                                .then()
                ).then()
        );

        // Music client: should receive nothing about sports
        Mono<Void> musicClient = client.execute(
                wsUri("/ws/room/music"),
                ws -> ws.receive()
                        .map(WebSocketMessage::getPayloadAsText)
                        .take(1)
                        .timeout(Duration.ofMillis(500), Mono.empty()) // expect nothing
                        .doOnNext(musicReceived::add)
                        .then()
        );

        StepVerifier.create(
                        Mono.zip(
                                        musicClient.subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()),
                                        sportsClient.subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                                ).then()
                                .timeout(Duration.ofSeconds(10))
                )
                .verifyComplete();

        assertThat(sportsReceived).anyMatch(m -> m.contains("goal scored!"));
        assertThat(musicReceived).noneMatch(m -> m.contains("goal scored!"));
    }

    @Test
    void roomEndpoint_twoClientsInSameRoomBothReceive() throws Exception {
        CopyOnWriteArrayList<String> r1 = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> r2 = new CopyOnWriteArrayList<>();

        Mono<Void> c2 = client.execute(
                wsUri("/ws/room/lounge"),
                ws -> ws.receive()
                        .map(WebSocketMessage::getPayloadAsText)
                        .take(1)
                        .doOnNext(r2::add)
                        .then()
        );

        Mono<Void> c1 = client.execute(
                wsUri("/ws/room/lounge"),
                ws -> Mono.zip(
                        ws.send(Flux.just(ws.textMessage("hey lounge"))),
                        ws.receive()
                                .map(WebSocketMessage::getPayloadAsText)
                                .take(1)
                                .doOnNext(r1::add)
                                .then()
                ).then()
        );

        StepVerifier.create(
                        Mono.zip(
                                        c2.subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()),
                                        c1.subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                                ).then()
                                .timeout(Duration.ofSeconds(10))
                )
                .verifyComplete();

        assertThat(r1).anyMatch(m -> m.contains("hey lounge"));
        assertThat(r2).anyMatch(m -> m.contains("hey lounge"));
    }

    // -------------------------------------------------------------------------
    // Status REST endpoint
    // -------------------------------------------------------------------------

    @Test
    void statusEndpoint_returnsRunningStatus() {
        org.springframework.web.reactive.function.client.WebClient webClient =
                org.springframework.web.reactive.function.client.WebClient.create("http://localhost:" + port);

        StepVerifier.create(
                        webClient.get().uri("/status")
                                .retrieve()
                                .bodyToMono(String.class)
                )
                .assertNext(body -> {
                    assertThat(body).contains("\"status\"");
                    assertThat(body).contains("running");
                    assertThat(body).contains("endpoints");
                })
                .verifyComplete();
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private URI wsUri(String path) {
        return URI.create("ws://localhost:" + port + path);
    }
}
