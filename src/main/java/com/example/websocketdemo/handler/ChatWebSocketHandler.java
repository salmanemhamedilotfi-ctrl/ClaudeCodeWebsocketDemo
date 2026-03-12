package com.example.websocketdemo.handler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A multi-client broadcast chat WebSocket handler using reactive streams.
 *
 * Demonstrates:
 * - Sinks.Many for multicasting messages to all connected clients
 * - ConcurrentHashMap to track active sessions
 * - Merging per-session receive streams into a shared broadcast sink
 */
@Component
public class ChatWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(ChatWebSocketHandler.class);

    // Shared sink: messages published here are broadcast to all subscribers
    private final Sinks.Many<String> chatSink = Sinks.many().multicast().onBackpressureBuffer();

    // Active sessions map for cleanup tracking
    private final Map<String, WebSocketSession> sessions = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        log.info("New chat session: {}", session.getId());
        sessions.put(session.getId(), session);

        // Broadcast incoming messages from this session to all clients
        Mono<Void> input = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .doOnNext(msg -> {
                    String broadcast = "[" + session.getId().substring(0, 8) + "]: " + msg;
                    log.info("Broadcasting: {}", broadcast);
                    chatSink.tryEmitNext(broadcast);
                })
                .doFinally(signal -> {
                    sessions.remove(session.getId());
                    log.info("Chat session removed: {} ({})", session.getId(), signal);
                })
                .then();

        // Send all broadcast messages to this session
        Flux<WebSocketMessage> output = chatSink.asFlux()
                .map(session::textMessage);

        return Mono.zip(input, session.send(output)).then();
    }

    public int getActiveSessionCount() {
        return sessions.size();
    }
}
