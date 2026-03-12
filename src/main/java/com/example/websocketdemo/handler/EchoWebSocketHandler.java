package com.example.websocketdemo.handler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Mono;

/**
 * A simple echo WebSocket handler using reactive streams.
 *
 * Demonstrates the reactive WebSocket model: incoming messages are
 * transformed into a Flux and piped back to the client as-is.
 */
@Component
public class EchoWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(EchoWebSocketHandler.class);

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        log.info("New echo WebSocket session: {}", session.getId());

        return session.send(
                session.receive()
                        .doOnNext(msg -> log.info("[{}] Echo: {}", session.getId(), msg.getPayloadAsText()))
                        .map(WebSocketMessage::getPayloadAsText)
                        .map(text -> session.textMessage("Echo: " + text))
                        .doFinally(signal -> log.info("[{}] Echo session closed: {}", session.getId(), signal))
        );
    }
}
