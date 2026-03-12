package com.example.websocketdemo;

import com.example.websocketdemo.handler.EchoWebSocketHandler;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class EchoWebSocketHandlerTest {

    private final EchoWebSocketHandler handler = new EchoWebSocketHandler();

    @Test
    void echoHandlerReturnsMessagesWithPrefix() {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("test-session-id");

        // Create a mock incoming message
        WebSocketMessage incomingMsg = mock(WebSocketMessage.class);
        when(incomingMsg.getPayloadAsText()).thenReturn("Hello");

        // Capture outgoing messages
        List<WebSocketMessage> sentMessages = new ArrayList<>();
        WebSocketMessage outgoingMsg = mock(WebSocketMessage.class);
        when(session.textMessage("Echo: Hello")).thenReturn(outgoingMsg);

        when(session.receive()).thenReturn(Flux.just(incomingMsg));
        when(session.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(sentMessages::add).then();
        });

        Mono<Void> result = handler.handle(session);

        StepVerifier.create(result)
                .verifyComplete();

        verify(session).textMessage("Echo: Hello");
    }

    @Test
    void echoHandlerCompletesOnEmptyInput() {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("empty-session");
        when(session.receive()).thenReturn(Flux.empty());
        when(session.send(any())).thenReturn(Mono.empty());

        StepVerifier.create(handler.handle(session))
                .verifyComplete();
    }
}
