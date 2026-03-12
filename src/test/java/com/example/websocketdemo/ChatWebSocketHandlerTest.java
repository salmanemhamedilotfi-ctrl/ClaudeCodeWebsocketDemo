package com.example.websocketdemo;

import com.example.websocketdemo.handler.ChatWebSocketHandler;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ChatWebSocketHandlerTest {

    @Test
    void activeSessionCountIncreasesOnConnect() {
        ChatWebSocketHandler handler = new ChatWebSocketHandler();

        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-abc-123");

        WebSocketMessage incomingMsg = mock(WebSocketMessage.class);
        when(incomingMsg.getPayloadAsText()).thenReturn("hi");

        // Flux that never completes, simulating a live session
        when(session.receive()).thenReturn(Flux.never());
        when(session.send(any())).thenReturn(Mono.never());

        assertThat(handler.getActiveSessionCount()).isEqualTo(0);

        // Start the handler (non-blocking)
        handler.handle(session).subscribe();

        assertThat(handler.getActiveSessionCount()).isEqualTo(1);
    }

    @Test
    void activeSessionCountDecreasesOnDisconnect() {
        ChatWebSocketHandler handler = new ChatWebSocketHandler();

        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn("session-xyz-456");

        when(session.receive()).thenReturn(Flux.empty());
        when(session.send(any())).thenReturn(Mono.empty());

        handler.handle(session).block();

        assertThat(handler.getActiveSessionCount()).isEqualTo(0);
    }
}
