package com.example.websocketdemo;

import com.example.websocketdemo.handler.RoomWebSocketHandler;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.socket.HandshakeInfo;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for the RoomWebSocketHandler.
 *
 * Key scenarios:
 *  - Room ID extraction from various URI paths
 *  - Message isolation: roomA messages don't appear in roomB
 *  - Broadcast within a room: all members receive the message
 *  - Member count tracking (join / leave)
 */
class RoomWebSocketHandlerTest {

    // -------------------------------------------------------------------------
    // Room ID extraction
    // -------------------------------------------------------------------------

    @Test
    void extractRoomId_returnsLastPathSegment() throws Exception {
        RoomWebSocketHandler handler = new RoomWebSocketHandler();
        assertThat(handler.extractRoomId(new URI("/ws/room/gaming"))).isEqualTo("gaming");
        assertThat(handler.extractRoomId(new URI("/ws/room/tech-talks"))).isEqualTo("tech-talks");
        assertThat(handler.extractRoomId(new URI("/ws/room/42"))).isEqualTo("42");
    }

    @Test
    void extractRoomId_fallsBackToDefaultWhenBlank() throws Exception {
        RoomWebSocketHandler handler = new RoomWebSocketHandler();
        assertThat(handler.extractRoomId(new URI("/ws/room/"))).isEqualTo("default");
        assertThat(handler.extractRoomId(new URI("/ws/room"))).isEqualTo("default");
    }

    // -------------------------------------------------------------------------
    // Member count
    // -------------------------------------------------------------------------

    @Test
    void memberCount_incrementsOnConnect() throws Exception {
        RoomWebSocketHandler handler = new RoomWebSocketHandler();

        WebSocketSession session = mockSession("s-001", "/ws/room/lobby");
        when(session.receive()).thenReturn(Flux.never());
        when(session.send(any())).thenReturn(Mono.never());

        assertThat(handler.getMemberCount("lobby")).isEqualTo(0);

        handler.handle(session).subscribe();

        assertThat(handler.getMemberCount("lobby")).isEqualTo(1);
    }

    @Test
    void memberCount_decrementsOnDisconnect() throws Exception {
        RoomWebSocketHandler handler = new RoomWebSocketHandler();

        WebSocketSession session = mockSession("s-002", "/ws/room/lobby");
        when(session.receive()).thenReturn(Flux.empty());
        when(session.send(any())).thenReturn(Mono.empty());

        handler.handle(session).block();

        assertThat(handler.getMemberCount("lobby")).isEqualTo(0);
    }

    // -------------------------------------------------------------------------
    // Room isolation: messages in roomA must NOT appear in roomB
    // -------------------------------------------------------------------------

    @Test
    void roomIsolation_messageInRoomADoesNotReachRoomB() throws Exception {
        RoomWebSocketHandler handler = new RoomWebSocketHandler();

        // Client A is in "sports"
        Sinks.One<String> clientAIncoming = Sinks.one();
        WebSocketSession sessionA = mockSession("client-A", "/ws/room/sports");
        when(sessionA.receive()).thenReturn(
                Flux.just(mockMessage(sessionA, "Go team!")).concatWith(Flux.never())
        );
        CopyOnWriteArrayList<String> receivedByA = new CopyOnWriteArrayList<>();
        when(sessionA.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(m -> receivedByA.add(m.getPayloadAsText())).then();
        });

        // Client B is in "music"
        WebSocketSession sessionB = mockSession("client-B", "/ws/room/music");
        when(sessionB.receive()).thenReturn(Flux.never());
        CopyOnWriteArrayList<String> receivedByB = new CopyOnWriteArrayList<>();
        when(sessionB.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(m -> receivedByB.add(m.getPayloadAsText())).then();
        });

        // Connect B first (subscribes to music sink), then A sends into sports
        handler.handle(sessionB).subscribe();
        handler.handle(sessionA).subscribe();

        // Give the reactive pipeline a moment to process
        Thread.sleep(50);

        // A's message should appear in A's echo (same room), NOT in B's feed
        assertThat(receivedByA).anyMatch(m -> m.contains("Go team!"));
        assertThat(receivedByB).noneMatch(m -> m.contains("Go team!"));
    }

    // -------------------------------------------------------------------------
    // Broadcast within a room
    // -------------------------------------------------------------------------

    @Test
    void broadcast_allMembersInSameRoomReceiveMessage() throws Exception {
        RoomWebSocketHandler handler = new RoomWebSocketHandler();
        CountDownLatch latch = new CountDownLatch(2); // both clients must receive the message

        // Client 1 in "general"
        WebSocketSession s1 = mockSession("client-1", "/ws/room/general");
        when(s1.receive()).thenReturn(
                Flux.just(mockMessage(s1, "Hello room!")).concatWith(Flux.never())
        );
        CopyOnWriteArrayList<String> rcv1 = new CopyOnWriteArrayList<>();
        when(s1.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(m -> { rcv1.add(m.getPayloadAsText()); latch.countDown(); }).then();
        });

        // Client 2 in "general"
        WebSocketSession s2 = mockSession("client-2", "/ws/room/general");
        when(s2.receive()).thenReturn(Flux.never());
        CopyOnWriteArrayList<String> rcv2 = new CopyOnWriteArrayList<>();
        when(s2.send(any())).thenAnswer(inv -> {
            Flux<WebSocketMessage> flux = inv.getArgument(0);
            return flux.doOnNext(m -> { rcv2.add(m.getPayloadAsText()); latch.countDown(); }).then();
        });

        // s2 subscribes first, then s1 sends
        handler.handle(s2).subscribe();
        handler.handle(s1).subscribe();

        boolean bothReceived = latch.await(2, TimeUnit.SECONDS);
        assertThat(bothReceived).isTrue();

        assertThat(rcv1).anyMatch(m -> m.contains("Hello room!"));
        assertThat(rcv2).anyMatch(m -> m.contains("Hello room!"));
    }

    // -------------------------------------------------------------------------
    // Rooms are created lazily
    // -------------------------------------------------------------------------

    @Test
    void getRooms_listsRoomsAfterFirstJoin() throws Exception {
        RoomWebSocketHandler handler = new RoomWebSocketHandler();
        assertThat(handler.getRooms()).isEmpty();

        WebSocketSession s = mockSession("s-X", "/ws/room/newroom");
        when(s.receive()).thenReturn(Flux.never());
        when(s.send(any())).thenReturn(Mono.never());

        handler.handle(s).subscribe();
        assertThat(handler.getRooms()).contains("newroom");
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private WebSocketSession mockSession(String id, String path) throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn(id);

        HandshakeInfo info = mock(HandshakeInfo.class);
        when(info.getUri()).thenReturn(new URI(path));
        when(session.getHandshakeInfo()).thenReturn(info);

        return session;
    }

    private WebSocketMessage mockMessage(WebSocketSession session, String text) {
        WebSocketMessage msg = mock(WebSocketMessage.class);
        when(msg.getPayloadAsText()).thenReturn(text);
        return msg;
    }
}
