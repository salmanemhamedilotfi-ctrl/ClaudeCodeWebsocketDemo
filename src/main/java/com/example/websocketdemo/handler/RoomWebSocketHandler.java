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

import java.net.URI;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Named chat rooms: each unique room ID gets its own independent Sinks.Many.
 *
 * Clients connect to /ws/room/{roomId}. Messages in roomA are completely
 * isolated from roomB, demonstrating per-key reactive stream partitioning.
 *
 * Operators demonstrated:
 *   - Sinks.many().multicast()   : per-room broadcast sink
 *   - Mono.zip()                 : wait for both input and output to finish
 *   - ConcurrentHashMap.computeIfAbsent() : thread-safe sink creation
 */
@Component
public class RoomWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(RoomWebSocketHandler.class);

    // One sink per room; created lazily on first join
    private final Map<String, Sinks.Many<String>> roomSinks = new ConcurrentHashMap<>();
    // Track which sessions are in which room for accurate member count
    private final Map<String, Set<String>> roomMembers = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        String roomId = extractRoomId(session.getHandshakeInfo().getUri());
        log.info("Session {} joining room '{}'", session.getId(), roomId);

        Sinks.Many<String> sink = roomSinks.computeIfAbsent(
                roomId,
                id -> Sinks.many().multicast().onBackpressureBuffer()
        );
        roomMembers.computeIfAbsent(roomId, id -> ConcurrentHashMap.newKeySet())
                   .add(session.getId());

        Mono<Void> input = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .doOnNext(msg -> {
                    String broadcast = "[" + roomId + "] " + session.getId().substring(0, 8) + ": " + msg;
                    log.info("{}", broadcast);
                    sink.tryEmitNext(broadcast);
                })
                .doFinally(sig -> {
                    Set<String> members = roomMembers.get(roomId);
                    if (members != null) members.remove(session.getId());
                    log.info("Session {} left room '{}' ({})", session.getId(), roomId, sig);
                })
                .then();

        Flux<WebSocketMessage> output = sink.asFlux().map(session::textMessage);

        return Mono.zip(input, session.send(output)).then();
    }

    String extractRoomId(URI uri) {
        String path = uri.getPath(); // e.g. /ws/room/gaming
        int lastSlash = path.lastIndexOf('/');
        String id = lastSlash >= 0 && lastSlash < path.length() - 1
                ? path.substring(lastSlash + 1)
                : "default";
        return id.isBlank() ? "default" : id;
    }

    public int getMemberCount(String roomId) {
        Set<String> members = roomMembers.get(roomId);
        return members == null ? 0 : members.size();
    }

    public Set<String> getRooms() {
        return roomMembers.keySet();
    }
}
