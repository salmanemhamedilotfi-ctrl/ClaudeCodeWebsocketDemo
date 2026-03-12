package com.example.websocketdemo.handler;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
public class StatusController {

    private final ChatWebSocketHandler chatHandler;
    private final RoomWebSocketHandler roomHandler;

    public StatusController(ChatWebSocketHandler chatHandler, RoomWebSocketHandler roomHandler) {
        this.chatHandler = chatHandler;
        this.roomHandler = roomHandler;
    }

    @GetMapping("/status")
    public Mono<Map<String, Object>> status() {
        return Mono.just(Map.of(
                "status", "running",
                "endpoints", Map.of(
                        "echo",   "ws://localhost:8080/ws/echo",
                        "chat",   "ws://localhost:8080/ws/chat",
                        "ticker", "ws://localhost:8080/ws/ticker",
                        "room",   "ws://localhost:8080/ws/room/{roomId}"
                ),
                "activeChatSessions", chatHandler.getActiveSessionCount(),
                "activeRooms",        roomHandler.getRooms()
        ));
    }
}
