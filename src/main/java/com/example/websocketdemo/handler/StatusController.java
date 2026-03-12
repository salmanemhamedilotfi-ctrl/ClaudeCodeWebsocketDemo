package com.example.websocketdemo.handler;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
public class StatusController {

    private final ChatWebSocketHandler chatHandler;

    public StatusController(ChatWebSocketHandler chatHandler) {
        this.chatHandler = chatHandler;
    }

    @GetMapping("/status")
    public Mono<Map<String, Object>> status() {
        return Mono.just(Map.of(
                "status", "running",
                "endpoints", Map.of(
                        "echo", "ws://localhost:8080/ws/echo",
                        "chat", "ws://localhost:8080/ws/chat"
                ),
                "activeChatSessions", chatHandler.getActiveSessionCount()
        ));
    }
}
