package com.example.websocketdemo.config;

import com.example.websocketdemo.handler.ChatWebSocketHandler;
import com.example.websocketdemo.handler.EchoWebSocketHandler;
import com.example.websocketdemo.handler.RoomWebSocketHandler;
import com.example.websocketdemo.handler.StockTickerWebSocketHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter;

import java.util.Map;

/**
 * Maps URL paths to WebSocket handlers.
 *
 * Endpoints:
 *   /ws/echo          - reflects every message back with "Echo: " prefix
 *   /ws/chat          - global broadcast chat room
 *   /ws/ticker        - server-push JSON stock price stream
 *   /ws/room/{roomId} - isolated chat rooms; any sub-path becomes the room ID
 */
@Configuration
public class WebSocketConfig {

    @Bean
    public HandlerMapping webSocketHandlerMapping(
            EchoWebSocketHandler echoHandler,
            ChatWebSocketHandler chatHandler,
            StockTickerWebSocketHandler tickerHandler,
            RoomWebSocketHandler roomHandler) {

        Map<String, WebSocketHandler> map = Map.of(
                "/ws/echo",   echoHandler,
                "/ws/chat",   chatHandler,
                "/ws/ticker", tickerHandler,
                "/ws/room/**", roomHandler
        );

        SimpleUrlHandlerMapping handlerMapping = new SimpleUrlHandlerMapping();
        handlerMapping.setUrlMap(map);
        handlerMapping.setOrder(-1);
        return handlerMapping;
    }

    @Bean
    public WebSocketHandlerAdapter handlerAdapter() {
        return new WebSocketHandlerAdapter();
    }
}
