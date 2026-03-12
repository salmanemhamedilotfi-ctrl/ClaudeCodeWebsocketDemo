package com.example.websocketdemo.config;

import com.example.websocketdemo.handler.ChatWebSocketHandler;
import com.example.websocketdemo.handler.EchoWebSocketHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter;

import java.util.Map;

@Configuration
public class WebSocketConfig {

    @Bean
    public HandlerMapping webSocketHandlerMapping(
            EchoWebSocketHandler echoHandler,
            ChatWebSocketHandler chatHandler) {

        Map<String, WebSocketHandler> map = Map.of(
                "/ws/echo", echoHandler,
                "/ws/chat", chatHandler
        );

        SimpleUrlHandlerMapping handlerMapping = new SimpleUrlHandlerMapping();
        handlerMapping.setUrlMap(map);
        // Higher priority than default handler mappings
        handlerMapping.setOrder(-1);
        return handlerMapping;
    }

    @Bean
    public WebSocketHandlerAdapter handlerAdapter() {
        return new WebSocketHandlerAdapter();
    }
}
