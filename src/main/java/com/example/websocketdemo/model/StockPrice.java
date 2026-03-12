package com.example.websocketdemo.model;

import java.time.Instant;

public record StockPrice(String symbol, double price, double change, Instant timestamp) {

    public static StockPrice of(String symbol, double price, double previousPrice) {
        double change = Math.round((price - previousPrice) * 100.0) / 100.0;
        return new StockPrice(symbol, Math.round(price * 100.0) / 100.0, change, Instant.now());
    }
}
