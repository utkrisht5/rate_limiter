package com.utkrisht.ratelimiter.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.utkrisht.ratelimiter.Decision;
import com.utkrisht.ratelimiter.KeyedRateLimiter;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.function.Function;

/**
 * Wraps a JDK {@link HttpHandler} with per-client rate limiting.
 *
 * <p>Allowed requests reach the wrapped handler with an {@code X-RateLimit-Remaining} header.
 * Rejected requests get {@code 429 Too Many Requests} with a {@code Retry-After} header (whole
 * seconds, at least 1) and never reach the wrapped handler.
 */
public final class RateLimitedHttpHandler implements HttpHandler {

    private final HttpHandler delegate;
    private final KeyedRateLimiter<String> limiter;
    private final Function<HttpExchange, String> keyExtractor;

    public RateLimitedHttpHandler(
            HttpHandler delegate,
            KeyedRateLimiter<String> limiter,
            Function<HttpExchange, String> keyExtractor) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.limiter = Objects.requireNonNull(limiter, "limiter");
        this.keyExtractor = Objects.requireNonNull(keyExtractor, "keyExtractor");
    }

    /**
     * Limits by the client's socket address. Behind a reverse proxy every request shares the
     * proxy's address, so pass a custom extractor there. Only trust headers such as
     * {@code X-Forwarded-For} if your proxy sets them and strips client-supplied copies, because
     * otherwise a client can invent a new identity on every request.
     */
    public static Function<HttpExchange, String> clientAddress() {
        return exchange -> exchange.getRemoteAddress().getAddress().getHostAddress();
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        Decision decision = limiter.acquire(keyExtractor.apply(exchange));
        exchange.getResponseHeaders().set("X-RateLimit-Remaining", Long.toString(decision.remaining()));

        if (decision.allowed()) {
            delegate.handle(exchange);
            return;
        }

        long retryAfter = decision.retryAfterSeconds();
        if (retryAfter != Long.MAX_VALUE) {
            exchange.getResponseHeaders().set("Retry-After", Long.toString(Math.max(1L, retryAfter)));
        }
        byte[] body = "Too Many Requests\n".getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(429, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }
}
