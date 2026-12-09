package com.utkrisht.ratelimiter.http;

import com.sun.net.httpserver.HttpServer;
import com.utkrisht.ratelimiter.KeyedRateLimiter;
import com.utkrisht.ratelimiter.TokenBucketRateLimiter;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Tiny server with per-client limiting: a burst of 5 requests, then 1 per second.
 *
 * <pre>
 * java -cp target/classes com.utkrisht.ratelimiter.http.HttpDemoServer 8080
 * for i in $(seq 1 8); do curl -s -o /dev/null -w "%{http_code}\n" localhost:8080/; done
 * </pre>
 */
public final class HttpDemoServer {

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 8080;

        KeyedRateLimiter<String> limiter = new KeyedRateLimiter<>(
                () -> new TokenBucketRateLimiter(5, 1),
                Duration.ofMinutes(10), // a client idle this long has fully refilled anyway
                100_000);

        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", new RateLimitedHttpHandler(
                exchange -> {
                    byte[] body = "ok\n".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(body);
                    }
                },
                limiter,
                RateLimitedHttpHandler.clientAddress()));
        server.start();
        System.out.println("Listening on http://localhost:" + port + "/  (burst 5, then 1 request/second per client)");
    }
}
