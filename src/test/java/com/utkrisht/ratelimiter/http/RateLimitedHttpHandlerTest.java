package com.utkrisht.ratelimiter.http;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.sun.net.httpserver.HttpServer;
import com.utkrisht.ratelimiter.KeyedRateLimiter;
import com.utkrisht.ratelimiter.TokenBucketRateLimiter;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class RateLimitedHttpHandlerTest {

    private HttpServer server;
    private int port;
    private final AtomicLong nowNanos = new AtomicLong(0);
    private final AtomicInteger handlerCalls = new AtomicInteger();

    @Before
    public void startServer() throws IOException {
        // Burst of 2, then 1 request per second, per client "key" (taken from a header for the test).
        KeyedRateLimiter<String> limiter = new KeyedRateLimiter<>(
                () -> new TokenBucketRateLimiter(2, 1, nowNanos::get));

        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", new RateLimitedHttpHandler(
                exchange -> {
                    handlerCalls.incrementAndGet();
                    byte[] body = "ok".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(body);
                    }
                },
                limiter,
                exchange -> {
                    String client = exchange.getRequestHeaders().getFirst("X-Test-Client");
                    return client == null ? "default" : client;
                }));
        server.start();
        port = server.getAddress().getPort();
    }

    @After
    public void stopServer() {
        server.stop(0);
    }

    private HttpURLConnection get(String client) throws IOException {
        HttpURLConnection c = (HttpURLConnection) URI.create("http://127.0.0.1:" + port + "/").toURL().openConnection();
        c.setRequestProperty("X-Test-Client", client);
        c.setConnectTimeout(5000);
        c.setReadTimeout(5000);
        c.getResponseCode(); // forces the request
        return c;
    }

    @Test
    public void allowsBurstThenReturns429WithRetryAfter() throws Exception {
        HttpURLConnection first = get("alice");
        assertEquals(200, first.getResponseCode());
        assertEquals("1", first.getHeaderField("X-RateLimit-Remaining"));

        HttpURLConnection second = get("alice");
        assertEquals(200, second.getResponseCode());
        assertEquals("0", second.getHeaderField("X-RateLimit-Remaining"));

        HttpURLConnection third = get("alice");
        assertEquals(429, third.getResponseCode());
        assertEquals("1", third.getHeaderField("Retry-After"));
        assertEquals("0", third.getHeaderField("X-RateLimit-Remaining"));

        assertEquals("rejected requests must not reach the wrapped handler", 2, handlerCalls.get());
    }

    @Test
    public void succeedsAgainAfterWaitingRetryAfter() throws Exception {
        get("alice");
        get("alice");
        assertEquals(429, get("alice").getResponseCode());

        nowNanos.addAndGet(1_000_000_000L); // simulate waiting the advertised 1 second
        assertEquals(200, get("alice").getResponseCode());
    }

    @Test
    public void clientsAreLimitedIndependently() throws Exception {
        get("alice");
        get("alice");
        assertEquals(429, get("alice").getResponseCode());
        assertEquals(200, get("bob").getResponseCode());
    }

    @Test
    public void allowedResponsesHaveNoRetryAfterHeader() throws Exception {
        assertNull(get("carol").getHeaderField("Retry-After"));
        assertTrue(handlerCalls.get() == 1);
    }
}
