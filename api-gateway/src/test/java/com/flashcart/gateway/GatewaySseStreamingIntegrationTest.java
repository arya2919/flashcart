package com.flashcart.gateway;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.cloud.gateway.server.webflux.httpclient.connect-timeout=500",
                "spring.cloud.gateway.server.webflux.httpclient.response-timeout=500ms",
                "flashcart.gateway.rate-limit.enabled=false",
                "management.health.redis.enabled=false"
        }
)
class GatewaySseStreamingIntegrationTest {

    private static HttpServer downstreamOrderServer;
    private static final AtomicReference<String> capturedPath = new AtomicReference<>();
    private static final AtomicReference<String> capturedLastEventId = new AtomicReference<>();
    private static final AtomicInteger errorHits = new AtomicInteger(0);

    @BeforeAll
    static void startDownstream() throws Exception {
        downstreamOrderServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        downstreamOrderServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        // SSE streaming endpoint: streams 3 chunks over ~900ms (> 500ms global response-timeout)
        downstreamOrderServer.createContext("/orders/stream-ok/events", exchange -> {
            capturedPath.set(exchange.getRequestURI().getPath());
            capturedLastEventId.set(exchange.getRequestHeaders().getFirst("Last-Event-ID"));
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream;charset=UTF-8");
            exchange.sendResponseHeaders(200, 0); // chunked
            try (OutputStream out = exchange.getResponseBody()) {
                out.write("id: 8\nevent: order-status\ndata: {\"status\":\"Placed\"}\n\n".getBytes(StandardCharsets.UTF_8));
                out.flush();
                Thread.sleep(450);
                out.write(": heartbeat\n\n".getBytes(StandardCharsets.UTF_8));
                out.flush();
                Thread.sleep(450);
                out.write("id: 9\nevent: order-status\ndata: {\"status\":\"Confirmed\"}\n\n".getBytes(StandardCharsets.UTF_8));
                out.flush();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        // Downstream 503 on SSE must NOT trigger automatic gateway retries
        downstreamOrderServer.createContext("/orders/stream-error/events", exchange -> {
            errorHits.incrementAndGet();
            byte[] body = "{\"errorCode\":\"SSE_CAPACITY_EXCEEDED\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/problem+json");
            exchange.sendResponseHeaders(503, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });

        // Normal REST route sleeping 800ms must still honor global 500ms response-timeout -> 504
        downstreamOrderServer.createContext("/orders/slow-status/status", exchange -> {
            try {
                Thread.sleep(800);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] body = "{\"status\":\"Placed\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });

        downstreamOrderServer.start();
    }

    @AfterAll
    static void stopDownstream() {
        if (downstreamOrderServer != null) {
            downstreamOrderServer.stop(0);
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        String url = "http://127.0.0.1:" + downstreamOrderServer.getAddress().getPort();
        registry.add("flashcart.gateway.services.order-url", () -> url);
    }

    @LocalServerPort
    private int port;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    @Test
    void streamsOrderEventsPastGlobalTimeoutWithoutBufferingOrAutomaticRetries() throws Exception {
        // 1. SSE route streams chunks over 900ms (> 500ms global response-timeout) cleanly
        HttpResponse<String> sseResponse = httpClient.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/orders/stream-ok/events"))
                        .header("Accept", "text/event-stream")
                        .header("Last-Event-ID", "7")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(sseResponse.statusCode()).isEqualTo(200);
        assertThat(capturedPath.get()).isEqualTo("/orders/stream-ok/events");
        assertThat(capturedLastEventId.get()).isEqualTo("7");
        assertThat(sseResponse.headers().firstValue("Content-Type").orElse("")).startsWith("text/event-stream");
        assertThat(sseResponse.headers().firstValue("X-Accel-Buffering").orElse("")).isEqualTo("no");
        assertThat(sseResponse.headers().firstValue("Cache-Control").orElse("")).contains("no-cache");
        assertThat(sseResponse.body()).contains("\"status\":\"Placed\"");
        assertThat(sseResponse.body()).contains(": heartbeat");
        assertThat(sseResponse.body()).contains("\"status\":\"Confirmed\"");

        // 2. Downstream 503 is NOT retried by gateway
        errorHits.set(0);
        HttpResponse<String> errResponse = httpClient.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/orders/stream-error/events"))
                        .header("Accept", "text/event-stream")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(errResponse.statusCode()).isEqualTo(503);
        assertThat(errorHits.get()).isEqualTo(1);

        // 3. Normal non-SSE route still enforces global 500ms response-timeout -> 504
        HttpResponse<String> slowRest = httpClient.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/orders/slow-status/status"))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(slowRest.statusCode()).isEqualTo(504);
    }
}
