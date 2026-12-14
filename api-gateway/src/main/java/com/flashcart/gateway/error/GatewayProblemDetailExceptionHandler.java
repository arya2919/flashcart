package com.flashcart.gateway.error;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.gateway.filter.RequestIdGlobalFilter;
import com.flashcart.gateway.metrics.GatewayMetrics;
import io.netty.handler.timeout.ReadTimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.reactive.error.ErrorWebExceptionHandler;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.ConnectException;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.channels.ClosedChannelException;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.TimeoutException;

@Component
@Order(-2)
public class GatewayProblemDetailExceptionHandler implements ErrorWebExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GatewayProblemDetailExceptionHandler.class);

    private final ObjectMapper objectMapper;
    private final GatewayMetrics metrics;

    public GatewayProblemDetailExceptionHandler(ObjectMapper objectMapper, GatewayMetrics metrics) {
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.error(ex);
        }

        HttpStatus status = resolveStatus(ex);
        String errorCode = resolveErrorCode(status);
        String detail = resolveDetail(status, ex);

        if (status == HttpStatus.BAD_GATEWAY
                || status == HttpStatus.SERVICE_UNAVAILABLE
                || status == HttpStatus.GATEWAY_TIMEOUT) {
            metrics.recordDownstreamError(status.value());
        }

        String requestId = exchange.getAttribute(RequestIdGlobalFilter.ATTR_REQUEST_ID);
        if (requestId == null) {
            requestId = exchange.getRequest().getHeaders().getFirst(RequestIdGlobalFilter.HEADER_REQUEST_ID);
        }
        if (requestId != null) {
            exchange.getResponse().getHeaders().set(RequestIdGlobalFilter.HEADER_REQUEST_ID, requestId);
        }

        log.warn(
                "[requestId={}] Gateway error status={} errorCode={} path={} cause={}",
                requestId,
                status.value(),
                errorCode,
                exchange.getRequest().getURI().getRawPath(),
                ex.getMessage()
        );

        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setType(URI.create("https://flashcart.dev/problems/" + errorCode.toLowerCase(Locale.ROOT)));
        problem.setTitle(status.getReasonPhrase());
        problem.setInstance(URI.create(exchange.getRequest().getURI().getRawPath()));
        problem.setProperty("errorCode", errorCode);
        problem.setProperty("requestId", requestId);
        problem.setProperty("timestamp", Instant.now().toString());

        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(problem);
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception serializeEx) {
            return exchange.getResponse().setComplete();
        }
    }

    private static HttpStatus resolveStatus(Throwable ex) {
        if (hasCause(ex, TimeoutException.class) || hasCause(ex, ReadTimeoutException.class)) {
            return HttpStatus.GATEWAY_TIMEOUT;
        }
        if (hasCause(ex, NotFoundException.class)) {
            return HttpStatus.SERVICE_UNAVAILABLE;
        }
        if (hasCause(ex, ConnectException.class)
                || hasCause(ex, UnknownHostException.class)
                || hasCause(ex, ClosedChannelException.class)) {
            return HttpStatus.BAD_GATEWAY;
        }
        if (ex instanceof ResponseStatusException rse) {
            HttpStatus resolved = HttpStatus.resolve(rse.getStatusCode().value());
            if (resolved != null) {
                return resolved;
            }
        }
        return HttpStatus.BAD_GATEWAY;
    }

    private static String resolveErrorCode(HttpStatus status) {
        return switch (status) {
            case GATEWAY_TIMEOUT -> "DOWNSTREAM_TIMEOUT";
            case SERVICE_UNAVAILABLE -> "DOWNSTREAM_UNAVAILABLE";
            case BAD_GATEWAY -> "DOWNSTREAM_BAD_GATEWAY";
            case NOT_FOUND -> "ROUTE_NOT_FOUND";
            case FORBIDDEN -> "ENDPOINT_FORBIDDEN";
            default -> "GATEWAY_ERROR";
        };
    }

    private static String resolveDetail(HttpStatus status, Throwable ex) {
        return switch (status) {
            case GATEWAY_TIMEOUT -> "Downstream service did not respond within the gateway timeout";
            case SERVICE_UNAVAILABLE -> "Downstream service is currently unavailable";
            case BAD_GATEWAY -> "Downstream service connection failed";
            case NOT_FOUND -> "No public API route matches the requested path";
            default -> ex.getMessage() != null ? ex.getMessage() : status.getReasonPhrase();
        };
    }

    private static boolean hasCause(Throwable ex, Class<? extends Throwable> type) {
        Throwable current = ex;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
