package com.flashcart.order.api.error;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.net.URI;
import java.util.Map;

@RestControllerAdvice
public class OrderExceptionHandler {

    @ExceptionHandler(OrderException.class)
    public ResponseEntity<ProblemDetail> handleOrderException(OrderException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(ex.getStatus(), ex.getMessage());
        pd.setTitle(ex.getStatus().getReasonPhrase());
        pd.setType(URI.create("https://flashcart.dev/errors/" + ex.getErrorCode().toLowerCase().replace('_', '-')));
        pd.setProperty("errorCode", ex.getErrorCode());
        for (Map.Entry<String, Object> entry : ex.getProperties().entrySet()) {
            pd.setProperty(entry.getKey(), entry.getValue());
        }
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(ex.getStatus())
                .contentType(MediaType.APPLICATION_PROBLEM_JSON);
        Object retryAfter = ex.getProperties().get("retryAfterSeconds");
        if (retryAfter != null) {
            builder.header(HttpHeaders.RETRY_AFTER, retryAfter.toString());
        }
        return builder.body(pd);
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    public ProblemDetail handleMissingHeader(MissingRequestHeaderException ex) {
        String header = ex.getHeaderName();
        String code = "Idempotency-Key".equalsIgnoreCase(header)
                ? "MISSING_IDEMPOTENCY_KEY"
                : "X-User-Id".equalsIgnoreCase(header) ? "MISSING_USER_ID" : "MISSING_HEADER";
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Required header is missing: " + header);
        pd.setTitle(HttpStatus.BAD_REQUEST.getReasonPhrase());
        pd.setProperty("errorCode", code);
        return pd;
    }

    @ExceptionHandler({MethodArgumentTypeMismatchException.class, HttpMessageNotReadableException.class})
    public ProblemDetail handleBadRequest(Exception ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Invalid request parameter or payload");
        pd.setTitle(HttpStatus.BAD_REQUEST.getReasonPhrase());
        pd.setProperty("errorCode", "INVALID_PARAMETER");
        return pd;
    }
}
