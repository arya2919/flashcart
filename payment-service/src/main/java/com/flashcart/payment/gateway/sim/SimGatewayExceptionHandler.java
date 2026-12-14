package com.flashcart.payment.gateway.sim;

import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.net.URI;

@Profile("sim-gateway")
@RestControllerAdvice(assignableTypes = SimGatewayController.class)
public class SimGatewayExceptionHandler {

    @ExceptionHandler(SimGatewayException.class)
    public ProblemDetail handleSimGatewayException(SimGatewayException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(ex.getStatus(), ex.getMessage());
        pd.setTitle(ex.getStatus().getReasonPhrase());
        pd.setType(URI.create("https://flashcart.dev/errors/" + ex.getErrorCode().toLowerCase().replace('_', '-')));
        pd.setProperty("errorCode", ex.getErrorCode());
        return pd;
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    public ProblemDetail handleMissingHeader(MissingRequestHeaderException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(
                HttpStatus.BAD_REQUEST, "Required header is missing: " + ex.getHeaderName()
        );
        pd.setTitle(HttpStatus.BAD_REQUEST.getReasonPhrase());
        pd.setProperty("errorCode", "MISSING_IDEMPOTENCY_KEY");
        return pd;
    }
}
