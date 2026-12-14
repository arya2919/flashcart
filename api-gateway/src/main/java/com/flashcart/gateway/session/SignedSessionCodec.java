package com.flashcart.gateway.session;

import com.flashcart.gateway.config.GatewayProperties;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Issues and verifies HMAC-SHA256 signed anonymous session tokens for public demo access.
 * Fails closed at startup if signed sessions are enabled without a >= 32-byte signing secret.
 */
@Component
public class SignedSessionCodec {

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final int MIN_SECRET_BYTES = 32;
    private static final Pattern SESSION_ID_PATTERN = Pattern.compile("^anon-[0-9a-f]{16}$");
    private static final Base64.Encoder B64_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DECODER = Base64.getUrlDecoder();

    private final SecureRandom secureRandom = new SecureRandom();
    private final boolean enabled;
    private final byte[] secretBytes;
    private final long ttlSeconds;

    public SignedSessionCodec(GatewayProperties properties) {
        GatewayProperties.Session session = properties.session();
        this.enabled = Boolean.TRUE.equals(session.enabled());
        this.ttlSeconds = session.ttlSeconds();
        byte[] rawSecret = session.signingSecret().getBytes(StandardCharsets.UTF_8);
        if (this.enabled && rawSecret.length < MIN_SECRET_BYTES) {
            throw new IllegalStateException(
                    "flashcart.gateway.session.signing-secret must be at least "
                            + MIN_SECRET_BYTES + " bytes when signed anonymous sessions are enabled"
            );
        }
        this.secretBytes = rawSecret;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public IssuedSession issueSession(Instant now) {
        if (!enabled) {
            throw new IllegalStateException("Signed anonymous sessions are disabled");
        }
        byte[] randomBytes = new byte[8];
        secureRandom.nextBytes(randomBytes);
        String sessionId = "anon-" + HexFormat.of().formatHex(randomBytes);
        Instant expiresAt = now.plusSeconds(ttlSeconds);
        String payload = sessionId + "." + expiresAt.getEpochSecond();
        String signature = B64_ENCODER.encodeToString(computeHmac(payload));
        return new IssuedSession(sessionId, payload + "." + signature, expiresAt);
    }

    public Optional<VerifiedSession> verifyToken(String token, Instant now) {
        if (!enabled || token == null || token.isBlank()) {
            return Optional.empty();
        }
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            return Optional.empty();
        }
        String sessionId = parts[0];
        if (!SESSION_ID_PATTERN.matcher(sessionId).matches()) {
            return Optional.empty();
        }
        long expiresAtEpochSec;
        try {
            expiresAtEpochSec = Long.parseLong(parts[1]);
        } catch (NumberFormatException ex) {
            return Optional.empty();
        }
        if (expiresAtEpochSec <= now.getEpochSecond()) {
            return Optional.empty();
        }
        byte[] providedSig;
        try {
            providedSig = B64_DECODER.decode(parts[2]);
        } catch (IllegalArgumentException ex) {
            return Optional.empty();
        }
        byte[] expectedSig = computeHmac(sessionId + "." + expiresAtEpochSec);
        if (!MessageDigest.isEqual(expectedSig, providedSig)) {
            return Optional.empty();
        }
        return Optional.of(new VerifiedSession(sessionId, Instant.ofEpochSecond(expiresAtEpochSec)));
    }

    private byte[] computeHmac(String payload) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secretBytes, HMAC_ALGORITHM));
            return mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Failed to compute session HMAC", ex);
        }
    }

    public record IssuedSession(String sessionId, String token, Instant expiresAt) {
    }

    public record VerifiedSession(String sessionId, Instant expiresAt) {
    }
}
