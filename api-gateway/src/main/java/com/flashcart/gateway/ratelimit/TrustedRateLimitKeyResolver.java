package com.flashcart.gateway.ratelimit;

import com.flashcart.gateway.config.GatewayProperties;
import com.flashcart.gateway.filter.EdgeAccessControlFilter;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Spoofing-proof rate-limit key resolver:
 * 1. Uses verified user identity (or X-User-Id strictly when local-dev pass-through is enabled).
 * 2. Otherwise falls back to actual TCP peer IP, ignoring client-supplied X-Forwarded-For
 *    unless the direct peer IP matches an entry (exact IP or IPv4 CIDR) in
 *    {@code flashcart.gateway.rate-limit.trusted-proxies}.
 */
@Component
public class TrustedRateLimitKeyResolver implements KeyResolver {

    public static final String ATTR_VERIFIED_USER_ID = "flashcart.verifiedUserId";
    private static final Pattern VALID_ID = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    private final GatewayProperties properties;

    public TrustedRateLimitKeyResolver(GatewayProperties properties) {
        this.properties = properties;
    }

    @Override
    public Mono<String> resolve(ServerWebExchange exchange) {
        String verifiedUser = exchange.getAttribute(ATTR_VERIFIED_USER_ID);
        if (verifiedUser != null && VALID_ID.matcher(verifiedUser).matches()) {
            return Mono.just("user:" + verifiedUser);
        }

        if (Boolean.TRUE.equals(properties.identity().allowUnverifiedUserHeader())) {
            String localUser = exchange.getRequest().getHeaders().getFirst(EdgeAccessControlFilter.HEADER_USER_ID);
            if (localUser != null && VALID_ID.matcher(localUser).matches()) {
                return Mono.just("user:" + localUser);
            }
        }

        return Mono.just("ip:" + resolveTrustedClientIp(exchange));
    }

    private String resolveTrustedClientIp(ServerWebExchange exchange) {
        InetSocketAddress remote = exchange.getRequest().getRemoteAddress();
        String peerIp = (remote != null && remote.getAddress() != null)
                ? remote.getAddress().getHostAddress()
                : "unknown";

        List<String> trustedProxies = properties.rateLimit().trustedProxies();
        if (!trustedProxies.isEmpty() && isTrustedProxy(peerIp, trustedProxies)) {
            String xff = exchange.getRequest().getHeaders().getFirst("X-Forwarded-For");
            if (xff != null && !xff.isBlank()) {
                String clientIp = xff.split(",")[0].trim();
                if (!clientIp.isBlank() && clientIp.length() <= 64) {
                    return clientIp;
                }
            }
        }
        return peerIp;
    }

    static boolean isTrustedProxy(String peerIp, List<String> trustedProxies) {
        for (String entry : trustedProxies) {
            if (entry.equals(peerIp)) {
                return true;
            }
            if (entry.contains("/") && matchesIpv4Cidr(peerIp, entry)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesIpv4Cidr(String ip, String cidr) {
        String[] parts = cidr.split("/");
        if (parts.length != 2) {
            return false;
        }
        int prefixLength;
        try {
            prefixLength = Integer.parseInt(parts[1].trim());
        } catch (NumberFormatException ex) {
            return false;
        }
        if (prefixLength < 0 || prefixLength > 32) {
            return false;
        }
        try {
            InetAddress peerAddr = InetAddress.getByName(ip);
            InetAddress netAddr = InetAddress.getByName(parts[0].trim());
            if (!(peerAddr instanceof Inet4Address) || !(netAddr instanceof Inet4Address)) {
                return false;
            }
            int peerInt = ipv4ToInt(peerAddr.getAddress());
            int netInt = ipv4ToInt(netAddr.getAddress());
            int mask = prefixLength == 0 ? 0 : (0xFFFFFFFF << (32 - prefixLength));
            return (peerInt & mask) == (netInt & mask);
        } catch (UnknownHostException ex) {
            return false;
        }
    }

    private static int ipv4ToInt(byte[] bytes) {
        return ((bytes[0] & 0xFF) << 24)
                | ((bytes[1] & 0xFF) << 16)
                | ((bytes[2] & 0xFF) << 8)
                | (bytes[3] & 0xFF);
    }
}
