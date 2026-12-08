package com.amith.webhooks.producer.security;

import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.Locale;

/**
 * SSRF validation gate for {@code subscriber_url} values accepted at ingest.
 *
 * <p>Judges every IP address a hostname resolves to rather than string-matching hostnames.
 * Known limitation: DNS rebinding between ingest and worker delivery is out of scope without
 * IP pinning at delivery time.
 */
public final class UrlSafety {

    private UrlSafety() {
        throw new AssertionError("UrlSafety is a utility class and is never instantiated");
    }

    /**
     * Verdict plus internal diagnostic detail (log-only, never returned to callers).
     */
    public record Result(UrlVerdict verdict, String detail) {

        public boolean isSafe() {
            return verdict == UrlVerdict.VALID;
        }

        static Result safe() {
            return new Result(UrlVerdict.VALID, "ok");
        }

        static Result rejected(UrlVerdict verdict, String detail) {
            return new Result(verdict, detail);
        }
    }

    /**
     * Parses {@code url}, allowlists {@code http}/{@code https}, resolves every DNS address
     * for its host, and rejects if any resolved address is internal or non-public.
     */
    public static Result check(String url) {
        if (url == null || url.isBlank()) {
            return Result.rejected(UrlVerdict.NOT_A_URL, "url was null or blank");
        }

        // URI parses purely syntactically; java.net.URL triggers DNS inside equals/hashCode.
        URI uri;
        try {
            uri = new URI(url.trim());
        } catch (URISyntaxException e) {
            return Result.rejected(UrlVerdict.NOT_A_URL, "unparseable url: " + e.getMessage());
        }

        if (!uri.isAbsolute()) {
            return Result.rejected(UrlVerdict.NOT_A_URL, "url is not absolute (no scheme)");
        }

        // Locale.ROOT prevents Turkish-locale dotted/dotless 'I' folding bugs on "HTTP://".
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("http") && !scheme.equals("https")) {
            return Result.rejected(UrlVerdict.SCHEME_NOT_ALLOWED, "scheme was " + scheme);
        }

        // getHost() strips userinfo (e.g., user@127.0.0.1) and ports (host:8443).
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            return Result.rejected(UrlVerdict.NOT_A_URL, "url has no parseable host");
        }

        // Resolve ALL records so a domain publishing both public and private IPs cannot slip past.
        InetAddress[] addresses;
        try {
            addresses = InetAddress.getAllByName(host);
        } catch (UnknownHostException e) {
            return Result.rejected(UrlVerdict.UNRESOLVABLE, "could not resolve host " + host);
        }

        if (addresses.length == 0) {
            return Result.rejected(UrlVerdict.UNRESOLVABLE, "host " + host + " resolved to nothing");
        }

        for (InetAddress address : addresses) {
            if (isBlockedAddress(address)) {
                return Result.rejected(
                        UrlVerdict.BLOCKED_ADDRESS,
                        "host " + host + " resolves to blocked address " + address.getHostAddress());
            }
        }

        return Result.safe();
    }

    /**
     * Pure IP-range check (no DNS), public so unit tests can assert exact CIDR boundaries.
     */
    public static boolean isBlockedAddress(InetAddress address) {
        if (address == null) {
            return true;
        }
        // 0.0.0.0, ::
        if (address.isAnyLocalAddress()) {
            return true;
        }
        // 127.0.0.0/8, ::1, and ::ffff:127.0.0.1 (reduced to Inet4Address by JDK)
        if (address.isLoopbackAddress()) {
            return true;
        }
        // 169.254.0.0/16 (includes AWS IMDS 169.254.169.254) and fe80::/10
        if (address.isLinkLocalAddress()) {
            return true;
        }
        // 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, fec0::/10
        if (address.isSiteLocalAddress()) {
            return true;
        }
        // 224.0.0.0/4, ff00::/8
        if (address.isMulticastAddress()) {
            return true;
        }

        byte[] bytes = address.getAddress();

        // fc00::/7 — modern IPv6 Unique Local Addresses (JDK isSiteLocalAddress only checks fec0::/10).
        if (bytes.length == 16 && (bytes[0] & 0xFE) == 0xFC) {
            return true;
        }

        // 100.64.0.0/10 — Carrier-Grade NAT shared space used in some cloud/Kubernetes networks.
        if (bytes.length == 4 && (bytes[0] & 0xFF) == 100 && (bytes[1] & 0xC0) == 0x40) {
            return true;
        }

        return false;
    }
}
