package dev.khuzaima.webhooks.security;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.Arrays;

/**
 * SSRF protection. Customers choose the URLs this service calls, so without this
 * check anyone could register http://169.254.169.254/ (cloud metadata) or an
 * internal admin service and make our workers call it from inside the network.
 *
 * Checked twice: when an endpoint is registered, and again right before each send,
 * because DNS answers can change after registration. A small gap remains: the HTTP
 * client resolves the host again on its own, so a DNS server that answers
 * differently within milliseconds (DNS rebinding) could still slip through. Closing
 * that fully needs an egress proxy that enforces the same rules.
 */
public final class UrlPolicy {

    public static final int MAX_URL_LENGTH = 2048;

    /** Looks up every address of a host name. Replaceable in tests. */
    @FunctionalInterface
    public interface HostResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    private final boolean allowPrivateNetworks;
    private final HostResolver resolver;

    public UrlPolicy(boolean allowPrivateNetworks) {
        this(allowPrivateNetworks, InetAddress::getAllByName);
    }

    public UrlPolicy(boolean allowPrivateNetworks, HostResolver resolver) {
        this.allowPrivateNetworks = allowPrivateNetworks;
        this.resolver = resolver;
    }

    public boolean allowsPrivateNetworks() {
        return allowPrivateNetworks;
    }

    /** Full check used at registration time: shape of the URL, then where it points. */
    public URI check(String url) {
        URI uri = parse(url);
        checkDestination(uri);
        return uri;
    }

    /** Checks only the shape: absolute http(s) URL with a host, no credentials, no fragment. */
    public URI parse(String url) {
        if (url == null || url.isBlank()) {
            throw new UnsafeUrlException("URL is required");
        }
        if (url.length() > MAX_URL_LENGTH) {
            throw new UnsafeUrlException("URL is longer than " + MAX_URL_LENGTH + " characters");
        }
        URI uri;
        try {
            uri = new URI(url.trim());
        } catch (URISyntaxException e) {
            throw new UnsafeUrlException("not a valid URL: " + e.getReason());
        }
        String scheme = uri.getScheme();
        if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
            throw new UnsafeUrlException("URL must start with http:// or https://");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw new UnsafeUrlException("URL must include a host name");
        }
        if (uri.getRawUserInfo() != null) {
            throw new UnsafeUrlException("URL must not contain credentials (user:password@host)");
        }
        if (uri.getRawFragment() != null) {
            throw new UnsafeUrlException("URL must not contain a fragment (#...)");
        }
        return uri;
    }

    /** Rejects hosts that resolve to private, loopback, link-local or reserved addresses. */
    public void checkDestination(URI uri) {
        if (allowPrivateNetworks) {
            return;
        }
        String host = uri.getHost();
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        InetAddress[] addresses;
        try {
            addresses = resolver.resolve(host);
        } catch (UnknownHostException e) {
            throw new UnsafeUrlException("cannot resolve host " + host);
        }
        for (InetAddress address : addresses) {
            if (!isPublic(address)) {
                throw new UnsafeUrlException("host " + host + " resolves to " + address.getHostAddress()
                        + ", which is a private, loopback, link-local or reserved address");
            }
        }
    }

    static boolean isPublic(InetAddress address) {
        if (address.isAnyLocalAddress() || address.isLoopbackAddress() || address.isLinkLocalAddress()
                || address.isSiteLocalAddress() || address.isMulticastAddress()) {
            return false;
        }
        byte[] bytes = address.getAddress();
        if (address instanceof Inet4Address) {
            return isPublicIpv4(bytes);
        }
        if (address instanceof Inet6Address) {
            int first = bytes[0] & 0xFF;
            if ((first & 0xFE) == 0xFC) {
                return false; // fc00::/7 unique local addresses
            }
            if (isNat64(bytes)) {
                return isPublicIpv4(Arrays.copyOfRange(bytes, 12, 16)); // 64:ff9b::/96 embeds an IPv4 address
            }
            return true;
        }
        return false;
    }

    private static boolean isPublicIpv4(byte[] bytes) {
        int first = bytes[0] & 0xFF;
        int second = bytes[1] & 0xFF;
        int third = bytes[2] & 0xFF;
        if (first == 0 || first == 10 || first == 127) {
            return false; // "this network" (Linux connects 0.x to localhost), private, loopback
        }
        if (first == 169 && second == 254) {
            return false; // link-local, including 169.254.169.254 cloud metadata
        }
        if (first == 172 && (second & 0xF0) == 16) {
            return false; // 172.16.0.0/12 private
        }
        if (first == 192 && second == 168) {
            return false; // 192.168.0.0/16 private
        }
        if (first == 100 && (second & 0xC0) == 64) {
            return false; // 100.64.0.0/10 carrier-grade NAT
        }
        if (first == 192 && second == 0 && third == 0) {
            return false; // 192.0.0.0/24 IETF protocol assignments
        }
        if (first == 198 && (second == 18 || second == 19)) {
            return false; // 198.18.0.0/15 benchmarking
        }
        return first < 224; // 224.0.0.0/4 multicast and 240.0.0.0/4 reserved/broadcast
    }

    private static boolean isNat64(byte[] bytes) {
        if (bytes.length != 16) {
            return false;
        }
        byte[] prefix = {0x00, 0x64, (byte) 0xff, (byte) 0x9b, 0, 0, 0, 0, 0, 0, 0, 0};
        return Arrays.equals(Arrays.copyOfRange(bytes, 0, 12), prefix);
    }
}
