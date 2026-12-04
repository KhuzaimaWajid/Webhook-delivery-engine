package dev.khuzaima.webhooks.security;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Map;
import org.junit.jupiter.api.Test;

class UrlPolicyTest {

    /** Fake DNS so the tests never touch the network. */
    private static UrlPolicy strictPolicyWithDns(Map<String, String> records) {
        return new UrlPolicy(false, host -> {
            String ip = records.get(host);
            if (ip == null) {
                throw new UnknownHostException(host);
            }
            return new InetAddress[] {InetAddress.getByName(ip)};
        });
    }

    private static boolean isPublic(String ip) throws UnknownHostException {
        return UrlPolicy.isPublic(InetAddress.getByName(ip));
    }

    @Test
    void acceptsPublicHttpAndHttpsUrls() {
        UrlPolicy policy = strictPolicyWithDns(Map.of("hooks.example.com", "93.184.216.34"));

        URI uri = policy.check("https://hooks.example.com/webhooks?tenant=1");

        assertEquals("hooks.example.com", uri.getHost());
        assertDoesNotThrow(() -> policy.check("http://hooks.example.com:8443/in"));
    }

    @Test
    void rejectsMalformedOrUnsupportedUrls() {
        UrlPolicy policy = new UrlPolicy(true);

        assertThrows(UnsafeUrlException.class, () -> policy.check(null));
        assertThrows(UnsafeUrlException.class, () -> policy.check(""));
        assertThrows(UnsafeUrlException.class, () -> policy.check("not a url"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("ftp://example.com/file"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("file:///etc/passwd"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("/relative/path"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("https://user:pass@example.com/"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("https://example.com/#fragment"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("https://example.com/" + "a".repeat(2100)));
    }

    @Test
    void rejectsHostsThatResolveToInternalAddresses() {
        UrlPolicy policy = strictPolicyWithDns(Map.of(
                "metadata.internal", "169.254.169.254",
                "db.internal", "10.0.0.5",
                "sneaky.example.com", "127.0.0.1"));

        UnsafeUrlException metadata = assertThrows(UnsafeUrlException.class,
                () -> policy.check("http://metadata.internal/latest/meta-data"));
        assertTrue(metadata.getMessage().contains("169.254.169.254"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("http://db.internal:5432/"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("http://sneaky.example.com/hook"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("http://unknown.example.com/hook"));
    }

    @Test
    void rejectsIpLiteralsInsidePrivateRanges() {
        UrlPolicy policy = new UrlPolicy(false);

        assertThrows(UnsafeUrlException.class, () -> policy.check("http://127.0.0.1/"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("http://[::1]:8080/"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("http://[fd00::1]/"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("http://0.0.0.0/"));
    }

    @Test
    void classifiesAddresses() throws UnknownHostException {
        assertTrue(isPublic("8.8.8.8"));
        assertTrue(isPublic("93.184.216.34"));
        assertTrue(isPublic("2606:4700:4700::1111"));

        assertFalse(isPublic("127.0.0.1"));
        assertFalse(isPublic("10.1.2.3"));
        assertFalse(isPublic("172.16.0.1"));
        assertFalse(isPublic("172.31.255.255"));
        assertTrue(isPublic("172.32.0.1"));
        assertFalse(isPublic("192.168.1.1"));
        assertFalse(isPublic("169.254.169.254"));
        assertFalse(isPublic("100.64.0.1"));
        assertFalse(isPublic("0.1.2.3"));
        assertFalse(isPublic("224.0.0.1"));
        assertFalse(isPublic("255.255.255.255"));
        assertFalse(isPublic("::1"));
        assertFalse(isPublic("fe80::1"));
        assertFalse(isPublic("fc00::1"));
        assertFalse(isPublic("::ffff:10.0.0.1"), "IPv4-mapped IPv6 of a private address");
        assertFalse(isPublic("64:ff9b::a00:1"), "NAT64 of 10.0.0.1");
        assertTrue(isPublic("64:ff9b::808:808"), "NAT64 of 8.8.8.8");
    }

    @Test
    void allowPrivateNetworksSkipsTheAddressCheckButNotTheShapeCheck() {
        UrlPolicy policy = new UrlPolicy(true);

        assertDoesNotThrow(() -> policy.check("http://localhost:9090/hooks"));
        assertDoesNotThrow(() -> policy.check("http://receiver:9090/hooks"));
        assertThrows(UnsafeUrlException.class, () -> policy.check("gopher://localhost/"));
    }
}
