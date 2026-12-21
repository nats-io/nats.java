// Copyright 2015-2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at:
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.nats.client.impl;

import io.nats.client.*;
import io.nats.client.ConnectionListener.Events;
import io.nats.client.support.NatsUri;
import io.nats.client.support.ssl.ExpiringClientCertUtil;
import io.nats.client.support.ssl.ExpiringComponents;
import io.nats.client.support.ssl.SniTestServer;
import io.nats.client.support.ssl.SslTestingHelper;
import io.nats.client.utils.CloseOnUpgradeAttempt;
import io.nats.client.utils.ResourceUtils;
import io.nats.client.utils.TestBase;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.nats.client.Options.PROP_SSL_CONTEXT_FACTORY_CLASS;
import static io.nats.client.utils.ResourceUtils.createTempDirectory;
import static org.junit.jupiter.api.Assertions.*;

public class TLSConnectTests extends TestBase {

    private String convertToProtocol(String proto, NatsTestServer... servers) {
        StringBuilder sb = new StringBuilder();
        for (int x = 0; x < servers.length; x++) {
            if (x > 0) {
                sb.append(",");
            }
            sb.append(proto).append("://localhost:").append(servers[x].getNatsPort());
        }
        return sb.toString();
    }

    private static Options createTestOptionsManually(String servers) throws Exception {
        return new Options.Builder()
            .server(servers)
            .maxReconnects(0)
            .sslContext(SslTestingHelper.createTestSSLContext())
            .build();
    }

    private static Options createTestOptionsViaProperties(String servers) {
        Options options;
        Properties props = SslTestingHelper.createTestSSLProperties();
        props.setProperty(Options.PROP_SERVERS, servers);
        props.setProperty(Options.PROP_MAX_RECONNECT, "0");
        options = new Options.Builder(props).build();
        return options;
    }

    private static Options createTestOptionsViaFactoryInstance(String servers) {
        return new Options.Builder()
            .server(servers)
            .maxReconnects(0)
            .sslContextFactory(new SSLContextFactoryForTesting())
            .build();
    }

    private static Options createTestOptionsViaFactoryClassName(String servers) {
        Properties properties = new Properties();
        properties.setProperty(PROP_SSL_CONTEXT_FACTORY_CLASS, SSLContextFactoryForTesting.class.getCanonicalName());
        return new Options.Builder(properties)
            .server(servers)
            .maxReconnects(0)
            .sslContextFactory(new SSLContextFactoryForTesting())
            .build();
    }

    @Test
    public void testTlsProtocolsAtOrAbove12() {
        assertArrayEquals(new String[]{"TLSv1.2", "TLSv1.3"},
            SocketDataPort.tlsProtocolsAtOrAbove12(new String[]{"SSLv2Hello", "SSLv3", "TLSv1", "TLSv1.1", "TLSv1.2", "TLSv1.3"}));
        assertArrayEquals(new String[]{}, SocketDataPort.tlsProtocolsAtOrAbove12(new String[]{"TLSv1", "TLSv1.1"}));
        assertArrayEquals(new String[]{"TLSv1.3"}, SocketDataPort.tlsProtocolsAtOrAbove12(new String[]{"TLSv1.3"}));
    }

    /** records the protocol the handshake negotiated and the protocols the socket enabled */
    public static class ProtocolRecordingDataPort extends SocketDataPort {
        static volatile String negotiated;
        static volatile String[] enabled;

        @Override
        public void upgradeToSecure() throws IOException {
            super.upgradeToSecure();
            javax.net.ssl.SSLSocket sslSocket = (javax.net.ssl.SSLSocket) socket;
            negotiated = sslSocket.getSession().getProtocol();
            enabled = sslSocket.getSSLParameters().getProtocols();
        }
    }

    @Test
    public void testBuiltContextNegotiatesTls13AndEnablesNothingBelow12() throws Exception {
        // ADR-40, TLS versions: a context the client builds offers TLS 1.3, which nats-server negotiates, and the
        // socket enables TLS 1.2 and above only. Before, built contexts were created for TLSv1.2 and offered no 1.3
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            Options options = new Options.Builder(createTestOptionsViaProperties(ts.getURI()))
                .dataPortType(ProtocolRecordingDataPort.class.getName())
                .build();
            assertCanConnectAndPubSub(options);
            assertEquals("TLSv1.3", ProtocolRecordingDataPort.negotiated);
            List<String> enabled = Arrays.asList(ProtocolRecordingDataPort.enabled);
            assertTrue(enabled.contains("TLSv1.2") && enabled.contains("TLSv1.3"), enabled.toString());
            for (String protocol : enabled) {
                assertTrue(protocol.equals("TLSv1.2") || protocol.equals("TLSv1.3"), protocol);
            }
        }
    }

    @Test
    public void testSimpleTLSConnection() throws Exception {
        //System.setProperty("javax.net.debug", "all");
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            String servers = ts.getURI();
            assertCanConnectAndPubSub(createTestOptionsManually(servers));
            assertCanConnectAndPubSub(createTestOptionsViaProperties(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryInstance(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryClassName(servers));
        }
    }

    @Test
    public void testSimpleTlsFirstConnection() throws Exception {
        if (TestBase.atLeast2_10_3(ensureRunServerInfo())) {
            try (NatsTestServer ts = new NatsTestServer(
                NatsTestServer.builder()
                    .configFilePath("src/test/resources/tls_first.conf")
                    .skipConnectValidate())
            ) {
                String servers = ts.getURI();
                Options options = new Options.Builder()
                    .server(servers)
                    .maxReconnects(0)
                    .tlsFirst()
                    .sslContext(SslTestingHelper.createTestSSLContext())
                    .build();
                assertCanConnectAndPubSub(options);
            }
        }
    }

    @Test
    public void testSimpleUrlTLSConnection() throws Exception {
        //System.setProperty("javax.net.debug", "all");
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            String servers = convertToProtocol("tls", ts);
            assertCanConnectAndPubSub(createTestOptionsManually(servers));
            assertCanConnectAndPubSub(createTestOptionsViaProperties(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryInstance(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryClassName(servers));
        }
    }

    @Test
    public void testMultipleUrlTLSConnectionSetContext() throws Exception {
        //System.setProperty("javax.net.debug", "all");
        try (NatsTestServer server1 = new NatsTestServer("src/test/resources/tls.conf", false);
             NatsTestServer server2 = new NatsTestServer("src/test/resources/tls.conf", false);
        ) {
            String servers = convertToProtocol("tls", server1, server2);
            assertCanConnectAndPubSub(createTestOptionsManually(servers));
            assertCanConnectAndPubSub(createTestOptionsViaProperties(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryInstance(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryClassName(servers));
        }
    }

    @Test
    public void testSimpleIPTLSConnection() throws Exception {
        //System.setProperty("javax.net.debug", "all");
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            String servers = "127.0.0.1:" + ts.getNatsPort();
            assertCanConnectAndPubSub(createTestOptionsManually(servers));
            assertCanConnectAndPubSub(createTestOptionsViaProperties(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryInstance(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryClassName(servers));
        }
    }

    @Test
    public void testVerifiedTLSConnection() throws Exception {
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", false)) {
            String servers = ts.getURI();
            assertCanConnectAndPubSub(createTestOptionsManually(servers));
            assertCanConnectAndPubSub(createTestOptionsViaProperties(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryInstance(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryClassName(servers));
        }
    }

    @Test
    public void testOpenTLSConnection() throws Exception {
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            String servers = ts.getURI();
            Options options = new Options.Builder()
                .server(servers)
                .maxReconnects(0)
                .opentls()
                .build();
            assertCanConnectAndPubSub(options);

            Properties props = new Properties();
            props.setProperty(Options.PROP_SERVERS, servers);
            props.setProperty(Options.PROP_MAX_RECONNECT, "0");
            props.setProperty(Options.PROP_OPENTLS, "true");
            assertCanConnectAndPubSub(new Options.Builder(props).build());
        }
    }

    @Test
    public void testURISchemeTLSConnection() throws Exception {
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", false)) {
            String servers = "tls://localhost:"+ts.getNatsPort();
            assertCanConnectAndPubSub(createTestOptionsManually(servers));
            assertCanConnectAndPubSub(createTestOptionsViaProperties(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryInstance(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryClassName(servers));
        }
    }

    @Test
    public void testURISchemeIPTLSConnection() throws Exception {
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", false)) {
            String servers = "tls://127.0.0.1:"+ts.getNatsPort();
            assertCanConnectAndPubSub(createTestOptionsManually(servers));
            assertCanConnectAndPubSub(createTestOptionsViaProperties(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryInstance(servers));
            assertCanConnectAndPubSub(createTestOptionsViaFactoryClassName(servers));
        }
    }

    @Test
    public void testURISchemeOpenTLSConnection() throws Exception {
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            String servers = convertToProtocol("opentls", ts);
            Options options = new Options.Builder()
                .server(servers)
                .maxReconnects(0)
                .opentls()
                .build();
            assertCanConnectAndPubSub(options);

            Properties props = new Properties();
            props.setProperty(Options.PROP_SERVERS, servers);
            props.setProperty(Options.PROP_MAX_RECONNECT, "0");
            props.setProperty(Options.PROP_OPENTLS, "true");
            assertCanConnectAndPubSub(new Options.Builder(props).build());
        }
    }

    @Test
    public void testMultipleUrlOpenTLSConnection() throws Exception {
        //System.setProperty("javax.net.debug", "all");
        try (NatsTestServer server1 = new NatsTestServer("src/test/resources/tls.conf", false);
             NatsTestServer server2 = new NatsTestServer("src/test/resources/tls.conf", false);
        ) {
            String servers = convertToProtocol("opentls", server1, server2);
            Options options = new Options.Builder()
                .server(servers)
                .maxReconnects(0)
                .opentls()
                .build();
            assertCanConnectAndPubSub(options);

            Properties props = new Properties();
            props.setProperty(Options.PROP_SERVERS, servers);
            props.setProperty(Options.PROP_MAX_RECONNECT, "0");
            props.setProperty(Options.PROP_OPENTLS, "true");
            assertCanConnectAndPubSub(new Options.Builder(props).build());
        }
    }

    @Test
    public void testTLSMessageFlow() throws Exception {
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", false)) {
            SSLContext ctx = SslTestingHelper.createTestSSLContext();
            int msgCount = 100;
            Options options = new Options.Builder()
                .server(ts.getURI())
                .maxReconnects(0)
                .sslContext(ctx)
                .build();
            Connection nc = standardConnection(options);
            Dispatcher d = nc.createDispatcher((msg) -> {
                nc.publish(msg.getReplyTo(), new byte[16]);
            });
            d.subscribe("subject");

            for (int i=0;i<msgCount;i++) {
                Future<Message> incoming = nc.request("subject", null);
                Message msg = incoming.get(500, TimeUnit.MILLISECONDS);
                assertNotNull(msg);
                assertEquals(16, msg.getData().length);
            }

            standardCloseConnection(nc);
        }
    }

    @Test
    public void testTLSOnReconnect() throws InterruptedException, Exception {
        Connection nc;
        ListenerForTesting listener = new ListenerForTesting();
        int port = NatsTestServer.nextPort();
        int newPort = NatsTestServer.nextPort();

        // Use two server ports to avoid port release timing issues
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", port, false)) {
            SSLContext ctx = SslTestingHelper.createTestSSLContext();
            Options options = new Options.Builder().
                    server(ts.getURI()).
                    server(NatsTestServer.getNatsLocalhostUri(newPort)).
                    maxReconnects(-1).
                    sslContext(ctx).
                    connectionListener(listener).
                    reconnectWait(Duration.ofMillis(10)).
                    build();
            nc = standardConnection(options);
            assertInstanceOf(SocketDataPort.class, ((NatsConnection) nc).getDataPort(), "Correct data port class");
            listener.prepForStatusChange(Events.DISCONNECTED);
        }

        flushAndWaitLong(nc, listener);
        listener.prepForStatusChange(Events.RESUBSCRIBED);

        try (NatsTestServer ignored = new NatsTestServer("src/test/resources/tlsverify.conf", newPort, false)) {
            listenerConnectionWait(nc, listener, 10000);
        }

        standardCloseConnection(nc);
    }

    @Test
    public void testDisconnectOnUpgrade() {
        assertThrows(IOException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", false)) {
                SSLContext ctx = SslTestingHelper.createTestSSLContext();
                Options options = new Options.Builder().
                                    server(ts.getURI()).
                                    maxReconnects(0).
                                    dataPortType(CloseOnUpgradeAttempt.class.getCanonicalName()).
                                    sslContext(ctx).
                                    build();
                Nats.connect(options);
            }
        });
    }

    @Test
    public void testServerSecureClientNotMismatch() {
        assertThrows(IOException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", false)) {
                Options options = new Options.Builder().
                                    server(ts.getURI()).
                                    maxReconnects(0).
                                    build();
                Nats.connect(options);
            }
        });
    }

    @Test
    public void testTlsMismatchWithEveryServerFailsTheConnectAfterOnePass() throws Exception {
        // A TLS mismatch fails the attempt like any other failure. Without reconnect on connect, the connect fails
        // after one pass over the servers, the mismatch of the last attempt being the cause.
        try (NatsTestServer tls = new NatsTestServer("src/test/resources/tls.conf", false);
             NatsTestServer tls2 = new NatsTestServer("src/test/resources/tls.conf", false);
             NatsTestServer plain = new NatsTestServer();
             NatsTestServer plain2 = new NatsTestServer()) {
            // the servers require TLS, the options have no context
            _testTlsMismatchFailsTheConnect(new Options.Builder(), tls, tls2, "SSL required by server.");
            // the servers have no TLS, the options have a context
            _testTlsMismatchFailsTheConnect(new Options.Builder().sslContext(SslTestingHelper.createTestSSLContext()),
                plain, plain2, "SSL connection wanted by client.");
        }
    }

    private static void _testTlsMismatchFailsTheConnect(Options.Builder builder, NatsTestServer s1, NatsTestServer s2,
                                                        String mismatch) {
        ListenerForTesting listener = new ListenerForTesting();
        Options options = builder
            .servers(new String[]{s1.getURI(), s2.getURI()})
            .noRandomize()
            .maxReconnects(3)
            .reconnectWait(Duration.ofSeconds(1))
            .connectionListener(listener)
            .errorListener(listener)
            .build();

        IOException e = assertThrows(IOException.class, () -> Nats.connect(options));
        assertTrue(e.getMessage().startsWith("Unable to connect to NATS servers"), e.getMessage());
        assertNotNull(e.getCause(), "the mismatch is the cause");
        assertEquals(mismatch, e.getCause().getMessage());
        // one attempt per server, each reported
        assertMismatches(listener, mismatch, 2);
    }

    @Test
    public void testTlsMismatchWithEveryServerReconnectsOnConnectUntilTheLimit() throws Exception {
        // With reconnect on connect, a TLS mismatch with every server does not end the connect: it goes on as a
        // reconnect, with the wait between rounds, until every server reached maxReconnects, and then returns the
        // closed connection.
        try (NatsTestServer tls = new NatsTestServer("src/test/resources/tls.conf", false);
             NatsTestServer tls2 = new NatsTestServer("src/test/resources/tls.conf", false);
             NatsTestServer plain = new NatsTestServer();
             NatsTestServer plain2 = new NatsTestServer()) {
            // the servers require TLS, the options have no context
            _testTlsMismatchReconnectsOnConnect(new Options.Builder(), tls, tls2, "SSL required by server.");
            // the servers have no TLS, the options have a context
            SSLContext context = SslTestingHelper.createTestSSLContext();
            _testTlsMismatchReconnectsOnConnect(new Options.Builder().sslContext(context),
                plain, plain2, "SSL connection wanted by client.");
        }
    }

    private static void _testTlsMismatchReconnectsOnConnect(Options.Builder builder,
                                                            NatsTestServer s1, NatsTestServer s2,
                                                            String mismatch) throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        long reconnectWaitMillis = 300;
        Options options = builder
            .servers(new String[]{s1.getURI(), s2.getURI()})
            .noRandomize()
            .maxReconnects(2)
            .reconnectWait(Duration.ofMillis(reconnectWaitMillis))
            .connectionListener(listener)
            .errorListener(listener)
            .build();

        long start = System.nanoTime();
        Connection nc = Nats.connectReconnectOnConnect(options); // does not throw
        long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
        assertEquals(Connection.Status.CLOSED, nc.getStatus());
        // each server: the attempt of the connect pass, then maxReconnects attempts in the reconnect rounds
        assertMismatches(listener, mismatch, 6);
        // the first reconnect round starts at once, the second one after the wait
        assertTrue(elapsedMillis >= reconnectWaitMillis,
            "the reconnect waited between its rounds: " + elapsedMillis + " ms");
    }

    // waits for the reports, which are delivered on the callback executor, then checks their count
    private static void assertMismatches(ListenerForTesting listener, String mismatch, long expected) {
        awaitMismatches(listener, mismatch, expected, 5000);
        assertEquals(expected, countMismatches(listener, mismatch),
            () -> new ArrayList<>(listener.getExceptions()).toString());
    }

    // waits until at least the given number of attempts were reported as failed with the mismatch, or the time is up
    private static boolean awaitMismatches(ListenerForTesting listener, String mismatch, long atLeast,
                                           long timeoutMillis) {
        long end = System.currentTimeMillis() + timeoutMillis;
        while (countMismatches(listener, mismatch) < atLeast) {
            if (System.currentTimeMillis() > end) {
                return false;
            }
            sleep(10);
        }
        return true;
    }

    private static long countMismatches(ListenerForTesting listener, String mismatch) {
        // a copy, since the reports are added on the callback executor
        List<Exception> exceptions = new ArrayList<>(listener.getExceptions());
        return exceptions.stream().filter(x -> x != null && String.valueOf(x.getMessage()).contains(mismatch)).count();
    }

    @Test
    public void testTlsMismatchWithOneServerDoesNotStopTheConnect() throws Exception {
        // A single server can be misconfigured. A mismatch with it fails that attempt and the next server is tried.
        try (NatsTestServer tls = new NatsTestServer("src/test/resources/tls.conf", false);
             NatsTestServer plain = new NatsTestServer()) {
            // no context: the server that requires TLS is passed over, the plain one is reached
            ListenerForTesting listener = new ListenerForTesting();
            Options options = new Options.Builder()
                .servers(new String[]{tls.getURI(), plain.getURI()})
                .noRandomize()
                .maxReconnects(0)
                .errorListener(listener)
                .build();
            try (Connection nc = standardConnectionWait(Nats.connect(options))) {
                assertEquals(plain.getNatsPort(), options.createURIForServer(nc.getConnectedUrl()).getPort());
            }
            assertEquals(1, countMismatches(listener, "SSL required by server."), listener.getExceptions().toString());

            // a context: the plain server is passed over, the one with TLS is reached
            listener = new ListenerForTesting();
            options = new Options.Builder()
                .servers(new String[]{plain.getURI(), tls.getURI()})
                .noRandomize()
                .maxReconnects(0)
                .sslContext(SslTestingHelper.createTestSSLContext())
                .errorListener(listener)
                .build();
            try (Connection nc = standardConnectionWait(Nats.connect(options))) {
                assertEquals(tls.getNatsPort(), options.createURIForServer(nc.getConnectedUrl()).getPort());
            }
            assertEquals(1, countMismatches(listener, "SSL connection wanted by client."), listener.getExceptions().toString());
        }
    }

    @Test
    public void testTlsMismatchNextToAnUnreachableServerKeepsReconnecting() throws Exception {
        // A mismatch and an unreachable server are both failed attempts: the reconnect budget is used before the
        // connection closes.
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer tls = new NatsTestServer("src/test/resources/tls.conf", false)) {
            Options options = new Options.Builder()
                .servers(new String[]{tls.getURI(), "nats://localhost:" + NatsTestServer.nextPort()})
                .noRandomize()
                .maxReconnects(1)
                .reconnectWait(Duration.ofMillis(100))
                .connectionListener(listener)
                .errorListener(listener)
                .build();
            listener.prepForStatusChange(Events.CLOSED);
            Connection nc = Nats.connectReconnectOnConnect(options); // does not throw: the budget is used, then the connection closes
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));
            assertEquals(Connection.Status.CLOSED, nc.getStatus());
            // the initial round and at least one reconnect round reached the server that requires TLS
            assertTrue(countMismatches(listener, "SSL required by server.") >= 2, listener.getExceptions().toString());
        }
    }

    @Test
    public void testServerStartsRequiringTlsClientHasNoContextReconnectsUntilTheLimit() throws Exception {
        // A connected client without an SSL context meets a server that requires TLS on reconnect. The mismatch fails
        // each attempt like any other failure: the reconnect goes on, with the wait between rounds, until the server
        // reached maxReconnects, and then the connection closes.
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer()) {
            long reconnectWaitMillis = 100;
            Options options = new Options.Builder()
                .server(ts.getURI())
                .maxReconnects(3)
                .reconnectWait(Duration.ofMillis(reconnectWaitMillis))
                .connectionListener(listener)
                .errorListener(listener)
                .build();
            assertFalse(options.isTLSRequired());
            ProxyConnection conn = new ProxyConnection(options, SERVER_UNCHANGED);
            conn.connect(false);
            standardConnectionWait(conn);

            conn.serverType = SERVER_CLAIMS_TLS_REQUIRED;
            listener.prepForStatusChange(Events.CLOSED);
            long start = System.nanoTime();
            assertThrows(IOException.class, conn::forceReconnect); // the reconnect ended with the connection closed
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            assertEquals(Connection.Status.CLOSED, conn.getStatus());
            // the connect reset the server's count, so the reconnect has maxReconnects + 1 attempts, one per round
            assertMismatches(listener, "SSL required by server.", 4);
            // the first round starts at once, each of the other three after the wait
            assertTrue(elapsedMillis >= 3 * reconnectWaitMillis,
                "the reconnect waited between its rounds: " + elapsedMillis + " ms");
        }
    }

    @Test
    public void testTlsMismatchIsRetriedUntilTheServerNoLongerRequiresTls() throws Exception {
        // A TLS mismatch is a failed attempt and the server is tried again: once it no longer requires TLS, the client
        // without an SSL context connects to it, on the connect with reconnect on connect and on a reconnect.
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer()) {
            Options options = new Options.Builder()
                .server(ts.getURI())
                .maxReconnects(20)
                .reconnectWait(Duration.ofMillis(100))
                .connectionListener(listener)
                .errorListener(listener)
                .build();
            String mismatch = "SSL required by server.";

            // the connect with reconnect on connect: the server requires TLS for the first attempts
            ProxyConnection conn = new ProxyConnection(options, SERVER_CLAIMS_TLS_REQUIRED);
            Thread agree = stopClaimingTlsAfter(conn, listener, mismatch, 2);
            conn.connect(true);
            agree.join();
            assertEquals(Connection.Status.CONNECTED, conn.getStatus());
            long mismatches = countMismatches(listener, mismatch);
            assertTrue(mismatches >= 2, () -> new ArrayList<>(listener.getExceptions()).toString());

            // a reconnect: the server requires TLS again for some attempts
            conn.serverType = SERVER_CLAIMS_TLS_REQUIRED;
            agree = stopClaimingTlsAfter(conn, listener, mismatch, mismatches + 2);
            conn.forceReconnect();
            agree.join();
            assertEquals(Connection.Status.CONNECTED, conn.getStatus());
            assertTrue(countMismatches(listener, mismatch) >= mismatches + 2,
                () -> new ArrayList<>(listener.getExceptions()).toString());
            conn.close();
        }
    }

    // once the client reported the given number of attempts that failed with the mismatch, the proxy passes the
    // server's INFO through unchanged again
    private static Thread stopClaimingTlsAfter(ProxyConnection conn, ListenerForTesting listener, String mismatch,
                                               long mismatches) {
        Thread t = new Thread(() -> {
            awaitMismatches(listener, mismatch, mismatches, 10_000);
            conn.serverType = SERVER_UNCHANGED;
        });
        t.start();
        return t;
    }

    // A connection that remembers what it knew at the moment it reported connected.
    static class InfoCountingConnection extends ProxyConnection {
        volatile int infosHandledAtConnected = -1;
        volatile Collection<String> serversAtConnected;

        InfoCountingConnection(Options options) throws Exception {
            super(options, SERVER_UNCHANGED);
        }

        @Override
        protected void updateStatus(Status newStatus, String uriDetail) {
            if (newStatus == Status.CONNECTED) {
                infosHandledAtConnected = infosHandled;
                serversAtConnected = getServers();
            }
            super.updateStatus(newStatus, uriDetail);
        }
    }

    private static final String CLUSTER_TLS_CONF = "src/test/resources/cluster_tls.conf";

    private static String[] clusterInserts(int listenPort, int routePort) {
        return new String[] {
            "cluster {",
            "name: tlsClusterName",
            "listen: localhost:" + listenPort,
            "routes = [",
            "nats-route://localhost:" + routePort,
            "]",
            "}"
        };
    }

    // Connects to the server with a good context and waits until it has reported the other cluster member,
    // so that the tests that follow meet a formed cluster whose INFO carries connect_urls.
    private static void waitForClusterToForm(NatsTestServer server) throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        Options options = new Options.Builder()
            .server(server.getURI())
            .sslContext(SslTestingHelper.createTestSSLContext())
            .connectionListener(listener)
            .build();
        listener.prepForStatusChange(Events.DISCOVERED_SERVERS);
        try (Connection nc = standardConnectionWait(Nats.connect(options))) {
            if (nc.getServers().size() < 2) {
                assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "cluster did not form");
            }
        }
    }

    @Test
    public void testPlaintextInfoIsNotUsedWhenTlsFollows() throws Exception {
        // ADR-40: on TLS after INFO the INFO read in plaintext must not supply discovered servers, whether the
        // handshake then succeeds or fails. Here it fails, and the pool still holds only the configured server.
        int aPort = NatsTestServer.nextPort();
        int bPort = NatsTestServer.nextPort();
        int aCluster = NatsTestServer.nextPort();
        int bCluster = NatsTestServer.nextPort();
        try (NatsTestServer a = new NatsTestServer(CLUSTER_TLS_CONF, clusterInserts(aCluster, bCluster), aPort, false);
             NatsTestServer b = new NatsTestServer(CLUSTER_TLS_CONF, clusterInserts(bCluster, aCluster), bPort, false)) {
            waitForClusterToForm(a);

            ListenerForTesting listener = new ListenerForTesting();
            Options options = new Options.Builder()
                .server(a.getURI())
                .sslContext(SslTestingHelper.getFailContext())
                .maxReconnects(0)
                .connectionListener(listener)
                .errorListener(listener)
                .build();
            ProxyConnection conn = new ProxyConnection(options, SERVER_UNCHANGED);
            assertThrows(Exception.class, () -> conn.connect(false));

            // one handshake failure: the other member was never learned, so it was never dialed
            List<Exception> exceptions = listener.getExceptions();
            long handshakeFailures = exceptions.stream().filter(e -> String.valueOf(e.getMessage()).contains("Fail mode: all certificates rejected")).count();
            assertEquals(1, handshakeFailures, exceptions.toString());
            assertFalse(conn.getServers().toString().contains(":" + bPort), conn.getServers().toString());
            assertEquals(0, listener.getEventCount(Events.DISCOVERED_SERVERS));
        }
    }

    @Test
    public void testInfoAfterFirstPongIsWaitedForOnTlsAfterInfo() throws Exception {
        // ADR-40: on TLS after INFO against nats-server 2.12 and later, the INFO that follows the first PONG brings
        // the discovered servers inside TLS, and the client waits for it before it reports connected.
        ensureRunServerInfo();
        if (TestBase.atLeast2_12()) {
            int aPort = NatsTestServer.nextPort();
            int bPort = NatsTestServer.nextPort();
            int aCluster = NatsTestServer.nextPort();
            int bCluster = NatsTestServer.nextPort();
            try (NatsTestServer a = new NatsTestServer(CLUSTER_TLS_CONF, clusterInserts(aCluster, bCluster), aPort, false);
                 NatsTestServer b = new NatsTestServer(CLUSTER_TLS_CONF, clusterInserts(bCluster, aCluster), bPort, false)) {
                waitForClusterToForm(a);

                Options options = new Options.Builder()
                    .server(a.getURI())
                    .sslContext(SslTestingHelper.createTestSSLContext())
                    .maxReconnects(0)
                    .build();
                InfoCountingConnection conn = new InfoCountingConnection(options);
                conn.connect(false);
                standardConnectionWait(conn);
                assertTrue(conn.infosHandledAtConnected >= 2, "the plaintext INFO and the INFO after the first PONG, got " + conn.infosHandledAtConnected);
                assertTrue(conn.serversAtConnected.toString().contains(":" + bPort), "discovered server known when connected was reported: " + conn.serversAtConnected);
                closeConnection(conn, 1000);
            }
        }
    }

    @Test
    public void testLameDuckInPlaintextInfoIsIgnoredWhenTlsFollows() throws Exception {
        // ADR-40: the lame duck flag of the INFO read in plaintext before a TLS upgrade raises no event.
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            ListenerForTesting listener = new ListenerForTesting();
            Options options = new Options.Builder()
                .server(ts.getURI())
                .sslContext(SslTestingHelper.createTestSSLContext())
                .maxReconnects(0)
                .connectionListener(listener)
                .build();
            ProxyConnection conn = new ProxyConnection(options, SERVER_CLAIMS_LAME_DUCK);
            listener.prepForStatusChange(Events.CONNECTED);
            conn.connect(false);
            standardConnectionWait(conn);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS)); // callbacks are delivered in order, so any LAME_DUCK came first
            assertEquals(0, listener.getEventCount(Events.LAME_DUCK));
            if (TestBase.atLeast2_12(ensureRunServerInfo())) {
                // the INFO after the first PONG arrived inside TLS before connected was reported, also from a standalone server
                assertTrue(conn.infosHandled >= 2, "infos handled: " + conn.infosHandled);
            }
            closeConnection(conn, 1000);
        }

        // the same flag on a plaintext connection is acted on
        try (NatsTestServer ts = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Options options = new Options.Builder()
                .server(ts.getURI())
                .maxReconnects(0)
                .connectionListener(listener)
                .build();
            ProxyConnection conn = new ProxyConnection(options, SERVER_CLAIMS_LAME_DUCK);
            listener.prepForStatusChange(Events.LAME_DUCK);
            conn.connect(false);
            standardConnectionWait(conn);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));
            assertEquals(1, listener.getEventCount(Events.LAME_DUCK));
            closeConnection(conn, 1000);
        }
    }

    @Test
    public void testDataAfterInfoBeforeTlsUpgradeFailsAsHandshakeFailure() throws Exception {
        // ADR-40: bytes received after the INFO line and before the TLS handshake are not acted on. The attempt
        // fails at once as a TLS handshake failure that quotes the server's line as untrusted text.
        String payload = "INFO {\"server_id\":\"test\",\"version\":\"2.11.0\",\"tls_required\":true}\r\n-ERR 'maximum connections exceeded'\r\n";
        try (ServerSocket ss = InfoHandlerTests.serverThatWritesThenCloses(payload)) {
            ListenerForTesting listener = new ListenerForTesting();
            Options options = new Options.Builder()
                .server("nats://localhost:" + ss.getLocalPort())
                .sslContext(SslTestingHelper.createTestSSLContext())
                .maxReconnects(0)
                .errorListener(listener)
                .build();
            assertThrows(IOException.class, () -> Nats.connect(options));
            List<Exception> exceptions = listener.getExceptions();
            assertTrue(exceptions.stream().anyMatch(e -> {
                String m = String.valueOf(e.getMessage());
                return m.contains("TLS handshake failed") && m.contains("\"-ERR 'maximum connections exceeded'\"");
            }), exceptions.toString());
            assertTrue(listener.getErrors().isEmpty(), "the -ERR was not acted on: " + listener.getErrors());
        }
    }

    // a data port whose handshake wait never confirms the handshake, and that records what it writes in plaintext
    public static class UnconfirmedHandshakeDataPort extends SocketDataPort {
        public static final AtomicInteger plaintextWrites = new AtomicInteger();
        public static final AtomicReference<String> plaintext = new AtomicReference<>("");

        public static void reset() {
            plaintextWrites.set(0);
            plaintext.set("");
        }

        @Override
        protected void awaitHandshake(CompletableFuture<Void> handshakeCompleted, Duration timeout) throws IOException {
            throw new IOException("TLS handshake not confirmed, by the test");
        }

        @Override
        public void write(byte[] src, int toWrite) throws IOException {
            if (!isSecure) {
                plaintextWrites.incrementAndGet();
                plaintext.accumulateAndGet(new String(src, 0, toWrite, StandardCharsets.UTF_8), String::concat);
            }
            super.write(src, toWrite);
        }
    }

    @Test
    public void testAnUnconfirmedHandshakeFailsTheAttemptBeforeConnect() throws Exception {
        // ADR-40, TLS: when the handshake-completed notification does not arrive, the upgrade fails the attempt, and
        // nothing is written in plaintext after INFO: no CONNECT, so no credential. Before, the failure was reported
        // and the upgrade returned with the plaintext streams in place, and CONNECT went out on the raw socket
        UnconfirmedHandshakeDataPort.reset();
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            ListenerForTesting listener = new ListenerForTesting();
            Options options = new Options.Builder()
                .server(ts.getURI())
                .sslContext(SslTestingHelper.createTestSSLContext())
                .dataPortType(UnconfirmedHandshakeDataPort.class.getName())
                .userInfo("user", "secret")
                .maxReconnects(0)
                .errorListener(listener)
                .build();
            IOException e = assertThrows(IOException.class, () -> Nats.connect(options));
            assertTrue(String.valueOf(e.getCause()).contains("TLS handshake not confirmed"), String.valueOf(e.getCause()));
            assertEquals(0, UnconfirmedHandshakeDataPort.plaintextWrites.get(), "written in plaintext: " + UnconfirmedHandshakeDataPort.plaintext.get());
            assertFalse(UnconfirmedHandshakeDataPort.plaintext.get().contains("secret"));
        }
    }

    @Test
    public void testTlsFirstWithoutContextUsesTheDefaultContext() throws Exception {
        if (TestBase.atLeast2_10_3(ensureRunServerInfo())) {
            SSLContext originalDefault = SSLContext.getDefault();
            try (NatsTestServer ts = new NatsTestServer(
                NatsTestServer.builder()
                    .configFilePath("src/test/resources/tls_first.conf")
                    .skipConnectValidate())
            ) {
                SSLContext.setDefault(SslTestingHelper.createTestSSLContext());
                Options options = new Options.Builder()
                    .server(ts.getURI())
                    .maxReconnects(0)
                    .tlsFirst()
                    .build();
                assertTrue(options.isTLSRequired());
                assertCanConnectAndPubSub(options);
            }
            finally {
                SSLContext.setDefault(originalDefault);
            }
        }
    }

    @Test
    public void testClientSecureServerNotMismatch() {
        assertThrows(IOException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer()) {
                SSLContext ctx = SslTestingHelper.createTestSSLContext();
                Options options = new Options.Builder().
                                    server(ts.getURI()).
                                    maxReconnects(0).
                                    sslContext(ctx).
                                    build();
                Nats.connect(options);
            }
        });
    }

    @Test
    public void testClientServerCertMismatch() {
        AtomicReference<Exception> listenedException = new AtomicReference<>();
        ErrorListener el = new ErrorListener() {
            @Override
            public void exceptionOccurred(Connection conn, Exception exp) {
                listenedException.set(exp);
            }
        };

        assertThrows(IOException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer("src/test/resources/tlsverify.conf", false)) {
                SSLContext ctx = SslTestingHelper.createEmptySSLContext();
                Options options = new Options.Builder()
                        .server(ts.getURI())
                        .maxReconnects(0)
                        .sslContext(ctx)
                        .errorListener(el)
                        .build();
                Nats.connect(options);
            }
        });

        Exception e = listenedException.get();
        assertNotNull(e);
        assertInstanceOf(CertificateException.class, e.getCause().getCause());
    }

    @Test
    public void testSSLContextFactoryPropertiesPassOnCorrectly() throws NoSuchAlgorithmException {
        SSLContextFactoryForTesting factory = new SSLContextFactoryForTesting();
        new Options.Builder()
            .sslContextFactory(factory)
            .keystorePath("keystorePath")
            .keystorePassword("ksp".toCharArray())
            .truststorePath("truststorePath")
            .truststorePassword("tsp".toCharArray())
            .secure()
            .opentls()
            .tlsAlgorithm("tlsAlgorithm")
            .build();

        assertEquals("keystorePath", factory.properties.keystorePath);
        assertEquals("keystorePath", factory.properties.getKeystorePath());
        assertEquals("ksp", new String(factory.properties.keystorePassword));
        assertEquals("ksp", new String(factory.properties.getKeystorePassword()));
        assertEquals("truststorePath", factory.properties.truststorePath);
        assertEquals("truststorePath", factory.properties.getTruststorePath());
        assertEquals("tsp", new String(factory.properties.truststorePassword));
        assertEquals("tsp", new String(factory.properties.getTruststorePassword()));
        assertEquals("tlsAlgorithm", factory.properties.tlsAlgorithm);
        assertEquals("tlsAlgorithm", factory.properties.getTlsAlgorithm());
    }

    private static final int SERVER_UNCHANGED = 0;     // INFO passed through
    private static final int SERVER_INSECURE = 1;      // tls_required removed from INFO
    private static final int SERVER_TLS_AVAILABLE = 2; // tls_required turned into tls_available
    private static final int SERVER_TLS_REQUIRED = 3;  // INFO passed through, the server itself requires TLS
    private static final int SERVER_CLAIMS_TLS_REQUIRED = 4; // tls_required added to the INFO of a plain server
    private static final int SERVER_CLAIMS_LAME_DUCK = 5;    // ldm added to the first INFO only
    static class ProxyConnection extends NatsConnection {
        volatile int serverType; // a test may change it while the connection runs
        int infosHandled;

        public ProxyConnection(String servers, boolean tlsFirst, ErrorListener listener, int serverType) throws Exception {
            this(makeMiddleman(servers, tlsFirst, listener), serverType);
        }

        public ProxyConnection(Options options, int serverType) throws Exception {
            super(options);
            this.serverType = serverType;
        }

        private static Options makeMiddleman(String servers, boolean tlsFirst, ErrorListener listener) throws Exception {
            Options.Builder builder = new Options.Builder()
                .server(servers)
                .maxReconnects(0)
                .sslContext(SslTestingHelper.createTestSSLContext())
                .errorListener(listener);

            if (tlsFirst) {
                builder.tlsFirst();
            }

            return builder.build();
        }

        @Override
        protected void handleInfo(String infoJson) {
            infosHandled++;
            switch (serverType) {
                case SERVER_CLAIMS_LAME_DUCK:
                    super.handleInfo(infosHandled == 1 ? infoJson.replaceFirst("\\{", "{\"ldm\":true,") : infoJson); break;
                case SERVER_INSECURE:
                    super.handleInfo(infoJson.replace(",\"tls_required\":true", "")); break;
                case SERVER_TLS_AVAILABLE:
                    super.handleInfo(infoJson.replace("\"tls_required\":true", "\"tls_available\":true")); break;
                case SERVER_CLAIMS_TLS_REQUIRED:
                    super.handleInfo(infoJson.replaceFirst("\\{", "{\"tls_required\":true,")); break;
                default:
                    super.handleInfo(infoJson);
            }
        }
    }

    /*
        1. client tls first      | secure proxy | server insecure      -> connects
        2. client tls first      | secure proxy | server tls required  -> connects
        3. client tls first      | secure proxy | server tls available -> connects
        4. client regular secure | secure proxy | server insecure      -> mismatch exception
        5. client regular secure | secure proxy | server tls required  -> connects
        6. client regular secure | secure proxy | server tls available -> connects
    */
    @Test
    public void testProxyTlsFirst() throws Exception {
        if (TestBase.atLeast2_10_3(ensureRunServerInfo())) {
            // cannot check connect b/c tls first
            try (NatsTestServer ts = new NatsTestServer(
                NatsTestServer.builder()
                    .configFilePath("src/test/resources/tls_first.conf")
                    .skipConnectValidate())
            ) {
                // 1. client tls first | secure proxy | server insecure -> connects
                ProxyConnection connTI = new ProxyConnection(ts.getURI(), true, null, SERVER_INSECURE);
                connTI.connect(false);
                closeConnection(standardConnectionWait(connTI), 1000);

                // 2. client tls first | secure proxy | server tls required -> connects
                ProxyConnection connTR = new ProxyConnection(ts.getURI(), true, null, SERVER_TLS_REQUIRED);
                connTR.connect(false);
                closeConnection(standardConnectionWait(connTR), 1000);

                // 3. client tls first | secure proxy | server tls available -> connects
                ProxyConnection connTA = new ProxyConnection(ts.getURI(), true, null, SERVER_TLS_AVAILABLE);
                connTA.connect(false);
                closeConnection(standardConnectionWait(connTA), 1000);
            }
        }
    }

    @Test
    public void testProxyNotTlsFirst() throws Exception {
        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            // 4. client regular secure | secure proxy | server insecure -> mismatch exception
            ListenerForTesting listener = new ListenerForTesting();
            ProxyConnection connRI = new ProxyConnection(ts.getURI(), false, listener, SERVER_INSECURE);
            assertThrows(Exception.class, () -> connRI.connect(false));
            assertEquals(1, listener.getExceptions().size());
            assertTrue(listener.getExceptions().get(0).getMessage().contains("SSL connection wanted by client"));

            // 5. client regular secure | secure proxy | server tls required  -> connects
            ProxyConnection connRR = new ProxyConnection(ts.getURI(), false, null, SERVER_TLS_REQUIRED);
            connRR.connect(false);
            closeConnection(standardConnectionWait(connRR), 1000);

            // 6. client regular secure | secure proxy | server tls available -> connects
            ProxyConnection connRA = new ProxyConnection(ts.getURI(), false, null, SERVER_TLS_AVAILABLE);
            connRA.connect(false);
            closeConnection(standardConnectionWait(connRA), 1000);
        }
    }

    @Test
    public void testConnectFailsFromSslContext() throws Exception {
        SSLContext sslContext = SslTestingHelper.getFailContext();

        SslTestErrorListener el = new SslTestErrorListener(1);

        try (NatsTestServer ts = new NatsTestServer("src/test/resources/tls.conf", false)) {
            Options options = new Options.Builder()
                .server(ts.getURI())
                .sslContext(sslContext)
                .maxReconnects(1)
                .connectionTimeout(Duration.ofSeconds(2))
                .errorListener(el)
                .build();

            try (Connection nc = Nats.connect(options)) {
                fail("Should not have connected");
            }
            catch (Exception e) {
                assertTrue(e.getMessage().contains("Unable to connect to NATS servers"));
            }

            assertTrue(el.latch.await(2, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testConnectFailsCertAlreadyExpired() throws Exception {
        Path tmpDir = null;
        try {
            ExpiringComponents expiring = ExpiringClientCertUtil.createExpired();
            validateExpiry(expiring, true);

            tmpDir = createTempDirectory();
            String configFilePath = expiring.writeNatsConfig(tmpDir);

            SslTestErrorListener el = new SslTestErrorListener(1);

            try (NatsTestServer ts = new NatsTestServer(configFilePath, false)) {
                Options options = new Options.Builder()
                    .server(ts.getURI())
                    .sslContext(expiring.sslContext)
                    .maxReconnects(1)
                    .connectionTimeout(Duration.ofSeconds(5))
                    .errorListener(el)
                    .build();

                try (Connection nc = Nats.connect(options)) {
                    fail("should have thrown an exception");
                }
                catch (Exception e) {
                    assertTrue(e.getMessage().contains("Unable to connect to NATS servers"));
                }

                assertTrue(el.latch.await(2, TimeUnit.SECONDS));
            }
        }
        finally {
            ResourceUtils.deleteFileOrFolder(tmpDir);
        }
    }

    static final int CLIENT_CERT_VALIDITY_MILLIS = 5000;

    @Test
    public void testReconnectFailsAfterCertExpires() throws Exception {
        Path tmpDir = null;
        try {
            ExpiringComponents expiring = ExpiringClientCertUtil.create(CLIENT_CERT_VALIDITY_MILLIS);
            validateExpiry(expiring, false);

            tmpDir = createTempDirectory();
            String configFilePath = expiring.writeNatsConfig(tmpDir);

            SslTestConnectionListener cl = new SslTestConnectionListener(1);
            SslTestErrorListener el = new SslTestErrorListener(2);

            Connection nc;
            try (NatsTestServer ts1 = new NatsTestServer(configFilePath, false)) {
                try (NatsTestServer ts2 = new NatsTestServer(configFilePath, false)) {
                    Options options = new Options.Builder()
                        .servers(new String[]{ts2.getURI(), ts1.getURI()})
                        .noRandomize()
                        .sslContext(expiring.sslContext)
                        .maxReconnects(1)
                        .connectionTimeout(Duration.ofSeconds(5))
                        .connectionListener(cl)
                        .errorListener(el)
                        .build();

                    nc = Nats.connect(options);
                    assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                    assertTrue(cl.latch.await(2, TimeUnit.SECONDS));
                    sleep(CLIENT_CERT_VALIDITY_MILLIS); // sleep enough time for the cert to expire
                    validateExpiry(expiring, true);
                }
                assertTrue(el.latch.await(2, TimeUnit.SECONDS));
                nc.close();
            }
        }
        finally {
            ResourceUtils.deleteFileOrFolder(tmpDir);
        }
    }

    @Test
    public void testForceReconnectFailsAfterCertExpires() throws Exception {
        Path tmpDir = null;
        try {
            ExpiringComponents expiring = ExpiringClientCertUtil.create(CLIENT_CERT_VALIDITY_MILLIS);
            validateExpiry(expiring, false);

            tmpDir = createTempDirectory();
            String configFilePath = expiring.writeNatsConfig(tmpDir);

            SslTestConnectionListener cl = new SslTestConnectionListener(1);
            SslTestErrorListener el = new SslTestErrorListener(2);

            try (NatsTestServer ts = new NatsTestServer(configFilePath, false)) {
                Options options = new Options.Builder()
                    .server(ts.getURI())
                    .sslContext(expiring.sslContext)
                    .maxReconnects(1)
                    .connectionTimeout(Duration.ofSeconds(5))
                    .connectionListener(cl)
                    .errorListener(el)
                    .build();

                try (Connection nc = Nats.connect(options)) {
                    assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                    assertTrue(cl.latch.await(2, TimeUnit.SECONDS));
                    sleep(CLIENT_CERT_VALIDITY_MILLIS); // sleep enough time for the cert to expire
                    validateExpiry(expiring, true);
                    // the reconnect ended with the connection closed
                    assertThrows(IOException.class, nc::forceReconnect);
                    assertEquals(Connection.Status.CLOSED, nc.getStatus());
                    assertTrue(el.latch.await(2, TimeUnit.SECONDS));
                }
            }
        }
        finally {
            ResourceUtils.deleteFileOrFolder(tmpDir);
        }
    }

    private void validateExpiry(ExpiringComponents expiring, boolean expired) {
        Date expiry = expiring.sslContext.getClientCertificateExpiry();
        Date now = new Date();
        if (expired) {
            assertTrue(expiry.before(now));
        }
        else {
            assertFalse(expiry.before(now));
        }
    }

    static class SslTestConnectionListener implements ConnectionListener {
        public CountDownLatch latch;

        public SslTestConnectionListener(int latchAmount) {
            latch = new CountDownLatch(latchAmount);
        }

        @Override
        public void connectionEvent(Connection conn, Events type) {
            if (type == Events.CONNECTED) {
                latch.countDown();
            }
        }
    }

    static class SslTestErrorListener implements ErrorListener {
        public CountDownLatch latch;

        public SslTestErrorListener(int latchAmount) {
            latch = new CountDownLatch(latchAmount);
        }

        @Override
        public void exceptionOccurred(Connection conn, Exception exp) {
            if (hasSslOrSocketCauseInChain(exp)) {
                if (latch.getCount() > 0) {
                    latch.countDown();
                }
            }
        }

        boolean hasSslOrSocketCauseInChain(Throwable t) {
            while (t != null) {
                if (t instanceof SSLException || t instanceof SocketException) {
                    return true;
                }
                t = t.getCause();
            }
            return false;
        }
    }

    // ---- a ws:// server when the options require TLS ----

    private static Options.Builder tlsRequiring(int port, SniTestServer.Certificates certificates, ListenerForTesting listener) throws Exception {
        // the certificate carries 127.0.0.1 as an ip subject alternative name, so the default hostname verification passes
        return new Options.Builder()
            .server("tls://127.0.0.1:" + port)
            .sslContext(certificates.clientContext())
            .connectionListener(listener)
            .errorListener(listener)
            .noRandomize()
            .connectionTimeout(Duration.ofSeconds(2));
    }

    // a pool that hands out the given server first; it can ignore serverRejected and keep the server,
    // and it can hold only that server
    private static ServerPool poolWithFirst(NatsUri first, boolean keepsRejected, boolean only) {
        return new NatsServerPool() {
            @Override
            public void initialize(@NonNull Options opts) {
                super.initialize(opts);
                listLock.lock();
                try {
                    if (only) {
                        entryList.clear();
                    }
                    entryList.add(0, new ServerPoolEntry(first, false));
                }
                finally {
                    listLock.unlock();
                }
            }

            @Override
            public void serverRejected(@NonNull NatsUri nuri) {
                if (!keepsRejected) {
                    super.serverRejected(nuri);
                }
            }
        };
    }

    private static boolean rejectedAsNeverUpgraded(ListenerForTesting.ServerRejectedEvent e, String server) {
        return e.server.equals(server) && e.reason.contains("never upgraded to TLS");
    }

    private static void assertNotReportedAsException(ListenerForTesting listener, String server) {
        for (Exception e : listener.getExceptions()) {
            assertFalse(e.getMessage() != null && e.getMessage().contains(server), e.toString());
        }
    }

    @Test
    public void testConnectUrlsEntriesWithASchemeAreSkippedAndNotDialed() throws Exception {
        // ADR-40, the form of a connect_urls entry: an entry that carries a scheme is skipped as a whole and reported,
        // whatever the scheme, each time an INFO carries it. It never enters the pool, so it is never dialed, with or
        // without TLS, and it is not a rejected server. The other entries are used, and are dialed the way the server
        // that reported them was dialed: here over TLS
        SniTestServer.Certificates certificates = new SniTestServer.Certificates(SniTestServer.HOST, true);
        ListenerForTesting listener = new ListenerForTesting();
        try (ServerSocket plain = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            String hostPort = "127.0.0.1:" + plain.getLocalPort();
            List<String> withScheme = Arrays.asList("ws://" + hostPort, "nats://" + hostPort, "tls://" + hostPort, "wss://" + hostPort);
            try (SniTestServer second = new SniTestServer(certificates, false, withScheme, true)) {
                List<String> entries = new ArrayList<>(withScheme);
                entries.add("127.0.0.1:" + second.port());
                try (SniTestServer first = new SniTestServer(certificates, false, entries, true)) {
                    Options options = tlsRequiring(first.port(), certificates, listener)
                        // the seed is an ip address, so a discovered ip address has no name to inherit; the certificate
                        // carries the address, which this option verifies it against (ADR-40, the TLS name of a discovered server)
                        .tlsVerifyDiscoveredByIp()
                        .reconnectWait(Duration.ofMillis(50))
                        .maxReconnects(3)
                        .build();
                    Connection nc = Nats.connect(options);
                    try {
                        nc.flush(Duration.ofSeconds(2));
                        assertTrue(listener._eventually(2000, listener::getConnectionEvents, e -> e == Events.DISCOVERED_SERVERS));
                        Collection<String> servers = nc.getServers();
                        assertEquals(2, servers.size(), servers.toString());
                        assertTrue(servers.contains("tls://127.0.0.1:" + first.port()), servers.toString());
                        assertTrue(servers.contains("tls://127.0.0.1:" + second.port()), servers.toString());

                        // one report per entry, with the entry as sent and the reason
                        assertTrue(listener._eventually(2000, listener::getDiscoveredServerSkippedEvents, e -> e.entry.equals("wss://" + hostPort)));
                        List<ListenerForTesting.DiscoveredServerSkippedEvent> skipped = listener.getDiscoveredServerSkippedEvents();
                        assertEquals(withScheme.size(), skipped.size(), skipped.toString());
                        for (String entry : withScheme) {
                            assertTrue(skipped.stream().anyMatch(e -> e.entry.equals(entry) && e.reason.equals("the entry carries a scheme")), skipped.toString());
                        }
                        assertTrue(listener.getServerRejectedEvents().isEmpty(), listener.getServerRejectedEvents().toString());
                        assertNotReportedAsException(listener, hostPort);

                        // the first server goes away: the reconnect lands on the second, whose INFO carries the same entries,
                        // which are skipped and reported again
                        listener.prepForStatusChange(Events.RECONNECTED);
                        first.close();
                        assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));
                        assertEquals("tls://127.0.0.1:" + second.port(), nc.getConnectedUrl());
                        assertTrue(listener._eventually(2000, () -> Collections.singletonList(listener.getDiscoveredServerSkippedEvents().size()), n -> n == 2 * withScheme.size()));
                        assertTrue(listener.getServerRejectedEvents().isEmpty(), listener.getServerRejectedEvents().toString());
                        servers = nc.getServers();
                        for (String server : servers) {
                            assertFalse(server.contains(hostPort), servers.toString());
                        }
                        plain.setSoTimeout(500);
                        assertThrows(SocketTimeoutException.class, plain::accept);
                    }
                    finally {
                        nc.close();
                    }
                }
            }
        }
    }

    @Test
    public void testPlainWebsocketServerFromThePoolIsSkipped() throws Exception {
        // a custom ServerPool can hand the connection a ws:// server; a connect_urls entry cannot bring one, since
        // an entry with a scheme never enters the pool. With TLS required it is skipped without being dialed,
        // reported through serverRejected, and handed back to the pool, which drops it;
        // the connection goes on to the next server
        SniTestServer.Certificates certificates = new SniTestServer.Certificates(SniTestServer.HOST, true);
        ListenerForTesting listener = new ListenerForTesting();
        try (ServerSocket plainWs = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             SniTestServer server = new SniTestServer(certificates, false, 0, true)) {
            NatsUri wsUri = new NatsUri("ws://127.0.0.1:" + plainWs.getLocalPort());
            Options options = tlsRequiring(server.port(), certificates, listener).serverPool(poolWithFirst(wsUri, false, false)).build();
            try (Connection nc = Nats.connect(options)) {
                nc.flush(Duration.ofSeconds(2));
                assertEquals("tls://127.0.0.1:" + server.port(), nc.getConnectedUrl());
                assertTrue(listener._eventually(2000, listener::getServerRejectedEvents, e -> rejectedAsNeverUpgraded(e, wsUri.toString())));
                assertEquals(1, listener.getServerRejectedEvents().size(), listener.getServerRejectedEvents().toString());
                assertNotReportedAsException(listener, wsUri.toString());
                assertFalse(nc.getServers().contains(wsUri.toString()), nc.getServers().toString());
                plainWs.setSoTimeout(500);
                assertThrows(SocketTimeoutException.class, plainWs::accept);
            }
        }
    }

    @Test
    public void testConnectEndsWhenThePoolKeepsOnlyARejectedServer() throws Exception {
        // a pool that ignores serverRejected keeps handing the ws:// server out. With nothing usable in between,
        // the connect ends and fails naming it, instead of spinning on the pool
        SniTestServer.Certificates certificates = new SniTestServer.Certificates(SniTestServer.HOST, true);
        ListenerForTesting listener = new ListenerForTesting();
        try (ServerSocket plainWs = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            NatsUri wsUri = new NatsUri("ws://127.0.0.1:" + plainWs.getLocalPort());
            Options options = tlsRequiring(NatsTestServer.nextPort(), certificates, listener)
                .serverPool(poolWithFirst(wsUri, true, true))
                .build();
            IOException e = assertThrows(IOException.class, () -> Nats.connect(options));
            assertTrue(e.getMessage().contains("Unable to connect"), e.getMessage());
            assertTrue(e.getMessage().contains(wsUri.toString()), e.getMessage());
            assertTrue(listener._eventually(2000, listener::getServerRejectedEvents, ev -> rejectedAsNeverUpgraded(ev, wsUri.toString())));
            assertEquals(1, listener.getServerRejectedEvents().size(), listener.getServerRejectedEvents().toString());
            plainWs.setSoTimeout(500);
            assertThrows(SocketTimeoutException.class, plainWs::accept);
        }
    }

    @Test
    public void testReconnectEndsWhenThePoolKeepsOnlyARejectedServer() throws Exception {
        // the pool keeps the ws:// server next to the TLS server. The connect lands on the TLS server with one
        // report. When the TLS server goes away, the reconnect reports the ws:// server once more, uses up the
        // TLS server's attempts, and ends when the pool hands the ws:// server back with nothing usable since
        SniTestServer.Certificates certificates = new SniTestServer.Certificates(SniTestServer.HOST, true);
        ListenerForTesting listener = new ListenerForTesting();
        try (ServerSocket plainWs = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             SniTestServer server = new SniTestServer(certificates, false, 0, true)) {
            NatsUri wsUri = new NatsUri("ws://127.0.0.1:" + plainWs.getLocalPort());
            Options options = tlsRequiring(server.port(), certificates, listener)
                .serverPool(poolWithFirst(wsUri, true, false))
                .reconnectWait(Duration.ofMillis(50))
                .maxReconnects(2)
                .build();
            Connection nc = Nats.connect(options);
            try {
                nc.flush(Duration.ofSeconds(2));
                assertEquals("tls://127.0.0.1:" + server.port(), nc.getConnectedUrl());
                assertTrue(listener._eventually(2000, listener::getServerRejectedEvents, ev -> rejectedAsNeverUpgraded(ev, wsUri.toString())));
                assertEquals(1, listener.getServerRejectedEvents().size(), listener.getServerRejectedEvents().toString());

                listener.prepForStatusChange(Events.CLOSED);
                server.close();
                assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS));
                assertEquals(2, listener.getServerRejectedEvents().size(), listener.getServerRejectedEvents().toString());
                plainWs.setSoTimeout(500);
                assertThrows(SocketTimeoutException.class, plainWs::accept);
            }
            finally {
                nc.close();
            }
        }
    }
}
