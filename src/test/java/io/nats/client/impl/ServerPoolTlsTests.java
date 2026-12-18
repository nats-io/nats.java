// Copyright 2026 The NATS Authors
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

import io.nats.client.Connection;
import io.nats.client.ConnectionListener.Events;
import io.nats.client.Nats;
import io.nats.client.NatsTestServer;
import io.nats.client.Options;
import io.nats.client.ServerPool;
import io.nats.client.Subscription;
import io.nats.client.support.NatsUri;
import io.nats.client.support.ssl.SniTestServer;
import io.nats.client.support.ssl.SniTestServer.Certificates;
import io.nats.client.support.ssl.SslTestingHelper;
import io.nats.client.utils.TestBase;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A tls:// or wss:// url that a server pool hands out turns TLS on for the connection, with SSLContext.getDefault()
 * and verification on, for that attempt and every later one, to any server. A tls or wss url in the pool's list turns
 * it on as well. The state is the connection's, never the options'. Once the connection uses TLS, a server learned
 * from an INFO that arrived without TLS is not dialed when the name it would be verified against came without TLS.
 * <p>The tests set the JVM's default SSL context to one that trusts the test servers, and restore it.</p>
 */
@Isolated // the JVM's default SSL context is set for the time of a test
public class ServerPoolTlsTests extends TestBase {
    private static final String TLS_CONF = "src/test/resources/tls.conf";
    private static final String WSS_CONF = "src/test/resources/wss.conf";

    interface Body {
        void run() throws Exception;
    }

    private static void withDefaultContext(SSLContext context, Body body) throws Exception {
        SSLContext original = SSLContext.getDefault();
        SSLContext.setDefault(context);
        try {
            body.run();
        }
        finally {
            SSLContext.setDefault(original);
        }
    }

    /**
     * A server pool written from scratch, not from NatsServerPool. It hands its servers out in order, over and over,
     * and drops none of them. What getServerList lists can be set apart from what it hands out. It resolves the names
     * it is given to 127.0.0.1, can fail the lookup of a name, and adds each discovered entry under a scheme of its own
     * choosing when it has one.
     */
    static class ScratchPool implements ServerPool {
        final List<NatsUri> servers = new CopyOnWriteArrayList<>();
        volatile List<String> listed; // what getServerList returns; null for the servers handed out
        volatile String discoveredScheme; // null ignores discovered servers
        final Set<String> names = ConcurrentHashMap.newKeySet(); // resolved to 127.0.0.1
        final Set<String> failingLookups = ConcurrentHashMap.newKeySet();
        volatile Runnable onInitialize;
        private int next;

        ScratchPool(String... urls) throws URISyntaxException {
            for (String url : urls) {
                servers.add(new NatsUri(url));
            }
        }

        ScratchPool resolving(String... hosts) {
            names.addAll(Arrays.asList(hosts));
            return this;
        }

        ScratchPool listing(String... urls) {
            listed = Arrays.asList(urls);
            return this;
        }

        synchronized void replace(NatsUri... uris) {
            servers.clear();
            servers.addAll(Arrays.asList(uris));
            next = 0;
        }

        @Override
        public void initialize(@NonNull Options opts) {
            Runnable r = onInitialize;
            if (r != null) {
                r.run();
            }
        }

        @Override
        public boolean acceptDiscoveredUrls(@NonNull List<@NonNull String> discoveredServers) {
            String scheme = discoveredScheme;
            boolean added = false;
            if (scheme != null) {
                for (String hostPort : discoveredServers) {
                    try {
                        NatsUri uri = new NatsUri(scheme + "://" + hostPort);
                        if (!servers.contains(uri)) {
                            servers.add(uri);
                            added = true;
                        }
                    }
                    catch (URISyntaxException ignore) {
                        // not used
                    }
                }
            }
            return added;
        }

        @Override
        public synchronized NatsUri peekNextServer() {
            return servers.isEmpty() ? null : servers.get(next % servers.size());
        }

        @Override
        public synchronized NatsUri nextServer() {
            NatsUri uri = peekNextServer();
            next++;
            return uri;
        }

        @Deprecated // the one the default of resolveHostToIps(String, boolean, boolean) calls
        @Override
        public List<String> resolveHostToIps(@NonNull String host) {
            if (failingLookups.contains(host)) {
                throw new IllegalStateException("the lookup of " + host + " fails in this test");
            }
            return names.contains(host) ? Collections.singletonList("127.0.0.1") : null;
        }

        @Override
        public void connectSucceeded(@NonNull NatsUri nuri) {}

        @Override
        public void connectFailed(@NonNull NatsUri nuri) {}

        @Override
        public @NonNull List<String> getServerList() {
            List<String> l = listed;
            if (l != null) {
                return new ArrayList<>(l);
            }
            List<String> list = new ArrayList<>();
            for (NatsUri uri : servers) {
                list.add(uri.toString());
            }
            return list;
        }

        @Override
        public boolean hasSecureServer() {
            return false;
        }
    }

    /** the default pool, with the .test names resolved to 127.0.0.1, which a test can give a server of its own */
    static class TestNamesPool extends NatsServerPool {
        @Override
        public List<String> resolveHostToIps(@NonNull String host, boolean maxOneResult, boolean includeIPV6) {
            return host.endsWith(".test") ? Collections.singletonList("127.0.0.1") : super.resolveHostToIps(host, maxOneResult, includeIPV6);
        }

        void add(String url) throws URISyntaxException {
            listLock.lock();
            try {
                entryList.add(new ServerPoolEntry(new NatsUri(url), false));
            }
            finally {
                listLock.unlock();
            }
        }
    }

    /**
     * A plaintext server that speaks just enough of the protocol for a client to connect: an INFO without TLS, with the
     * connect_urls given, and PONG for every PING. It records the bytes clients sent.
     */
    static class PlainServer implements AutoCloseable {
        private final ServerSocket listener;
        private final ExecutorService executor = Executors.newCachedThreadPool();
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private final String info;
        private volatile boolean closed;
        final AtomicInteger accepted = new AtomicInteger();
        final AtomicInteger finished = new AtomicInteger();
        final StringBuffer received = new StringBuffer();

        PlainServer(List<String> connectUrls) throws IOException {
            this(connectUrls, "");
        }

        /** @param infoExtra more fields for the INFO, each starting with a comma */
        PlainServer(List<String> connectUrls, String infoExtra) throws IOException {
            listener = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
            String urls = connectUrls.isEmpty() ? "" : ",\"connect_urls\":[\"" + String.join("\",\"", connectUrls) + "\"]";
            info = "INFO {\"server_id\":\"plain\",\"version\":\"2.12.0\",\"proto\":1,\"max_payload\":1048576" + urls + infoExtra + "}\r\n";
            executor.submit(this::acceptLoop);
        }

        int port() {
            return listener.getLocalPort();
        }

        private void acceptLoop() {
            try {
                while (!closed) {
                    Socket socket = listener.accept();
                    accepted.incrementAndGet();
                    sockets.add(socket);
                    executor.submit(() -> serve(socket));
                }
            }
            catch (IOException ignore) {
                // closed
            }
        }

        private void serve(Socket socket) {
            try (Socket ignored = socket) {
                OutputStream out = socket.getOutputStream();
                out.write(info.getBytes(StandardCharsets.UTF_8));
                out.flush();
                InputStream in = socket.getInputStream();
                byte[] buf = new byte[4096];
                int n;
                while ((n = in.read(buf)) > 0) {
                    String chunk = new String(buf, 0, n, StandardCharsets.ISO_8859_1);
                    received.append(chunk);
                    for (int at = chunk.indexOf("PING\r\n"); at != -1; at = chunk.indexOf("PING\r\n", at + 1)) {
                        out.write("PONG\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                    out.flush();
                }
            }
            catch (IOException ignore) {
                // the client went away
            }
            finally {
                sockets.remove(socket);
                finished.incrementAndGet();
            }
        }

        @Override
        public void close() throws Exception {
            closed = true;
            listener.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /** records the url of each server dialed, of each connection secured with TLS, and each CONNECT line sent */
    public static class RecordingDataPort extends SocketDataPort {
        static final List<String> dialed = new CopyOnWriteArrayList<>();
        static final List<String> secured = new CopyOnWriteArrayList<>();
        static final List<String> connects = new CopyOnWriteArrayList<>();
        private volatile String url;

        static void reset() {
            dialed.clear();
            secured.clear();
            connects.clear();
        }

        @Override
        public void connect(@NonNull NatsConnection conn, @NonNull NatsUri nuri, @NonNull NatsUri unresolvedUri, long timeoutNanos) throws IOException {
            url = unresolvedUri.toString();
            dialed.add(url);
            super.connect(conn, nuri, unresolvedUri, timeoutNanos);
        }

        @Override
        public void upgradeToSecure() throws IOException {
            super.upgradeToSecure();
            secured.add(url);
        }

        @Override
        public void write(byte[] src, int toWrite) throws IOException {
            String text = new String(src, 0, toWrite, StandardCharsets.UTF_8);
            int at = text.indexOf("CONNECT ");
            if (at != -1) {
                int end = text.indexOf("\r\n", at);
                connects.add(text.substring(at, end == -1 ? text.length() : end));
            }
            super.write(src, toWrite);
        }
    }

    private static Options.Builder noTlsOptions(ServerPool pool, ListenerForTesting listener) {
        return new Options.Builder()
            .serverPool(pool)
            .connectionListener(listener)
            .errorListener(listener)
            .connectionTimeout(Duration.ofSeconds(2))
            .reconnectWait(Duration.ofMillis(50))
            .dataPortType(RecordingDataPort.class.getName());
    }

    private static void roundTrip(Connection nc) throws Exception {
        String subject = "pool.tls." + System.nanoTime();
        Subscription sub = nc.subscribe(subject);
        nc.publish(subject, new byte[]{1});
        nc.flush(Duration.ofSeconds(2));
        assertNotNull(sub.nextMessage(Duration.ofSeconds(2)), "round trip");
    }

    // true when one reported exception has every needle somewhere in its cause chain
    private static boolean reported(ListenerForTesting listener, String... needles) {
        for (Exception e : listener.getExceptions()) {
            StringBuilder chain = new StringBuilder();
            for (Throwable t = e; t != null; t = t.getCause()) {
                chain.append(t.getClass().getName()).append(": ").append(t.getMessage()).append(" | ");
            }
            boolean all = true;
            for (String needle : needles) {
                all &= chain.toString().contains(needle);
            }
            if (all) {
                return true;
            }
        }
        return false;
    }

    private static boolean eventually(long millis, java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + millis;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                return false;
            }
            Thread.sleep(20);
        }
        return true;
    }

    @Test
    public void testTlsUrlFromThePoolTurnsTlsOnForTheConnect() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            String url = "tls://localhost:" + ts.getNatsPort();
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                RecordingDataPort.reset();
                ListenerForTesting listener = new ListenerForTesting();
                ScratchPool pool = new ScratchPool(url).listing(); // only the url handed out turns TLS on
                Options options = noTlsOptions(pool, listener).maxReconnects(0).build();
                assertFalse(options.isTLSRequired());
                try (Connection nc = Nats.connect(options)) {
                    assertEquals(url, nc.getConnectedUrl());
                    roundTrip(nc);
                    assertEquals(Collections.singletonList(url), RecordingDataPort.secured);
                    assertEquals(1, RecordingDataPort.connects.size(), RecordingDataPort.connects.toString());
                    assertTrue(RecordingDataPort.connects.get(0).contains("\"tls_required\":true"), RecordingDataPort.connects.get(0));
                    // the options describe themselves, not the connection
                    assertFalse(nc.getOptions().isTLSRequired());
                    assertNull(nc.getOptions().getSslContext());
                }
            });

            // the default context verifies: one that does not trust the server's CA fails the handshake
            withDefaultContext(SslTestingHelper.createEmptySSLContext(), () -> {
                ListenerForTesting listener = new ListenerForTesting();
                Options options = noTlsOptions(new ScratchPool(url).listing(), listener).maxReconnects(0).build();
                assertThrows(IOException.class, () -> Nats.connect(options));
                assertTrue(reported(listener, "SSLHandshakeException"), listener.getExceptions().toString());
            });
        }
    }

    @Test
    public void testTlsUrlFromThePoolTurnsTlsOnForAReconnect() throws Exception {
        NatsTestServer plain = new NatsTestServer();
        try (NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            String plainUrl = "nats://localhost:" + plain.getNatsPort();
            String tlsUrl = "tls://localhost:" + ts.getNatsPort();
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                RecordingDataPort.reset();
                ListenerForTesting listener = new ListenerForTesting();
                ScratchPool pool = new ScratchPool(plainUrl);
                Options options = noTlsOptions(pool, listener).maxReconnects(-1).build();
                Connection nc = Nats.connect(options);
                try {
                    assertEquals(plainUrl, nc.getConnectedUrl());
                    assertTrue(RecordingDataPort.secured.isEmpty(), "plaintext until a url turns TLS on");
                    assertTrue(RecordingDataPort.connects.get(0).contains("\"tls_required\":false"), RecordingDataPort.connects.get(0));

                    pool.replace(new NatsUri(tlsUrl));
                    pool.listing(); // only the url handed out turns TLS on
                    listener.prepForStatusChange(Events.RECONNECTED);
                    plain.close();
                    assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + listener.getExceptions());
                    assertEquals(tlsUrl, nc.getConnectedUrl());
                    assertEquals(Collections.singletonList(tlsUrl), RecordingDataPort.secured);
                    roundTrip(nc);
                }
                finally {
                    nc.close();
                }
            });
        }
        finally {
            plain.close();
        }
    }

    @Test
    public void testTlsUrlForAServerWithoutTlsFailsBeforeAnythingIsSent() throws Exception {
        try (PlainServer plain = new PlainServer(Collections.emptyList())) {
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                ListenerForTesting listener = new ListenerForTesting();
                ScratchPool pool = new ScratchPool("tls://127.0.0.1:" + plain.port());
                Options options = noTlsOptions(pool, listener).userInfo("user", "secret").maxReconnects(0).build();
                assertThrows(IOException.class, () -> Nats.connect(options));
                assertTrue(reported(listener, "SSL connection wanted by client"), listener.getExceptions().toString());
                assertTrue(eventually(5000, () -> plain.accepted.get() == 1 && plain.finished.get() == 1));
                assertEquals("", plain.received.toString(), "nothing is written after the server's INFO");
            });
        }
    }

    @Test
    public void testNatsUrlAfterATlsUrlIsDialedWithTls() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            String natsUrl = "nats://localhost:" + ts.getNatsPort();
            int nothingListens = NatsTestServer.nextPort();
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                // the tls:// attempt is refused
                _testNatsUrlAfterATlsUrl("tls://127.0.0.1:" + nothingListens, null, natsUrl);
                // the tls:// attempt fails in its name lookup, before anything is dialed
                _testNatsUrlAfterATlsUrl("tls://lookup-fails.test:" + nothingListens, "lookup-fails.test", natsUrl);
            });
        }
    }

    private static void _testNatsUrlAfterATlsUrl(String tlsUrl, String failingLookup, String natsUrl) throws Exception {
        RecordingDataPort.reset();
        ListenerForTesting listener = new ListenerForTesting();
        // the list holds no tls url, so only the url handed out turns TLS on
        ScratchPool pool = new ScratchPool(tlsUrl, natsUrl).listing(natsUrl);
        if (failingLookup != null) {
            pool.failingLookups.add(failingLookup);
        }
        Options options = noTlsOptions(pool, listener).maxReconnects(0).build();
        try (Connection nc = Nats.connect(options)) {
            assertEquals(natsUrl, nc.getConnectedUrl());
            assertEquals(Collections.singletonList(natsUrl), RecordingDataPort.secured);
            roundTrip(nc);
        }
        if (failingLookup != null) {
            assertTrue(reported(listener, "name lookup of " + failingLookup), listener.getExceptions().toString());
            assertFalse(RecordingDataPort.dialed.contains(tlsUrl), "the failed lookup dialed nothing");
        }
    }

    @Test
    public void testAPoolListingATlsUrlUsesTlsFromTheFirstAttempt() throws Exception {
        // the pool lists nats:// before tls://: the first attempt, to the nats:// server, already uses TLS
        try (NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            String natsUrl = "nats://localhost:" + ts.getNatsPort();
            String tlsUrl = "tls://127.0.0.1:" + NatsTestServer.nextPort(); // never reached
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                RecordingDataPort.reset();
                ListenerForTesting listener = new ListenerForTesting();
                Options options = noTlsOptions(new ScratchPool(natsUrl, tlsUrl), listener).maxReconnects(0).build();
                try (Connection nc = Nats.connect(options)) {
                    assertEquals(natsUrl, nc.getConnectedUrl(), "the url does not show the TLS");
                    assertEquals(Collections.singletonList(natsUrl), RecordingDataPort.dialed);
                    assertEquals(Collections.singletonList(natsUrl), RecordingDataPort.secured);
                    roundTrip(nc);
                }
            });
        }
    }

    @Test
    public void testAServerThePoolDropsDuringTheWaitIsNotDialed() throws Exception {
        _testPoolChangesDuringTheWait(false);
    }

    @Test
    public void testAServerThePoolKeepsWhenATlsUrlArrivesDuringTheWaitIsDialedWithTls() throws Exception {
        _testPoolChangesDuringTheWait(true);
    }

    // The pool replaces or extends its servers while the connection waits before a round, with no setServers: the
    // server it handed out before the wait is not dialed in plaintext. Dropped, it is not dialed at all; kept next to
    // the new tls:// url, it is dialed with TLS, which the plain server fails before anything is sent
    private static void _testPoolChangesDuringTheWait(boolean keepsTheOldServer) throws Exception {
        try (NatsTestServer plain = new NatsTestServer();
             NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            NatsUri plainUri = new NatsUri("nats://localhost:" + plain.getNatsPort());
            NatsUri tlsUri = new NatsUri("tls://localhost:" + ts.getNatsPort());
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                ListenerForTesting listener = new ListenerForTesting();
                ScratchPool pool = new ScratchPool(plainUri.toString());
                AtomicBoolean waiting = new AtomicBoolean();
                AtomicBoolean changed = new AtomicBoolean();
                Options options = noTlsOptions(pool, listener)
                    .maxReconnects(-1)
                    .reconnectDelayBehavior(Options.ReconnectDelayBehavior.BeforeAllRounds)
                    .reconnectDelayHandler(round -> {
                        if (waiting.get() && changed.compareAndSet(false, true)) {
                            if (keepsTheOldServer) {
                                pool.replace(tlsUri, plainUri); // the old server comes back after the tls:// one
                            }
                            else {
                                pool.replace(tlsUri);
                            }
                        }
                        return Duration.ofMillis(50);
                    })
                    .build();
                Connection nc = Nats.connect(options);
                try {
                    assertEquals(plainUri.toString(), nc.getConnectedUrl());
                    RecordingDataPort.reset();
                    waiting.set(true);
                    listener.prepForStatusChange(Events.RECONNECTED);
                    nc.forceReconnect();
                    assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + listener.getExceptions());
                    assertTrue(changed.get());
                    assertEquals(tlsUri.toString(), nc.getConnectedUrl());
                    roundTrip(nc);
                    assertEquals(1, RecordingDataPort.connects.size(), "one CONNECT, over TLS: " + RecordingDataPort.connects);
                    assertTrue(RecordingDataPort.connects.get(0).contains("\"tls_required\":true"), RecordingDataPort.connects.get(0));
                    if (keepsTheOldServer) {
                        assertEquals(Arrays.asList(plainUri.toString(), tlsUri.toString()), RecordingDataPort.dialed);
                        assertTrue(reported(listener, "SSL connection wanted by client"), listener.getExceptions().toString());
                    }
                    else {
                        assertEquals(Collections.singletonList(tlsUri.toString()), RecordingDataPort.dialed);
                    }
                }
                finally {
                    nc.close();
                }
            });
        }
    }

    @Test
    public void testAHostNameLearnedWithoutTlsIsSkippedUntilAnInfoOverTlsNamesIt() throws Exception {
        // A pool written from scratch builds its own urls: here tls:// for every discovered entry. A plaintext server
        // names learned.test, a host name, which a trusted certificate covers. Once TLS is on, that name came without
        // TLS, so the server is skipped and reported, not dialed. An INFO over TLS that names it makes it usable.
        Certificates certificates = new Certificates("learned.test", true);
        try (SniTestServer learned = new SniTestServer(certificates, false, Collections.emptyList(), true)) {
            String learnedEntry = "learned.test:" + learned.port();
            String learnedUrl = "tls://" + learnedEntry;
            try (SniTestServer named = new SniTestServer(certificates, false, Collections.singletonList(learnedEntry), true)) {
                PlainServer plain = new PlainServer(Collections.singletonList(learnedEntry));
                try {
                    String plainUrl = "nats://plain.test:" + plain.port();
                    String namedUrl = "tls://127.0.0.1:" + named.port(); // verified against its address
                    withDefaultContext(certificates.clientContext(), () -> {
                        RecordingDataPort.reset();
                        ListenerForTesting listener = new ListenerForTesting();
                        ScratchPool pool = new ScratchPool(plainUrl).resolving("plain.test", "learned.test");
                        pool.discoveredScheme = "tls";
                        Options options = noTlsOptions(pool, listener).server(plainUrl).maxReconnects(-1).build();
                        Connection nc = Nats.connect(options);
                        try {
                            assertEquals(plainUrl, nc.getConnectedUrl());
                            assertTrue(eventually(5000, () -> pool.getServerList().contains(learnedUrl)), pool.getServerList().toString());
                            pool.servers.add(new NatsUri(namedUrl));

                            // the pool lists tls:// urls now: the reconnect uses TLS, and skips the learned server
                            listener.prepForStatusChange(Events.RECONNECTED);
                            plain.close();
                            assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + listener.getExceptions());
                            assertEquals(namedUrl, nc.getConnectedUrl());
                            assertEquals(0, learned.accepted.get(), "the learned server was not dialed");
                            assertFalse(RecordingDataPort.dialed.contains(learnedUrl), RecordingDataPort.dialed.toString());
                            assertTrue(listener.getDiscoveredServerSkippedEvents().stream().anyMatch(e ->
                                e.entry.equals(learnedEntry) && e.reason.contains("without TLS") && e.reason.contains("tlsServerName")),
                                listener.getDiscoveredServerSkippedEvents().toString());
                            assertTrue(listener.getServerRejectedEvents().isEmpty(), "not rejected: " + listener.getServerRejectedEvents());

                            // the server reached over TLS named the learned server in its INFO after the first PONG,
                            // which the connection waited for: it is used on the next reconnect
                            listener.prepForStatusChange(Events.RECONNECTED);
                            named.close();
                            assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + listener.getExceptions());
                            assertEquals(learnedUrl, nc.getConnectedUrl());
                            assertEquals("learned.test", learned.requestedName.get(2, TimeUnit.SECONDS));
                            roundTripNoEcho(nc);
                        }
                        finally {
                            nc.close();
                        }
                    });
                }
                finally {
                    plain.close();
                }
            }
        }
    }

    // the fake servers answer PING only, so a round trip is a flush
    private static void roundTripNoEcho(Connection nc) throws Exception {
        nc.flush(Duration.ofSeconds(2));
    }

    @Test
    public void testAnIpAddressLearnedWithoutTlsIsVerifiedAgainstTheNameItInherited() throws Exception {
        // The default pool gives an ip address discovered through p.test, a configured server, the name p.test. Once
        // a tls:// url turns TLS on, the address is dialed with TLS and verified against p.test: the certificate names
        // p.test only, and the server serves it only for that name
        Certificates certificates = new Certificates("p.test", false);
        try (SniTestServer learned = new SniTestServer(certificates, false, Collections.emptyList(), false)) {
            String learnedUrl = "nats://127.0.0.1:" + learned.port();
            PlainServer plain = new PlainServer(Collections.singletonList("127.0.0.1:" + learned.port()));
            try {
                String plainUrl = "nats://p.test:" + plain.port();
                withDefaultContext(certificates.clientContext(), () -> {
                    RecordingDataPort.reset();
                    ListenerForTesting listener = new ListenerForTesting();
                    TestNamesPool pool = new TestNamesPool();
                    Options options = noTlsOptions(pool, listener).server(plainUrl).noRandomize().maxReconnects(5).build();
                    Connection nc = Nats.connect(options);
                    try {
                        assertEquals(plainUrl, nc.getConnectedUrl());
                        assertTrue(eventually(5000, () -> nc.getServers().contains(learnedUrl)), nc.getServers().toString());
                        pool.add("tls://127.0.0.1:" + NatsTestServer.nextPort()); // the pool lists a tls:// url now

                        listener.prepForStatusChange(Events.RECONNECTED);
                        plain.close();
                        assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + listener.getExceptions());
                        assertEquals(learnedUrl, nc.getConnectedUrl(), "the url does not show the TLS");
                        assertEquals("p.test", learned.requestedName.get(2, TimeUnit.SECONDS));
                        assertTrue(RecordingDataPort.secured.contains(learnedUrl), RecordingDataPort.secured.toString());
                        roundTripNoEcho(nc);
                    }
                    finally {
                        nc.close();
                    }
                });
            }
            finally {
                plain.close();
            }
        }
    }

    @Test
    public void testWssUrlFromThePoolTurnsTlsOnAndAWsUrlIsThenRejected() throws Exception {
        try (NatsTestServer wss = new NatsTestServer(WSS_CONF, false);
             ServerSocket plainWs = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            String deadWss = "wss://127.0.0.1:" + NatsTestServer.nextPort();
            String wsUrl = "ws://127.0.0.1:" + plainWs.getLocalPort();
            String wssUrl = "wss://localhost:" + wss.getNonNatsPort();
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                RecordingDataPort.reset();
                ListenerForTesting listener = new ListenerForTesting();
                // the first wss:// url turns TLS on though its attempt fails; the list holds no url
                ScratchPool pool = new ScratchPool(deadWss, wsUrl, wssUrl).listing();
                Options options = noTlsOptions(pool, listener).maxReconnects(0).build();
                try (Connection nc = Nats.connect(options)) {
                    assertEquals(wssUrl, nc.getConnectedUrl());
                    roundTrip(nc);
                    assertTrue(listener._eventually(2000, listener::getServerRejectedEvents,
                        e -> e.server.equals(wsUrl) && e.reason.contains("never upgraded to TLS")), listener.getServerRejectedEvents().toString());
                    assertFalse(RecordingDataPort.dialed.contains(wsUrl), RecordingDataPort.dialed.toString());
                    assertEquals(Collections.singletonList(wssUrl), RecordingDataPort.secured);
                }
            });
        }
    }

    @Test
    public void testOpentlsUrlFromThePoolNeverCreatesTheTrustAllContext() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(TLS_CONF, false);
             NatsTestServer plain = new NatsTestServer()) {
            String opentlsUrl = "opentls://localhost:" + ts.getNatsPort();
            String plainUrl = "nats://localhost:" + plain.getNatsPort();

            // no context: rejected, never dialed, and the connection goes on to the next server
            RecordingDataPort.reset();
            ListenerForTesting listener = new ListenerForTesting();
            Options options = noTlsOptions(new ScratchPool(opentlsUrl, plainUrl), listener).maxReconnects(0).build();
            try (Connection nc = Nats.connect(options)) {
                assertEquals(plainUrl, nc.getConnectedUrl());
                assertTrue(listener._eventually(2000, listener::getServerRejectedEvents,
                    e -> e.server.equals(opentlsUrl) && e.reason.contains("opentls")), listener.getServerRejectedEvents().toString());
                assertFalse(RecordingDataPort.dialed.contains(opentlsUrl), RecordingDataPort.dialed.toString());
                assertTrue(RecordingDataPort.secured.isEmpty());
            }

            // a context in the options: dialed with that context
            Options withContext = noTlsOptions(new ScratchPool(opentlsUrl), new ListenerForTesting())
                .sslContext(SslTestingHelper.createTestSSLContext()).maxReconnects(0).build();
            try (Connection nc = Nats.connect(withContext)) {
                assertEquals(opentlsUrl, nc.getConnectedUrl());
            }

            // a context that trusts nothing: the handshake fails, so the url did not bring a trust-all context
            ListenerForTesting untrusting = new ListenerForTesting();
            Options withEmptyContext = noTlsOptions(new ScratchPool(opentlsUrl), untrusting)
                .sslContext(SslTestingHelper.createEmptySSLContext()).maxReconnects(0).build();
            assertThrows(IOException.class, () -> Nats.connect(withEmptyContext));
            assertTrue(reported(untrusting, "SSLHandshakeException"), untrusting.getExceptions().toString());

            // TLS a tls:// url turned on: dialed with the default context
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                ScratchPool pool = new ScratchPool("tls://127.0.0.1:" + NatsTestServer.nextPort(), opentlsUrl).listing();
                try (Connection nc = Nats.connect(noTlsOptions(pool, new ListenerForTesting()).maxReconnects(0).build())) {
                    assertEquals(opentlsUrl, nc.getConnectedUrl());
                }
            });
        }
    }

    @Test
    public void testTlsTurnedOnForOneConnectionLeavesTheOptionsAndOtherConnectionsAlone() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(TLS_CONF, false);
             NatsTestServer plain = new NatsTestServer()) {
            NatsUri tlsUri = new NatsUri("tls://localhost:" + ts.getNatsPort());
            NatsUri plainUri = new NatsUri("nats://localhost:" + plain.getNatsPort());
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                RecordingDataPort.reset();
                // the options carry one pool for every connection made from them; this one gives the first connection
                // the tls:// url and the next one the nats:// url
                ScratchPool pool = new ScratchPool();
                AtomicInteger initialized = new AtomicInteger();
                pool.onInitialize = () -> pool.replace(initialized.getAndIncrement() == 0 ? tlsUri : plainUri);
                Options options = noTlsOptions(pool, new ListenerForTesting()).maxReconnects(0).build();
                try (Connection first = Nats.connect(options)) {
                    assertEquals(tlsUri.toString(), first.getConnectedUrl());
                    try (Connection second = Nats.connect(options)) {
                        assertEquals(plainUri.toString(), second.getConnectedUrl(), "the plain server would fail a TLS attempt");
                        roundTrip(second);
                    }
                    assertFalse(options.isTLSRequired());
                    assertNull(options.getSslContext());
                    assertEquals(Collections.singletonList(tlsUri.toString()), RecordingDataPort.secured);
                    assertEquals(2, RecordingDataPort.connects.size(), RecordingDataPort.connects.toString());
                    assertTrue(RecordingDataPort.connects.get(0).contains("\"tls_required\":true"), RecordingDataPort.connects.get(0));
                    assertTrue(RecordingDataPort.connects.get(1).contains("\"tls_required\":false"), RecordingDataPort.connects.get(1));
                }
            });
        }
    }

    /** a connection whose default SSL context cannot be had */
    static class NoDefaultContextConnection extends NatsConnection {
        NoDefaultContextConnection(Options options) {
            super(options);
        }

        @Override
        protected SSLContext defaultSslContext() throws NoSuchAlgorithmException {
            throw new NoSuchAlgorithmException("no default SSL context in this test");
        }
    }

    @Test
    public void testWithoutTheDefaultContextNoAttemptGoesOutInPlaintext() throws Exception {
        // the tls:// url turns TLS on, but the default context cannot be had: its attempt fails as a failed lookup
        // does, and so does the attempt of the nats:// server after it, whose plaintext server would let a plaintext
        // client in. Nothing is dialed
        try (PlainServer plain = new PlainServer(Collections.emptyList())) {
            String tlsUrl = "tls://127.0.0.1:" + NatsTestServer.nextPort();
            String plainUrl = "nats://127.0.0.1:" + plain.port();
            ListenerForTesting listener = new ListenerForTesting();
            ScratchPool pool = new ScratchPool(tlsUrl, plainUrl).listing(plainUrl);
            NoDefaultContextConnection nc = new NoDefaultContextConnection(noTlsOptions(pool, listener).maxReconnects(0).build());
            IOException e = assertThrows(IOException.class, () -> nc.connect(false));
            assertTrue(e.getMessage().contains(plainUrl), e.getMessage());
            assertTrue(eventually(2000, () -> listener.getExceptions().size() >= 2), listener.getExceptions().toString());
            for (Exception reported : listener.getExceptions()) {
                assertTrue(String.valueOf(reported.getMessage()).contains("default SSL context cannot be had"), reported.toString());
            }
            Thread.sleep(200);
            assertEquals(0, plain.accepted.get(), "nothing was dialed");
        }
    }

    // a connection that is never connected, to ask it about servers
    private static void withUnconnected(Options.Builder builder, java.util.function.Consumer<NatsConnection> body) {
        NatsConnection nc = new NatsConnection(builder.serverPool(new NatsServerPool()).build());
        try {
            body.accept(nc);
        }
        finally {
            try {
                nc.close();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static NatsUri uri(String url) {
        try {
            return new NatsUri(url);
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException(e);
        }
    }

    @Test
    public void testTheRuleForServersLearnedWithoutTls() throws Exception {
        String skipped = NatsConnection.LEARNED_WITHOUT_TLS;
        // an INFO that arrived without TLS names a host name, two ip addresses, and the host of a configured server
        // on another port
        List<String> entries = Arrays.asList("learned.test:4222", "10.0.0.1:4222", "10.0.0.2:4222", "p.test:5222");
        NatsUri hostName = uri("tls://learned.test:4222");
        NatsUri ipWithoutName = uri("tls://10.0.0.1:4222");
        NatsUri ipWithConfiguredName = uri("nats://10.0.0.1:4222").withTlsHost("p.test");
        NatsUri ipWithLearnedName = uri("nats://10.0.0.2:4222").withTlsHost("learned.test");
        NatsUri configuredHost = uri("tls://p.test:5222");
        NatsUri neverNamed = uri("tls://other.test:4222");

        withUnconnected(new Options.Builder().server("nats://p.test:4222"), nc -> {
            nc.recordDiscovered(entries, false);
            // without TLS nothing is skipped
            for (NatsUri u : Arrays.asList(hostName, ipWithoutName, ipWithConfiguredName, ipWithLearnedName)) {
                assertNull(nc.skipReason(u), u.toString());
            }
            nc.turnTlsOnFor(hostName); // a tls:// url turns TLS on
            assertTrue(nc.isTlsOn());
            assertEquals(skipped, nc.skipReason(hostName));
            assertEquals(skipped, nc.skipReason(ipWithoutName));
            assertNull(nc.skipReason(ipWithConfiguredName), "verified against the name of a configured server");
            assertEquals(skipped, nc.skipReason(ipWithLearnedName), "the name it inherited came without TLS");
            assertNull(nc.skipReason(configuredHost), "the host of a configured server is not remembered");
            assertNull(nc.skipReason(neverNamed));

            // an INFO that arrived over TLS names the host name: it is usable, and so is its name for an ip address
            nc.recordDiscovered(Collections.singletonList("learned.test:4222"), true);
            assertNull(nc.skipReason(hostName));
            assertNull(nc.skipReason(ipWithLearnedName));
            assertEquals(skipped, nc.skipReason(ipWithoutName));
        });

        // the settings that lift the skip; tlsServerName and tlsVerifyDiscoveredByIp ask for TLS themselves
        withUnconnected(new Options.Builder().server("nats://p.test:4222").tlsVerifyHostname(false), nc -> {
            nc.recordDiscovered(entries, false);
            nc.turnTlsOnFor(hostName);
            assertNull(nc.skipReason(hostName));
            assertNull(nc.skipReason(ipWithoutName));
        });
        withUnconnected(new Options.Builder().server("nats://p.test:4222").tlsServerName("p.test"), nc -> {
            assertTrue(nc.isTlsOn());
            nc.recordDiscovered(entries, false);
            assertNull(nc.skipReason(hostName));
            assertNull(nc.skipReason(ipWithoutName));
        });
        withUnconnected(new Options.Builder().server("nats://p.test:4222").tlsVerifyDiscoveredByIp(), nc -> {
            assertTrue(nc.isTlsOn());
            nc.recordDiscovered(entries, false);
            assertEquals(skipped, nc.skipReason(hostName), "it lifts the skip for ip addresses only");
            assertNull(nc.skipReason(ipWithoutName));
            assertNull(nc.skipReason(ipWithLearnedName));
        });
    }

    /** the default pool, with a list that cannot be read; it counts the attempts to read it */
    static class UnreadableListPool extends NatsServerPool {
        final AtomicInteger reads = new AtomicInteger();

        @Override
        public @NonNull List<String> getServerList() {
            reads.incrementAndGet();
            throw new UnsupportedOperationException("this pool has no list");
        }
    }

    @Test
    public void testAPoolWhoseListCannotBeReadConnectsAndClosesAtTheReconnectLimit() throws Exception {
        // without a context the list is read while TLS is off, and a list that cannot be read lists nothing
        NatsTestServer plain = new NatsTestServer();
        try {
            _testUnreadableList(plain, "nats://localhost:" + plain.getNatsPort(), null);
        }
        finally {
            plain.close();
        }
        // with a context in the options the list is never read
        NatsTestServer tls = new NatsTestServer(TLS_CONF, false);
        try {
            _testUnreadableList(tls, "tls://localhost:" + tls.getNatsPort(), SslTestingHelper.createTestSSLContext());
        }
        finally {
            tls.close();
        }
    }

    private static void _testUnreadableList(NatsTestServer server, String url, SSLContext context) throws Exception {
        UnreadableListPool pool = new UnreadableListPool();
        ListenerForTesting listener = new ListenerForTesting();
        Options.Builder builder = new Options.Builder()
            .server(url)
            .serverPool(pool)
            .connectionListener(listener)
            .errorListener(listener)
            .maxReconnects(3)
            .reconnectWait(Duration.ofMillis(50))
            .connectionTimeout(Duration.ofSeconds(2));
        if (context != null) {
            builder.sslContext(context);
        }
        Connection nc = Nats.connect(builder.build());
        try {
            assertEquals(url, nc.getConnectedUrl());
            listener.prepForStatusChange(Events.CLOSED);
            server.close();
            assertTrue(listener.waitForStatusChange(20, TimeUnit.SECONDS), "closed at the reconnect limit: " + nc.getStatus());
            assertEquals(Connection.Status.CLOSED, nc.getStatus());
            if (context == null) {
                assertTrue(pool.reads.get() > 0, "read while TLS is off");
            }
            else {
                assertEquals(0, pool.reads.get(), "never read with a context in the options");
            }
        }
        finally {
            nc.close();
        }
    }

    @Test
    public void testAServerOneConnectionLearnedWithoutTlsIsSkippedByAnotherOfTheSamePool() throws Exception {
        // Connection A, without TLS, learns learned.test from a plaintext INFO, and the pool, written from scratch,
        // lists it as tls://. Connection B, made from the same options and so with the same pool, uses TLS from its
        // first attempt: the record is the pool's, so B skips learned.test too
        Certificates certificates = new Certificates("learned.test", true);
        try (SniTestServer learned = new SniTestServer(certificates, false, Collections.emptyList(), true);
             SniTestServer other = new SniTestServer(certificates, false, Collections.emptyList(), true)) {
            String learnedEntry = "learned.test:" + learned.port();
            String learnedUrl = "tls://" + learnedEntry;
            String otherUrl = "tls://127.0.0.1:" + other.port(); // verified against its address
            PlainServer plain = new PlainServer(Collections.singletonList(learnedEntry));
            try {
                String plainUrl = "nats://plain.test:" + plain.port();
                withDefaultContext(certificates.clientContext(), () -> {
                    ListenerForTesting listener = new ListenerForTesting();
                    ScratchPool pool = new ScratchPool(plainUrl).resolving("plain.test", "learned.test");
                    pool.discoveredScheme = "tls";
                    Options options = noTlsOptions(pool, listener).server(plainUrl).maxReconnects(0).build();
                    try (Connection a = Nats.connect(options)) {
                        assertEquals(plainUrl, a.getConnectedUrl());
                        assertTrue(eventually(5000, () -> pool.getServerList().contains(learnedUrl)), pool.getServerList().toString());
                        pool.servers.add(new NatsUri(otherUrl));
                        // the pool hands B the servers after the one A took: learned.test, then the other server
                        try (Connection b = Nats.connect(options)) {
                            assertEquals(otherUrl, b.getConnectedUrl());
                            assertEquals(0, learned.accepted.get(), "the learned server was not dialed");
                            assertTrue(listener._eventually(2000, listener::getDiscoveredServerSkippedEvents,
                                e -> e.entry.equals(learnedEntry) && e.reason.contains("without TLS")),
                                listener.getDiscoveredServerSkippedEvents().toString());
                        }
                    }
                });
            }
            finally {
                plain.close();
            }
        }
    }

    /** a data port written from scratch, not from SocketDataPort: a plain socket, and an upgrade that secures nothing */
    public static class PlainOnlyDataPort implements DataPort {
        private Socket socket;
        private InputStream in;
        private OutputStream out;

        @Override
        public void connect(@NonNull String serverURI, @NonNull NatsConnection conn, long timeoutNanos) throws IOException {
            try {
                NatsUri uri = new NatsUri(serverURI);
                socket = new Socket();
                socket.connect(new InetSocketAddress(uri.getHost(), uri.getPort()), (int) (timeoutNanos / 1_000_000));
                in = socket.getInputStream();
                out = socket.getOutputStream();
            }
            catch (URISyntaxException e) {
                throw new IOException(e);
            }
        }

        @Override
        public void upgradeToSecure() {
            // secures nothing
        }

        @Override
        public int read(byte[] dst, int off, int len) throws IOException {
            return in.read(dst, off, len);
        }

        @Override
        public void write(byte[] src, int toWrite) throws IOException {
            out.write(src, 0, toWrite);
        }

        @Override
        public void shutdownInput() throws IOException {
            socket.shutdownInput();
        }

        @Override
        public void close() throws IOException {
            if (socket != null) {
                socket.close();
            }
        }

        @Override
        public void flush() throws IOException {
            out.flush();
        }
    }

    @Test
    public void testACustomDataPortThatCannotBeGivenTheContextFailsBeforeAnythingIsSent() throws Exception {
        // the server offers TLS without requiring it; a port that secures nothing would let CONNECT out in plaintext
        try (PlainServer plain = new PlainServer(Collections.emptyList(), ",\"tls_available\":true")) {
            withDefaultContext(SslTestingHelper.createTestSSLContext(), () -> {
                ListenerForTesting listener = new ListenerForTesting();
                ScratchPool pool = new ScratchPool("tls://127.0.0.1:" + plain.port());
                Options options = noTlsOptions(pool, listener)
                    .dataPortType(PlainOnlyDataPort.class.getName())
                    .userInfo("user", "secret")
                    .maxReconnects(0)
                    .build();
                assertThrows(IOException.class, () -> Nats.connect(options));
                assertTrue(reported(listener, "is not a SocketDataPort", "set an SSLContext in the options"), listener.getExceptions().toString());
                Thread.sleep(200);
                assertEquals(0, plain.accepted.get(), "nothing was dialed");
                assertFalse(plain.received.toString().contains("secret"), plain.received.toString());
            });
        }
    }

    /** the default pool, equal to another with the same list, so its equals and hashCode change as its list does */
    static class ValuePool extends TestNamesPool {
        @Override
        public boolean equals(Object o) {
            return o instanceof ValuePool && getServerList().equals(((ValuePool) o).getServerList());
        }

        @Override
        public int hashCode() {
            return getServerList().hashCode();
        }
    }

    @Test
    public void testThePoolRecordIsFoundByIdentityWhenThePoolsHashFollowsItsList() throws Exception {
        // A connects without TLS and learns evil.test from a plaintext INFO, which changes the pool's list and so its
        // hashCode. B, made later from the same options, uses TLS from its first attempt, since the pool now lists a
        // tls:// url. It must find the record A filled, and skip evil.test
        Certificates certificates = new Certificates("evil.test", true);
        try (SniTestServer evil = new SniTestServer(certificates, false, Collections.emptyList(), true);
             SniTestServer other = new SniTestServer(certificates, false, Collections.emptyList(), true)) {
            String evilEntry = "evil.test:" + evil.port();
            String otherUrl = "tls://127.0.0.1:" + other.port(); // verified against its address
            PlainServer plain = new PlainServer(Collections.singletonList(evilEntry));
            try {
                String plainUrl = "nats://plain.test:" + plain.port();
                withDefaultContext(certificates.clientContext(), () -> {
                    ListenerForTesting listener = new ListenerForTesting();
                    ValuePool pool = new ValuePool();
                    Options options = noTlsOptions(pool, listener).server(plainUrl).noRandomize().maxReconnects(0).build();
                    try (Connection a = Nats.connect(options)) {
                        assertEquals(plainUrl, a.getConnectedUrl());
                        int hashBefore = pool.hashCode();
                        assertTrue(eventually(5000, () -> pool.getServerList().contains("nats://" + evilEntry)), pool.getServerList().toString());
                        pool.add(otherUrl);
                        assertNotEquals(hashBefore, pool.hashCode());
                        try (Connection b = Nats.connect(options)) {
                            assertEquals(otherUrl, b.getConnectedUrl());
                            assertEquals(0, evil.accepted.get(), "evil.test was not dialed");
                            assertTrue(listener._eventually(2000, listener::getDiscoveredServerSkippedEvents,
                                e -> e.entry.equals(evilEntry) && e.reason.contains("without TLS")),
                                listener.getDiscoveredServerSkippedEvents().toString());
                        }
                    }
                });
            }
            finally {
                plain.close();
            }
        }
    }

    @Test
    public void testAServerLearnedOverTlsIsNotTakenAwayByALaterReportWithoutTls() throws Exception {
        // One pool, two connections. X uses TLS and learns h.test from an INFO over TLS. Y, without TLS, later gets a
        // plaintext INFO naming h.test too. The first report decides: X still dials h.test, and nothing is skipped
        Certificates certificates = new Certificates("h.test", true);
        try (SniTestServer h = new SniTestServer(certificates, false, Collections.emptyList(), true)) {
            String hEntry = "h.test:" + h.port();
            String hUrl = "tls://" + hEntry;
            try (SniTestServer seed = new SniTestServer(certificates, false, Collections.singletonList(hEntry), true)) {
                PlainServer plain = new PlainServer(Collections.singletonList(hEntry));
                try {
                    String seedUrl = "tls://127.0.0.1:" + seed.port(); // verified against its address
                    String plainUrl = "nats://p.test:" + plain.port();
                    // the pool hands X the seed, Y the plaintext server, then h.test once X has learned it; its list
                    // holds nothing, so Y stays without TLS
                    ScratchPool pool = new ScratchPool(seedUrl, plainUrl).resolving("h.test", "p.test").listing();
                    pool.discoveredScheme = "tls";
                    ListenerForTesting xListener = new ListenerForTesting();
                    Options xOptions = noTlsOptions(pool, xListener).server(seedUrl)
                        .sslContext(certificates.clientContext()).maxReconnects(-1).build();
                    Options yOptions = noTlsOptions(pool, new ListenerForTesting()).server(plainUrl).maxReconnects(0).build();
                    try (Connection x = Nats.connect(xOptions)) {
                        assertEquals(seedUrl, x.getConnectedUrl());
                        assertTrue(eventually(5000, () -> pool.servers.contains(uri(hUrl))), pool.servers.toString());
                        try (Connection y = Nats.connect(yOptions)) {
                            assertEquals(plainUrl, y.getConnectedUrl());
                            assertTrue(eventually(5000, () -> plain.received.toString().contains("PING")));
                            Thread.sleep(200); // the plaintext INFO was handled before the connect returned
                            x.forceReconnect(); // the pool hands h.test out next
                            assertEquals(hUrl, x.getConnectedUrl());
                            assertEquals("h.test", h.requestedName.get(2, TimeUnit.SECONDS));
                            assertTrue(xListener.getDiscoveredServerSkippedEvents().isEmpty(),
                                xListener.getDiscoveredServerSkippedEvents().toString());
                        }
                    }
                }
                finally {
                    plain.close();
                }
            }
        }
    }
}
