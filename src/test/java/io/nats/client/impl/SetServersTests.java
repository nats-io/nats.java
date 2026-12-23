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
import io.nats.client.impl.ServerPoolTlsTests.RecordingDataPort;
import io.nats.client.impl.ServerPoolTlsTests.ScratchPool;
import io.nats.client.support.NatsUri;
import io.nats.client.support.ssl.SslTestingHelper;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Connection.setServers replaces the servers of a live connection: the whole list, discovered servers included, from
 * the next attempt, without reconnecting and without cutting a wait short. A tls:// or wss:// url in the list turns TLS
 * on for good, and an attempt reads TLS when it dials, so one taken before the call that dials after it uses TLS.
 * Every check runs before anything changes.
 * <p>Some tests set the JVM's default SSL context to one that trusts the test servers, and restore it.</p>
 */
@Isolated // the JVM's default SSL context is set for the time of a test, and the recording data port is shared
public class SetServersTests {
    private static final String TLS_CONF = "src/test/resources/tls.conf";

    interface Body {
        void run() throws Exception;
    }

    private static void withDefaultContext(Body body) throws Exception {
        SSLContext original = SSLContext.getDefault();
        SSLContext.setDefault(SslTestingHelper.createTestSSLContext());
        try {
            body.run();
        }
        finally {
            SSLContext.setDefault(original);
        }
    }

    private static Options.Builder options(ListenerForTesting listener, String... servers) {
        return new Options.Builder()
            .servers(servers)
            .noRandomize()
            .connectionListener(listener)
            .errorListener(listener)
            .connectionTimeout(Duration.ofSeconds(2))
            .reconnectWait(Duration.ofMillis(50))
            .dataPortType(RecordingDataPort.class.getName());
    }

    private static String tlsUrl(NatsTestServer ts) {
        return "tls://localhost:" + ts.getNatsPort();
    }

    // a message published on the subject reaches the subscription made before the swap
    private static void assertSubscriptionWorks(Connection nc, Subscription sub) throws Exception {
        nc.publish(sub.getSubject(), new byte[]{1});
        nc.flush(Duration.ofSeconds(2));
        assertNotNull(sub.nextMessage(Duration.ofSeconds(2)), "the subscription works on " + nc.getConnectedUrl());
    }

    private static boolean eventually(long millis, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + millis;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                return false;
            }
            Thread.sleep(20);
        }
        return true;
    }

    // true when one reported exception has the needle somewhere in its cause chain
    private static boolean reported(ListenerForTesting listener, String needle) {
        for (Exception e : new ArrayList<>(listener.getExceptions())) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (String.valueOf(t.getMessage()).contains(needle)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static List<String> since(List<String> recorded, int at) {
        List<String> copy = new ArrayList<>(recorded);
        return copy.subList(Math.min(at, copy.size()), copy.size());
    }

    private static NatsServerPool ownPool(Connection nc) {
        return (NatsServerPool) ((NatsConnection) nc).serverPool;
    }

    private static ServerPoolEntry entry(NatsServerPool pool, String url) throws Exception {
        NatsUri nuri = new NatsUri(url);
        pool.listLock.lock();
        try {
            for (ServerPoolEntry entry : pool.entryList) {
                if (entry.nuri.equals(nuri)) {
                    return entry;
                }
            }
        }
        finally {
            pool.listLock.unlock();
        }
        fail(url + " is not in the pool: " + pool.getServerList());
        return null;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // swaps
    // ---------------------------------------------------------------------------------------------------------------

    @Test
    public void testASwapAloneKeepsTheConnection() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, s1.getURI()).build())) {
                Subscription sub = nc.subscribe("set.servers.alone");
                nc.setServers(Collections.singletonList(s2.getURI()));
                assertEquals(Collections.singletonList(s2.getURI()), new ArrayList<>(nc.getServers()));
                Thread.sleep(500);
                assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                assertEquals(s1.getURI(), nc.getConnectedUrl(), "still on the server the new list leaves out");
                assertEquals(0, listener.getEventCount(Events.DISCONNECTED));
                assertSubscriptionWorks(nc, sub);
            }
        }
    }

    @Test
    public void testSwapThenForceReconnect() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, s1.getURI()).build())) {
                Subscription sub = nc.subscribe("set.servers.force");
                nc.setServers(Collections.singletonList(s2.getURI()));
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                nc.forceReconnect();
                assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                assertSubscriptionWorks(nc, sub);
            }
        }
    }

    @Test
    public void testSwapThenTheServerIsLost() throws Exception {
        try (NatsTestServer s2 = new NatsTestServer()) {
            NatsTestServer s1 = new NatsTestServer();
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI()).maxReconnects(-1).build());
            try {
                Subscription sub = nc.subscribe("set.servers.lost");
                nc.setServers(Collections.singletonList(s2.getURI()));
                listener.prepForStatusChange(Events.RECONNECTED);
                s1.close();
                assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + nc.getStatus());
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                assertSubscriptionWorks(nc, sub);
            }
            finally {
                nc.close();
                s1.close();
            }
        }
    }

    @Test
    public void testSwapWhileReconnecting() throws Exception {
        try (NatsTestServer s2 = new NatsTestServer()) {
            NatsTestServer s1 = new NatsTestServer();
            ListenerForTesting listener = new ListenerForTesting();
            Options options = options(listener, s1.getURI()).maxReconnects(-1)
                .reconnectWait(Duration.ofMillis(100)).build();
            Connection nc = Nats.connect(options);
            try {
                Subscription sub = nc.subscribe("set.servers.reconnecting");
                listener.prepForStatusChange(Events.DISCONNECTED);
                s1.close();
                assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS), "disconnected");
                Thread.sleep(400); // a few failed attempts and waits on the lost server
                Connection.Status status = nc.getStatus();
                assertTrue(status == Connection.Status.RECONNECTING || status == Connection.Status.DISCONNECTED,
                    "reconnecting: " + status);
                listener.prepForStatusChange(Events.RECONNECTED);
                nc.setServers(Collections.singletonList(s2.getURI()));
                assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + nc.getStatus());
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                assertSubscriptionWorks(nc, sub);
            }
            finally {
                nc.close();
                s1.close();
            }
        }
    }

    @Test
    public void testATlsUrlTurnsTlsOnForGood() throws Exception {
        try (NatsTestServer plain = new NatsTestServer();
             NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            withDefaultContext(() -> {
                RecordingDataPort.reset();
                ListenerForTesting listener = new ListenerForTesting();
                try (Connection nc = Nats.connect(options(listener, plain.getURI()).build())) {
                    NatsConnection conn = (NatsConnection) nc;
                    Subscription sub = nc.subscribe("set.servers.tls");
                    assertFalse(conn.isTlsOn());
                    nc.setServers(Collections.singletonList(tlsUrl(ts)));
                    assertTrue(conn.isTlsOn(), "the tls:// url turned TLS on with the call");
                    assertEquals(plain.getURI(), nc.getConnectedUrl(), "no reconnect");
                    assertFalse(nc.getOptions().isTLSRequired(), "the options are not changed");

                    nc.forceReconnect();
                    assertEquals(tlsUrl(ts), nc.getConnectedUrl());
                    assertEquals(Collections.singletonList(tlsUrl(ts)), RecordingDataPort.secured);
                    assertSubscriptionWorks(nc, sub);

                    // a later list without a tls:// url does not turn TLS off: the TLS server, named by a nats:// url,
                    // is reached over TLS
                    String natsUrl = "nats://localhost:" + ts.getNatsPort();
                    nc.setServers(Collections.singletonList(natsUrl));
                    assertTrue(conn.isTlsOn());
                    nc.forceReconnect();
                    assertEquals(natsUrl, nc.getConnectedUrl());
                    assertEquals(Arrays.asList(tlsUrl(ts), natsUrl), RecordingDataPort.secured);
                    assertSubscriptionWorks(nc, sub);
                    for (String connect : RecordingDataPort.connects.subList(1, RecordingDataPort.connects.size())) {
                        assertTrue(connect.contains("\"tls_required\":true"), connect);
                    }

                    // and a ws:// url is refused now
                    List<String> servers = new ArrayList<>(nc.getServers());
                    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> nc.setServers(Collections.singletonList("ws://localhost:8080")));
                    assertTrue(e.getMessage().contains("wss://"), e.getMessage());
                    assertEquals(servers, new ArrayList<>(nc.getServers()));
                }
            });
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // discovered servers
    // ---------------------------------------------------------------------------------------------------------------

    /**
     * A plaintext server that speaks just enough of the protocol for a client to stay connected: an INFO with the
     * connect_urls given, PONG for every PING, and on demand a new INFO pushed to every client.
     */
    static class InfoServer implements AutoCloseable {
        private final ServerSocket listener;
        private final ExecutorService executor = Executors.newCachedThreadPool();
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private volatile List<String> connectUrls;

        InfoServer(List<String> connectUrls) throws IOException {
            this.connectUrls = connectUrls;
            listener = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
            executor.submit(this::acceptLoop);
        }

        int port() {
            return listener.getLocalPort();
        }

        private byte[] info() {
            List<String> urls = connectUrls;
            String list = urls.isEmpty() ? "" : "\"" + String.join("\",\"", urls) + "\"";
            return ("INFO {\"server_id\":\"info\",\"version\":\"2.12.0\",\"proto\":1,\"max_payload\":1048576"
                + ",\"connect_urls\":[" + list + "]}\r\n").getBytes(StandardCharsets.UTF_8);
        }

        void pushInfo(List<String> urls) throws IOException {
            connectUrls = urls;
            for (Socket socket : sockets) {
                write(socket, info());
            }
        }

        private static void write(Socket socket, byte[] bytes) throws IOException {
            synchronized (socket) {
                OutputStream out = socket.getOutputStream();
                out.write(bytes);
                out.flush();
            }
        }

        private void acceptLoop() {
            try {
                while (!listener.isClosed()) {
                    Socket socket = listener.accept();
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
                write(socket, info());
                InputStream in = socket.getInputStream();
                byte[] buf = new byte[4096];
                int n;
                while ((n = in.read(buf)) > 0) {
                    String chunk = new String(buf, 0, n, StandardCharsets.ISO_8859_1);
                    for (int at = chunk.indexOf("PING\r\n"); at != -1; at = chunk.indexOf("PING\r\n", at + 1)) {
                        write(socket, "PONG\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                }
            }
            catch (IOException ignore) {
                // the client went away
            }
            finally {
                sockets.remove(socket);
            }
        }

        @Override
        public void close() throws Exception {
            listener.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testADiscoveredServerGivenExplicitlySurvivesAnInfoThatLeavesItOut() throws Exception {
        // nothing listens on these ports: the servers are only listed
        String a = "127.0.0.1:" + NatsTestServer.nextPort();
        String b = "127.0.0.1:" + NatsTestServer.nextPort();
        try (InfoServer server = new InfoServer(Arrays.asList(a, b))) {
            String m = "nats://127.0.0.1:" + server.port();
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, m).build())) {
                assertTrue(eventually(5000, () -> nc.getServers().containsAll(
                    Arrays.asList("nats://" + a, "nats://" + b))), nc.getServers().toString());

                // the same list given again replaces the servers like any other: the discovered ones are dropped, and
                // the next INFO adds them back
                nc.setServers(Collections.singletonList(m));
                assertEquals(Collections.singletonList(m), new ArrayList<>(nc.getServers()));
                server.pushInfo(Arrays.asList(a, b));
                assertTrue(eventually(5000, () -> nc.getServers().containsAll(
                    Arrays.asList("nats://" + a, "nats://" + b))), nc.getServers().toString());

                // without setServers, an INFO that leaves a discovered server out removes it
                server.pushInfo(Collections.singletonList(b));
                assertTrue(eventually(5000, () -> !nc.getServers().contains("nats://" + a)),
                    nc.getServers().toString());

                // given explicitly, the discovered server b is a configured one, and the list is replaced whole
                nc.setServers(Arrays.asList(m, "nats://" + b));
                assertEquals(Arrays.asList("nats://" + b, m), new ArrayList<>(nc.getServers()),
                    "the given servers only, the last connected last");

                // an INFO that leaves b out does not remove it, and adds its own servers again
                server.pushInfo(Collections.singletonList(a));
                assertTrue(eventually(5000, () -> nc.getServers().contains("nats://" + a)), nc.getServers().toString());
                assertTrue(nc.getServers().contains("nats://" + b), nc.getServers().toString());
                assertEquals(3, nc.getServers().size(), nc.getServers().toString());
            }
        }
    }

    @Test
    public void testAServerGivenIsNotSkippedAsLearnedWithoutTls() throws Exception {
        // Once TLS is on, a host learned from an INFO without TLS is skipped, since its name came without TLS. Given
        // through setServers, the name comes from the application, as a server of the options does: it is dialed and
        // verified against its own host, and so is an ip address that inherits that name. A connection that is never
        // connected is asked
        NatsConnection nc = new NatsConnection(new Options.Builder().server("nats://configured.test:4222").build());
        try {
            nc.recordDiscovered(Arrays.asList("learned.test:4222", "10.0.0.1:4222"), false);
            NatsUri learned = new NatsUri("tls://learned.test:4222");
            NatsUri ipNamedLearned = new NatsUri("tls://10.0.0.1:4222").withTlsHost("learned.test");
            nc.setServers(Collections.singletonList("tls://other.test:4222")); // turns TLS on
            assertTrue(nc.isTlsOn());
            assertEquals(NatsConnection.LEARNED_WITHOUT_TLS, nc.skipReason(learned));
            assertEquals(NatsConnection.LEARNED_WITHOUT_TLS, nc.skipReason(ipNamedLearned));

            nc.setServers(Collections.singletonList(learned.toString()));
            assertNull(nc.skipReason(learned), "given by the application");
            assertNull(nc.skipReason(ipNamedLearned), "the name it inherited was given by the application");

            // replaced by a list that leaves it out, the host is no longer the application's: when an INFO without TLS
            // names it again, it is skipped again
            nc.setServers(Collections.singletonList("tls://other.test:4222"));
            nc.recordDiscovered(Collections.singletonList("learned.test:4222"), false);
            assertEquals(NatsConnection.LEARNED_WITHOUT_TLS, nc.skipReason(learned), "no longer given");
            assertEquals(NatsConnection.LEARNED_WITHOUT_TLS, nc.skipReason(ipNamedLearned), "no longer given");
            // the hosts of the options stay trusted
            nc.recordDiscovered(Collections.singletonList("configured.test:4222"), false);
            assertNull(nc.skipReason(new NatsUri("tls://configured.test:4222")));
        }
        finally {
            nc.close();
        }
    }

    @Test
    public void testAHostIsNoLongerTrustedOnceTheListGivenLeavesItOut() throws Exception {
        // A and B are given, and B is dropped at its attempt limit. A alone is then given, which the pool holds
        // already: B's host is no longer one the application gave, so when an INFO without TLS names it, it is
        // skipped. A connection that is never connected is asked
        NatsConnection nc = new NatsConnection(new Options.Builder().server("nats://configured.test:4222")
            .maxReconnects(0).build());
        try {
            NatsUri a = new NatsUri("tls://a.test:4222");
            NatsUri b = new NatsUri("tls://b.test:4222");
            nc.setServers(Arrays.asList(a.toString(), b.toString())); // turns TLS on
            ownPool(nc).connectFailed(b); // one attempt is the limit: B leaves the list
            assertEquals(Collections.singletonList(a.toString()), new ArrayList<>(nc.getServers()));
            nc.recordDiscovered(Collections.singletonList("b.test:4222"), false);
            assertNull(nc.skipReason(b), "given by the application");

            nc.setServers(Collections.singletonList(a.toString()));
            assertEquals(Collections.singletonList(a.toString()), new ArrayList<>(nc.getServers()));
            assertEquals(NatsConnection.LEARNED_WITHOUT_TLS, nc.skipReason(b), "no longer given");
        }
        finally {
            nc.close();
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // errors
    // ---------------------------------------------------------------------------------------------------------------

    // the call is refused with the exception given, and neither the servers nor the TLS state changed
    private static <T extends Throwable> T assertRefused(Connection nc, Class<T> type, Collection<String> servers) {
        List<String> before = new ArrayList<>(nc.getServers());
        boolean tlsOn = ((NatsConnection) nc).isTlsOn();
        T e = assertThrows(type, () -> nc.setServers(servers));
        assertEquals(before, new ArrayList<>(nc.getServers()), "the servers did not change");
        assertEquals(tlsOn, ((NatsConnection) nc).isTlsOn(), "the TLS state did not change");
        return e;
    }

    @Test
    public void testARefusedCallChangesNothing() throws Exception {
        try (NatsTestServer ts = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            NatsConnection nc = (NatsConnection) Nats.connect(options(listener, ts.getURI()).build());
            try {
                assertFalse(nc.isTlsOn());

                // null, or nothing left once null and blank entries are skipped
                assertRefused(nc, IllegalArgumentException.class, null);
                assertRefused(nc, IllegalArgumentException.class, Collections.emptyList());
                assertRefused(nc, IllegalArgumentException.class, Arrays.asList(null, "", "   "));

                // a url that does not parse, named with its credentials hidden, in the message and in the cause, also
                // when it leaves its scheme out, and when its password holds a character that ends an authority: the
                // url, its password and what is hidden in its place
                String[][] unparsable = {
                    {"foo://user:secret@localhost:4222", "secret", "user:***@"},
                    {"nats://user:secret@bad host:4222", "secret", "user:***@"},
                    {"user:secret@bad host:4222", "secret", "user:***@"},
                    {"nats://user:abc/def@host:4222", "abc/def", "user:***@host:4222"},
                    {"nats://user:pa#ss@host:4222", "pa#ss", "user:***@host:4222"},
                    {"nats://user:pa?ss@host:4222", "pa?ss", "user:***@host:4222"},
                    {"nats://user:p@ss@host:4222", "p@ss", "user:***@host:4222"},
                    {"nats://to?ken@bad host:4222", "to?ken", "nats://***@bad host:4222"},
                };
                for (String[] bad : unparsable) {
                    IllegalArgumentException e = assertRefused(nc, IllegalArgumentException.class,
                        Arrays.asList(ts.getURI(), bad[0]));
                    assertTrue(e.getMessage().contains(bad[2]), e.getMessage());
                    assertFalse(e.getMessage().contains(bad[1]), e.getMessage());
                    assertNotNull(e.getCause(), bad[0]);
                    assertTrue(String.valueOf(e.getCause().getMessage()).contains(bad[2]), e.getCause().getMessage());
                    assertFalse(String.valueOf(e.getCause().getMessage()).contains(bad[1]), e.getCause().getMessage());
                }

                // ws:// next to a tls:// or wss:// url, which would turn TLS on: TLS stays off
                for (String secure : Arrays.asList("tls://localhost:4443", "wss://localhost:4443")) {
                    IllegalArgumentException e = assertRefused(nc, IllegalArgumentException.class,
                        Arrays.asList(secure, "ws://user:secret@localhost:8080"));
                    assertTrue(e.getMessage().contains("ws://user:***@localhost:8080"), e.getMessage());
                    assertTrue(e.getMessage().contains("wss://"), e.getMessage());
                    assertFalse(e.getMessage().contains("secret"), e.getMessage());
                }

                // opentls:// while the connection has no SSL context
                IllegalArgumentException e = assertRefused(nc, IllegalArgumentException.class,
                    Arrays.asList(ts.getURI(), "opentls://localhost:4443"));
                assertTrue(e.getMessage().contains("opentls://localhost:4443"), e.getMessage());

                // closing, then closed
                nc.closing = true;
                IllegalStateException closed = assertRefused(nc, IllegalStateException.class,
                    Collections.singletonList(ts.getURI()));
                assertEquals("Connection is Closed", closed.getMessage());
                nc.closing = false;
                nc.close();
                closed = assertRefused(nc, IllegalStateException.class, Collections.singletonList(ts.getURI()));
                assertEquals("Connection is Closed", closed.getMessage());
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testAWsUrlIsRefusedWhileTheConnectionUsesTls() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            ListenerForTesting listener = new ListenerForTesting();
            Options options = options(listener, tlsUrl(ts)).sslContext(SslTestingHelper.createTestSSLContext()).build();
            try (Connection nc = Nats.connect(options)) {
                assertTrue(((NatsConnection) nc).isTlsOn());
                IllegalArgumentException e = assertRefused(nc, IllegalArgumentException.class,
                    Arrays.asList(tlsUrl(ts), "ws://user:secret@localhost:8080"));
                assertTrue(e.getMessage().contains("ws://user:***@localhost:8080"), e.getMessage());
                assertTrue(e.getMessage().contains("the connection uses TLS"), e.getMessage());
                assertTrue(e.getMessage().contains("wss://"), e.getMessage());

                // with a context on the connection, opentls:// is accepted; an attempt to it would use that context
                nc.setServers(Collections.singletonList("opentls://localhost:" + ts.getNatsPort()));
                assertEquals(Collections.singletonList("opentls://localhost:" + ts.getNatsPort()),
                    new ArrayList<>(nc.getServers()));
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // a pool set in the options
    // ---------------------------------------------------------------------------------------------------------------

    /** the default pool with one method overridden: it records the servers the connection connected to */
    static class RecordingPool extends NatsServerPool {
        final List<String> connected = new CopyOnWriteArrayList<>();

        @Override
        public void connectSucceeded(@NonNull NatsUri nuri) {
            connected.add(nuri.toString());
            super.connectSucceeded(nuri);
        }
    }

    /** a pool written from scratch that implements replaceServers, and records the servers it is given */
    static class ReplaceableScratchPool extends ScratchPool {
        final List<List<NatsUri>> given = new CopyOnWriteArrayList<>();

        ReplaceableScratchPool(String... urls) throws URISyntaxException {
            super(urls);
        }

        @Override
        public void replaceServers(@NonNull List<@NonNull NatsUri> servers) {
            given.add(new ArrayList<>(servers));
            replace(servers.toArray(new NatsUri[0]));
        }
    }

    /** a pool whose replaceServers throws */
    static class ThrowingPool extends NatsServerPool {
        final RuntimeException failure = new IllegalArgumentException("not these servers");

        @Override
        public void replaceServers(@NonNull List<@NonNull NatsUri> servers) {
            throw failure;
        }
    }

    @Test
    public void testANatsServerPoolSetInTheOptions() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            // by the builder, by the properties' pool class, and a subclass
            Properties props = new Properties();
            props.setProperty(Options.PROP_SERVERS_POOL_IMPLEMENTATION_CLASS_PREFERRED, NatsServerPool.class.getName());
            RecordingPool subclass = new RecordingPool();
            List<Options> allOptions = Arrays.asList(
                options(new ListenerForTesting(), s1.getURI()).serverPool(new NatsServerPool()).build(),
                new Options.Builder(props).server(s1.getURI()).build(),
                options(new ListenerForTesting(), s1.getURI()).serverPool(subclass).build());

            for (Options options : allOptions) {
                try (Connection nc = Nats.connect(options)) {
                    assertNotNull(options.getServerPool());
                    Subscription sub = nc.subscribe("set.servers.options.pool");
                    nc.setServers(Collections.singletonList(s2.getURI()));
                    assertEquals(Collections.singletonList(s2.getURI()), new ArrayList<>(nc.getServers()));
                    assertEquals(Collections.singletonList(s2.getURI()), options.getServerPool().getServerList());
                    assertEquals(s1.getURI(), nc.getConnectedUrl(), "no reconnect");
                    nc.forceReconnect();
                    assertEquals(s2.getURI(), nc.getConnectedUrl());
                    assertSubscriptionWorks(nc, sub);
                }
            }
            assertEquals(Arrays.asList(s1.getURI(), s2.getURI()), subclass.connected, "the subclass stays in use");
        }
    }

    @Test
    public void testAPoolWrittenFromScratchThatReplacesItsServers() throws Exception {
        try (NatsTestServer plain = new NatsTestServer();
             NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            withDefaultContext(() -> {
                ReplaceableScratchPool pool = new ReplaceableScratchPool(plain.getURI());
                Options options = options(new ListenerForTesting(), plain.getURI()).serverPool(pool).build();
                try (Connection nc = Nats.connect(options)) {
                    NatsConnection conn = (NatsConnection) nc;
                    Subscription sub = nc.subscribe("set.servers.scratch.pool");
                    assertFalse(conn.isTlsOn());
                    // the pool gets the servers parsed, each url once, without the blank entries
                    String other = "nats://localhost:" + ts.getNatsPort();
                    nc.setServers(Arrays.asList(" " + tlsUrl(ts) + " ", null, "", other, tlsUrl(ts)));
                    assertEquals(Collections.singletonList(Arrays.asList(new NatsUri(tlsUrl(ts)), new NatsUri(other))),
                        pool.given);
                    assertEquals(Arrays.asList(tlsUrl(ts), other), new ArrayList<>(nc.getServers()));
                    assertTrue(conn.isTlsOn(), "the tls:// url turned TLS on with the call");

                    nc.forceReconnect();
                    assertEquals(tlsUrl(ts), nc.getConnectedUrl());
                    assertSubscriptionWorks(nc, sub);
                }
            });
        }
    }

    @Test
    public void testAPoolThatDoesNotReplaceItsServersLeavesTheConnectionAsItWas() throws Exception {
        // One pool does not implement replaceServers, the other throws from it. The list given would turn TLS on and
        // make learned.test a trusted host. A connection that is never connected is asked
        String configured = "nats://configured.test:4222";
        NatsUri learned = new NatsUri("tls://learned.test:4222");
        ScratchPool without = new ScratchPool(configured);
        ThrowingPool throwing = new ThrowingPool();
        for (ServerPool pool : Arrays.asList(without, throwing)) {
            NatsConnection nc = new NatsConnection(
                new Options.Builder().server(configured).serverPool(pool).build());
            try {
                nc.recordDiscovered(Collections.singletonList("learned.test:4222"), false);
                assertFalse(nc.isTlsOn());
                RuntimeException e = assertRefused(nc, RuntimeException.class,
                    Collections.singletonList(learned.toString()));
                if (pool == throwing) {
                    assertSame(throwing.failure, e);
                }
                else {
                    assertInstanceOf(UnsupportedOperationException.class, e);
                    assertTrue(e.getMessage().contains(ScratchPool.class.getName()), e.getMessage());
                    assertTrue(e.getMessage().contains("ServerPool.replaceServers"), e.getMessage());
                }
                nc.turnTlsOnFromPool(new NatsUri("tls://other.test:4222")); // a host is skipped under TLS only
                assertEquals(NatsConnection.LEARNED_WITHOUT_TLS, nc.skipReason(learned), "not a trusted host");
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testConnectionsThatShareAPoolAllGetTheNewServers() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            Options options = options(new ListenerForTesting(), s1.getURI()).serverPool(new NatsServerPool()).build();
            try (Connection nc1 = Nats.connect(options);
                 Connection nc2 = Nats.connect(options)) {
                nc1.setServers(Collections.singletonList(s2.getURI()));
                for (Connection nc : Arrays.asList(nc1, nc2)) {
                    assertEquals(Collections.singletonList(s2.getURI()), new ArrayList<>(nc.getServers()));
                    assertEquals(s1.getURI(), nc.getConnectedUrl(), "no reconnect");
                    nc.forceReconnect();
                    assertEquals(s2.getURI(), nc.getConnectedUrl());
                }
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // counts
    // ---------------------------------------------------------------------------------------------------------------

    @Test
    public void testACountIsKeptUnderTheSameUrlOnly() throws Exception {
        try (NatsTestServer ts = new NatsTestServer();
             ReconnectTests.AcceptAndCloseListener failing = new ReconnectTests.AcceptAndCloseListener()) {
            String x = failing.uri().toString(); // nats://localhost:port, whose attempts fail
            int xPort = failing.uri().getPort();
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, x, ts.getURI()).maxReconnects(5).build())) {
                NatsServerPool pool = ownPool(nc);
                assertEquals(ts.getURI(), nc.getConnectedUrl());
                assertEquals(1, entry(pool, x).failedAttempts, "the connect tried x first");

                // a discovered ip address, with the name and the user info of the server that reported it; it starts
                // at the highest count in the list
                String d = "nats://10.0.0.1:4222";
                pool.acceptDiscoveredUrls(Collections.singletonList("10.0.0.1:4222"),
                    new NatsUri("nats://u:p@name.test:4222"));
                assertEquals("name.test", entry(pool, d).nuri.getTlsHost());
                assertEquals("u:p", entry(pool, d).nuri.getInheritedUserInfo());
                assertEquals(1, entry(pool, d).failedAttempts);
                // a count kept for a server that left, and a rejected server
                pool.listLock.lock();
                try {
                    pool.keptCounts.put("gone.test:4222", 3);
                    pool.rejected.add(new NatsUri("ws://rejected.test:4222"));
                }
                finally {
                    pool.listLock.unlock();
                }

                // the same urls, as parsed: x in upper case is the same url
                String xUpper = "NATS://LOCALHOST:" + xPort;
                nc.setServers(Arrays.asList(xUpper, ts.getURI(), d));
                assertEquals(1, entry(pool, x).failedAttempts, "kept under the same url");
                assertEquals(0, entry(pool, ts.getURI()).failedAttempts);
                assertEquals(1, entry(pool, d).failedAttempts, "kept under the same url");
                assertFalse(entry(pool, d).isGossiped, "a configured server");
                assertEquals("10.0.0.1", entry(pool, d).nuri.getTlsHost(), "rebuilt, without the inherited name");
                assertNull(entry(pool, d).nuri.getInheritedUserInfo(), "rebuilt, without the inherited user info");
                assertTrue(pool.keptCounts.isEmpty(), "the counts of servers that left are forgotten");
                assertTrue(pool.rejected.isEmpty(), "the rejected servers are forgotten");

                // the same host and port under other user info is another url: it starts at zero
                String xWithUserInfo = "nats://u:p@localhost:" + xPort;
                nc.setServers(Arrays.asList(xWithUserInfo, ts.getURI()));
                assertEquals(0, entry(pool, xWithUserInfo).failedAttempts, "another url starts at zero");

                // under another host, the same server starts at zero
                String xByIp = "nats://127.0.0.1:" + xPort;
                nc.setServers(Arrays.asList(xByIp, ts.getURI()));
                assertEquals(0, entry(pool, xByIp).failedAttempts, "another url starts at zero");
                assertEquals(Arrays.asList(xByIp, ts.getURI()), new ArrayList<>(nc.getServers()));
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the first connect
    // ---------------------------------------------------------------------------------------------------------------

    /** accepts every connection and holds it open, sending nothing: an attempt to it runs to the connection timeout */
    static class HangListener implements AutoCloseable {
        private final ServerSocket listener;
        private final List<Socket> held = new CopyOnWriteArrayList<>();
        final AtomicInteger accepted = new AtomicInteger();

        HangListener() throws IOException {
            listener = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
            Thread t = new Thread(() -> {
                while (!listener.isClosed()) {
                    try {
                        held.add(listener.accept());
                        accepted.incrementAndGet();
                    }
                    catch (IOException ignore) {
                        // closed, or an accept failed; the loop condition decides
                    }
                }
            }, "hang-" + listener.getLocalPort());
            t.setDaemon(true);
            t.start();
        }

        String url() {
            return "nats://127.0.0.1:" + listener.getLocalPort();
        }

        @Override
        public void close() throws IOException {
            listener.close();
            for (Socket socket : held) {
                socket.close();
            }
        }
    }

    /** runs each task on the thread that hands it over: a listener runs at the point its event happens */
    static class InlineExecutor extends AbstractExecutorService {
        private volatile boolean shutdown;

        @Override
        public void execute(@NonNull Runnable command) {
            command.run();
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public @NonNull List<Runnable> shutdownNow() {
            shutdown = true;
            return Collections.emptyList();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, @NonNull TimeUnit unit) {
            return true;
        }
    }

    // a listener that calls setServers with the servers given on a DISCONNECTED event, while the condition holds
    private static ListenerForTesting replacingOnDisconnected(BooleanSupplier when, List<String> servers,
                                                              AtomicInteger swaps,
                                                              AtomicReference<Throwable> swapFailure) {
        return new ListenerForTesting() {
            @Override
            public void connectionEvent(Connection conn, Events type, Long time, String uriDetails) {
                super.connectionEvent(conn, type, time, uriDetails);
                if (type == Events.DISCONNECTED && conn.getStatus() != Connection.Status.CLOSED
                    && when.getAsBoolean()) {
                    try {
                        conn.setServers(servers);
                        swaps.incrementAndGet();
                    }
                    catch (Throwable t) {
                        swapFailure.compareAndSet(null, t);
                    }
                }
            }
        };
    }

    @Test
    public void testACallFromAListenerDuringTheFirstConnect() throws Exception {
        // A listener replaces the servers when the attempt of h2 fails, on the thread of the connect, since its
        // callbacks run where their events happen. The next server comes from the new list: the connect goes on to
        // the real server, and h3, left out, is never attempted
        try (NatsTestServer ts = new NatsTestServer();
             HangListener h1 = new HangListener();
             HangListener h2 = new HangListener();
             HangListener h3 = new HangListener()) {
            InlineExecutor callbacks = new InlineExecutor();
            AtomicInteger swaps = new AtomicInteger();
            AtomicReference<Throwable> swapFailure = new AtomicReference<>();
            AtomicBoolean once = new AtomicBoolean();
            ListenerForTesting listener = replacingOnDisconnected(
                () -> h2.accepted.get() > 0 && once.compareAndSet(false, true),
                Collections.singletonList(ts.getURI()), swaps, swapFailure);
            Options options = options(listener, h1.url(), h2.url(), h3.url())
                .connectionTimeout(Duration.ofMillis(500))
                .callbackExecutor(callbacks)
                .build();
            try (Connection nc = Nats.connect(options)) {
                assertNull(swapFailure.get());
                assertEquals(1, swaps.get());
                assertEquals(ts.getURI(), nc.getConnectedUrl());
                assertEquals(Collections.singletonList(ts.getURI()), new ArrayList<>(nc.getServers()));
                assertEquals(1, h1.accepted.get());
                assertEquals(1, h2.accepted.get());
                assertEquals(0, h3.accepted.get(), "the server the new list leaves out is not attempted");
            }
            finally {
                callbacks.shutdown();
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // TLS turned on while an attempt is under way
    // ---------------------------------------------------------------------------------------------------------------

    /** a connection whose name lookup of one url waits until the test lets it go on */
    static class SlowLookupConnection extends NatsConnection {
        private volatile String gated;
        final CountDownLatch lookupStarted = new CountDownLatch(1);
        final CountDownLatch goOn = new CountDownLatch(1);

        SlowLookupConnection(Options options) {
            super(options);
        }

        void gate(String url) {
            gated = url;
        }

        @Override
        protected List<NatsUri> resolveHost(NatsUri nuri) {
            String url = gated;
            if (url != null && url.equals(nuri.toString())) {
                gated = null;
                lookupStarted.countDown();
                try {
                    goOn.await(10, TimeUnit.SECONDS);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.resolveHost(nuri);
        }
    }

    // The servers are replaced while the reconnect looks up the name of the server it took before the call. A forced
    // reconnect runs on its own thread, since it returns once reconnected
    private static void swapDuringTheLookup(SlowLookupConnection nc, String looked, List<String> newServers,
                                            AtomicInteger dialedAtSwap, AtomicInteger connectsAtSwap) throws Exception {
        nc.gate(looked);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread reconnect = new Thread(() -> {
            try {
                nc.forceReconnect();
            }
            catch (Throwable t) {
                failure.set(t);
            }
        });
        reconnect.start();
        try {
            assertTrue(nc.lookupStarted.await(10, TimeUnit.SECONDS), "the lookup of " + looked);
            dialedAtSwap.set(RecordingDataPort.dialed.size());
            connectsAtSwap.set(RecordingDataPort.connects.size());
            nc.setServers(newServers);
        }
        finally {
            nc.goOn.countDown();
            reconnect.join(20_000);
        }
        assertNull(failure.get());
        assertEquals(Connection.Status.CONNECTED, nc.getStatus());
    }

    @Test
    public void testTlsTurnedOnDuringASlowLookupDialsNothingInPlaintext() throws Exception {
        // The plaintext server was taken before the call turned TLS on, during its name lookup. The attempt reads TLS
        // when it dials, so it dials with TLS, which the server does not offer, and fails before anything is sent;
        // the TLS server of the new list is next
        try (NatsTestServer plain = new NatsTestServer();
             NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            String plainByName = "nats://localhost:" + plain.getNatsPort(); // a host name, looked up on the executor
            withDefaultContext(() -> {
                RecordingDataPort.reset();
                ListenerForTesting listener = new ListenerForTesting();
                SlowLookupConnection nc = new SlowLookupConnection(options(listener, plainByName).build());
                try {
                    nc.connect(false);
                    assertEquals(plainByName, nc.getConnectedUrl());
                    Subscription sub = nc.subscribe("set.servers.tls.lookup");
                    AtomicInteger connectsAt = new AtomicInteger();
                    swapDuringTheLookup(nc, plainByName, Collections.singletonList(tlsUrl(ts)), new AtomicInteger(),
                        connectsAt);
                    assertEquals(tlsUrl(ts), nc.getConnectedUrl());
                    assertTrue(eventually(5000, () -> reported(listener, "SSL connection wanted by client")),
                        listener.getExceptions().toString());
                    List<String> connects = since(RecordingDataPort.connects, connectsAt.get());
                    assertEquals(1, connects.size(), "one CONNECT, over TLS: " + connects);
                    assertTrue(connects.get(0).contains("\"tls_required\":true"), connects.get(0));
                    assertSubscriptionWorks(nc, sub);
                }
                finally {
                    nc.close();
                }
            });
        }
    }

    @Test
    public void testAWsServerTakenBeforeTlsTurnedOnIsNotDialed() throws Exception {
        // The same with a ws:// server: a plain websocket is never upgraded to TLS, so its attempt fails at the dial.
        // Nothing listens there; had it been dialed, the data port would have recorded it
        try (NatsTestServer plain = new NatsTestServer();
             NatsTestServer ts = new NatsTestServer(TLS_CONF, false)) {
            String ws = "ws://127.0.0.1:" + NatsTestServer.nextPort();
            withDefaultContext(() -> {
                RecordingDataPort.reset();
                ListenerForTesting listener = new ListenerForTesting();
                SlowLookupConnection nc = new SlowLookupConnection(options(listener, plain.getURI()).build());
                try {
                    nc.connect(false);
                    nc.setServers(Collections.singletonList(ws));
                    AtomicInteger dialedAt = new AtomicInteger();
                    swapDuringTheLookup(nc, ws, Collections.singletonList(tlsUrl(ts)), dialedAt, new AtomicInteger());
                    assertEquals(tlsUrl(ts), nc.getConnectedUrl());
                    assertEquals(Collections.singletonList(tlsUrl(ts)),
                        since(RecordingDataPort.dialed, dialedAt.get()), "the ws:// server is not dialed");
                    assertTrue(eventually(5000, () -> reported(listener, "is not dialed")),
                        listener.getExceptions().toString());
                }
                finally {
                    nc.close();
                }
            });
        }
    }
}
