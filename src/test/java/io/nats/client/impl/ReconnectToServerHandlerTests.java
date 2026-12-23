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
import io.nats.client.PoolServer;
import io.nats.client.ReconnectContext;
import io.nats.client.ReconnectDelayHandler;
import io.nats.client.ReconnectToServerHandler;
import io.nats.client.ServerSelection;
import io.nats.client.api.ServerInfo;
import io.nats.client.impl.ServerPoolTlsTests.PlainServer;
import io.nats.client.support.NatsUri;
import io.nats.client.support.ssl.SniTestServer;
import io.nats.client.support.ssl.SniTestServer.Certificates;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A reconnect-to-server handler picks the server of each reconnect attempt and the wait before it. Null, an exception
 * and a server that is not in the pool let the client choose. Most tests reconnect with forceReconnect, and give the
 * handler a server that is down as a url on a port nothing listens on.
 */
@Isolated // the tests measure waits
public class ReconnectToServerHandlerTests {

    /** records what each call was given and when, and answers from a script of the call's index and the servers */
    static class RecordingHandler implements ReconnectToServerHandler {
        final List<ReconnectContext> contexts = new CopyOnWriteArrayList<>();
        final List<Integer> attempts = new CopyOnWriteArrayList<>();
        final List<List<PoolServer>> snapshots = new CopyOnWriteArrayList<>();
        final List<ServerInfo> infos = new CopyOnWriteArrayList<>();
        final List<Long> times = new CopyOnWriteArrayList<>();
        private final BiFunction<Integer, List<PoolServer>, ServerSelection> script;

        RecordingHandler(BiFunction<Integer, List<PoolServer>, ServerSelection> script) {
            this.script = script;
        }

        @Override
        public ServerSelection selectServer(@NonNull ReconnectContext context) {
            List<PoolServer> servers = context.getServers();
            int call = snapshots.size();
            contexts.add(context);
            attempts.add(context.getAttempt());
            snapshots.add(new ArrayList<>(servers));
            infos.add(context.getServerInfo());
            times.add(System.nanoTime());
            return script.apply(call, servers);
        }

        int calls() {
            return snapshots.size();
        }

        long millisBetween(int call, int next) {
            return TimeUnit.NANOSECONDS.toMillis(times.get(next) - times.get(call));
        }
    }

    private static Options.Builder options(ListenerForTesting listener, ReconnectToServerHandler handler, String... servers) {
        return new Options.Builder()
            .servers(servers)
            .noRandomize()
            .connectionListener(listener)
            .errorListener(listener)
            .connectionTimeout(Duration.ofSeconds(2))
            .reconnectWait(Duration.ofMillis(50))
            .reconnectJitter(Duration.ZERO)
            .reconnectToServerHandler(handler);
    }

    /** a PoolServer the application made, not one of a snapshot */
    static class UserPoolServer implements PoolServer {
        private final String url;

        UserPoolServer(String url) {
            this.url = url;
        }

        @Override
        public @NonNull String getUrl() {
            return url;
        }

        @Override
        public int getFailedAttempts() {
            return 0;
        }

        @Override
        public boolean isDiscovered() {
            return false;
        }

        @Override
        public @NonNull String toString() {
            return NatsUri.redactUrl(url);
        }
    }

    // the server of the snapshot with the url, or null, which makes ServerSelection.of throw, so that the client chooses
    private static PoolServer find(List<PoolServer> servers, String url) {
        for (PoolServer server : servers) {
            if (server.getUrl().equals(url)) {
                return server;
            }
        }
        return null;
    }

    // url -> its failed attempts, marked when discovered
    private static Map<String, String> describe(List<PoolServer> servers) {
        Map<String, String> map = new TreeMap<>();
        for (PoolServer server : servers) {
            map.put(server.getUrl(), server.getFailedAttempts() + (server.isDiscovered() ? " discovered" : ""));
        }
        return map;
    }

    private static Map<String, String> expect(String... urlsAndCounts) {
        Map<String, String> map = new TreeMap<>();
        for (int i = 0; i < urlsAndCounts.length; i += 2) {
            map.put(urlsAndCounts[i], urlsAndCounts[i + 1]);
        }
        return map;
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

    // the exceptions reported, other than those of sockets
    private static List<Exception> reported(ListenerForTesting listener) {
        List<Exception> list = new ArrayList<>();
        for (Exception e : listener.getExceptions()) {
            if (!(e instanceof IOException)) {
                list.add(e);
            }
        }
        return list;
    }

    // A server that is down: a port below 1024 on the loopback address, which no test server is given and which
    // refuses a connection at once
    private static String dead() {
        return dead(1);
    }

    private static String dead(int port) {
        return "nats://127.0.0.1:" + port;
    }

    @Test
    public void testAPoolServerAndAServerSelection() throws Exception {
        NatsServerPool pool = new NatsServerPool();
        pool.initialize(new Options.Builder().server("nats://user:secret@host.test:4222").build());
        List<PoolServer> servers = pool.poolServers();
        assertEquals(1, servers.size());
        PoolServer server = servers.get(0);
        assertEquals("nats://user:secret@host.test:4222", server.getUrl(), "with its credentials, as getServers lists it");
        assertEquals("nats://user:***@host.test:4222", server.toString());
        assertEquals(0, server.getFailedAttempts());
        assertFalse(server.isDiscovered());
        NatsUri nuri = pool.nextServer();
        assertSame(nuri, pool.findServer(server.getUrl()));
        assertNull(pool.findServer("nats://user:secret@other.test:4222"));
        pool.connectFailed(nuri);
        assertEquals(1, pool.poolServers().get(0).getFailedAttempts());
        assertEquals(0, server.getFailedAttempts(), "a snapshot does not change");

        assertSame(server, ServerSelection.of(server).getServer());
        assertNull(ServerSelection.of(server).getDelay(), "the client's own wait");
        assertEquals(Duration.ZERO, ServerSelection.of(server, Duration.ZERO).getDelay());
        assertEquals(Duration.ofSeconds(3), ServerSelection.of(server, Duration.ofSeconds(3)).getDelay());
        assertThrows(IllegalArgumentException.class, () -> ServerSelection.of(null));
        assertThrows(IllegalArgumentException.class, () -> ServerSelection.of(null, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> ServerSelection.of(server, null));
        assertThrows(IllegalArgumentException.class, () -> ServerSelection.of(server, Duration.ofMillis(-1)));
    }

    @Test
    public void testTheHandlerPicksEachOfThreeServersInTurn() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer();
             NatsTestServer s3 = new NatsTestServer()) {
            // left to choose, the client would go to s2 first: the servers are not shuffled, and s1 was tried first
            List<String> picks = Arrays.asList(s3.getURI(), s1.getURI(), s2.getURI());
            RecordingHandler handler = new RecordingHandler((call, servers) -> ServerSelection.of(find(servers, picks.get(call))));
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI(), s2.getURI(), s3.getURI()).build())) {
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                for (int i = 0; i < picks.size(); i++) {
                    nc.forceReconnect();
                    assertEquals(picks.get(i), nc.getConnectedUrl());
                    assertEquals(i + 1, handler.calls(), "called once before each attempt");
                }
                assertTrue(reported(listener).isEmpty(), reported(listener).toString());
            }
        }
    }

    @Test
    public void testNotCalledDuringTheFirstConnect() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            RecordingHandler handler = new RecordingHandler((call, servers) -> null);
            ListenerForTesting listener = new ListenerForTesting();
            // the first connect fails on the server that is down and goes on to s1, without asking the handler
            try (Connection nc = Nats.connect(options(listener, handler, dead(), s1.getURI()).build())) {
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(0, handler.calls());
            }
        }
    }

    @Test
    public void testNullAnExceptionAndAServerNotInThePoolLetTheClientChoose() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            AtomicReference<PoolServer> kept = new AtomicReference<>();
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                switch (call) {
                    case 0:
                        kept.set(find(servers, s2.getURI()));
                        return null;
                    case 1:
                        throw new IllegalStateException("the handler fails on purpose");
                    default:
                        return ServerSelection.of(kept.get()); // s2, which setServers has taken out of the pool
                }
            });
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI(), s2.getURI()).build())) {
                nc.forceReconnect(); // null: the client chooses s2, the next server, and nothing is reported
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                nc.forceReconnect(); // the exception is reported, and the client chooses s1
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                nc.setServers(Collections.singletonList(s1.getURI()));
                nc.forceReconnect(); // a server not in the pool is reported, and the client chooses s1
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(3, handler.calls());

                assertTrue(eventually(5000, () -> reported(listener).size() >= 2), reported(listener).toString());
                Thread.sleep(200); // no other report follows
                List<Exception> reports = reported(listener);
                assertEquals(2, reports.size(), reports.toString());
                assertTrue(reports.stream().anyMatch(e -> e instanceof IllegalStateException
                    && e.getMessage().equals("the handler fails on purpose")), reports.toString());
                assertTrue(reports.stream().anyMatch(e -> e instanceof IllegalArgumentException
                    && e.getMessage().contains("not in the pool") && e.getMessage().contains(s2.getURI())), reports.toString());
            }
        }
    }

    @Test
    public void testWithoutADelayEachPickAfterTheFirstWaitsTheClientsWaitForThePicksBeforeIt() throws Exception {
        _testPicksWaitAsTheClientDoes(Options.ReconnectDelayBehavior.BeforeSubsequentRounds, Arrays.asList(1L, 2L, 3L));
        _testPicksWaitAsTheClientDoes(Options.ReconnectDelayBehavior.BeforeAllRounds, Arrays.asList(0L, 1L, 2L, 3L));
    }

    private static void _testPicksWaitAsTheClientDoes(Options.ReconnectDelayBehavior behavior, List<Long> expected) throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            List<Long> asked = new CopyOnWriteArrayList<>();
            ReconnectDelayHandler delays = picksBefore -> {
                asked.add(picksBefore);
                return Duration.ofMillis(10);
            };
            // three picks of the server that is down, then s1, each without a delay
            RecordingHandler handler = new RecordingHandler((call, servers) ->
                ServerSelection.of(find(servers, call < 3 ? dead : s1.getURI())));
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI(), dead)
                .reconnectDelayHandler(delays)
                .reconnectDelayBehavior(behavior)
                .build())) {
                nc.forceReconnect();
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(4, handler.calls());
                // asked with the count of picks before each pick, not with rounds over the pool
                assertEquals(expected, asked, behavior.name());
            }
        }
    }

    @Test
    public void testWithoutADelayHandlerAPickAfterTheFirstWaitsTheReconnectWait() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            RecordingHandler handler = new RecordingHandler((call, servers) ->
                ServerSelection.of(find(servers, call < 2 ? dead : s1.getURI())));
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI(), dead)
                .reconnectWait(Duration.ofSeconds(2))
                .build())) {
                nc.forceReconnect();
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(3, handler.calls());
                long first = handler.millisBetween(0, 1);
                long second = handler.millisBetween(1, 2);
                assertTrue(first < 1500, "the first pick is dialed at once: " + first + " ms");
                assertTrue(second >= 1900, "the second pick is dialed after the reconnect wait: " + second + " ms");
            }
        }
    }

    @Test
    public void testAZeroDelayDialsAtOnceAndADelayIsWaited() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            List<Long> asked = new CopyOnWriteArrayList<>();
            ReconnectDelayHandler delays = picksBefore -> {
                asked.add(picksBefore);
                return Duration.ofSeconds(30);
            };
            // three picks of the server that is down at once, one after a second, then s1 at once
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                if (call < 3) {
                    return ServerSelection.of(find(servers, dead), Duration.ZERO);
                }
                if (call == 3) {
                    return ServerSelection.of(find(servers, dead), Duration.ofSeconds(1));
                }
                return ServerSelection.of(find(servers, s1.getURI()), Duration.ZERO);
            });
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI(), dead)
                .reconnectDelayHandler(delays)
                .reconnectDelayBehavior(Options.ReconnectDelayBehavior.BeforeAllRounds)
                .build())) {
                long start = System.nanoTime();
                nc.forceReconnect();
                long total = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(5, handler.calls());
                assertTrue(asked.isEmpty(), "a delay given is the wait, the client's own is not asked for: " + asked);
                assertTrue(handler.millisBetween(3, 4) >= 950, "the second's wait: " + handler.millisBetween(3, 4) + " ms");
                assertTrue(total < 10_000, "the zero delays did not wait: " + total + " ms");
            }
        }
    }

    @Test
    public void testCloseEndsAWait() throws Exception {
        _testCloseEndsAWait(Duration.ofMinutes(1));
    }

    @Test
    public void testADelayTooLongToCountInNanosecondsIsWaitedUntilClose() throws Exception {
        _testCloseEndsAWait(Duration.ofSeconds(Long.MAX_VALUE));
    }

    private static void _testCloseEndsAWait(Duration delay) throws Exception {
        // a connect with reconnect on connect asks the handler once its first connect has failed, and runs the
        // reconnect on the caller's thread, which close() does not interrupt: the thread returns when the wait ends,
        // and anything the reconnect throws comes out of the connect. The server is named by its address, so no name
        // lookup runs on the executor
        String dead = dead();
        CountDownLatch picked = new CountDownLatch(1);
        RecordingHandler handler = new RecordingHandler((call, servers) -> {
            picked.countDown();
            return ServerSelection.of(find(servers, dead), delay);
        });
        ListenerForTesting listener = new ListenerForTesting();
        NatsConnection nc = new NatsConnection(options(listener, handler, dead).maxReconnects(-1).build());
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread connecting = new Thread(() -> {
            try {
                nc.connect(true);
            }
            catch (Throwable t) {
                thrown.set(t);
            }
        });
        connecting.start();
        try {
            assertTrue(picked.await(10, TimeUnit.SECONDS), "the first connect went on as a reconnect");
            Thread.sleep(300); // into the wait
            nc.close();
            connecting.join(10_000);
            assertFalse(connecting.isAlive(), "the wait ended");
            assertNull(thrown.get(), "nothing came out of the connect");
            assertEquals(Connection.Status.CLOSED, nc.getStatus());
            assertEquals(1, handler.calls());
        }
        finally {
            nc.close();
            connecting.join(10_000);
        }
    }

    @Test
    public void testAForceReconnectCutsAWaitShort() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            CountDownLatch picked = new CountDownLatch(1);
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                if (call == 0) {
                    picked.countDown();
                    return ServerSelection.of(find(servers, dead), Duration.ofMinutes(1));
                }
                return ServerSelection.of(find(servers, s1.getURI()));
            });
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, handler, s1.getURI(), dead).maxReconnects(-1).build());
            try {
                CompletableFuture<Void> first = nc.forceReconnectAsync();
                assertTrue(picked.await(10, TimeUnit.SECONDS));
                CompletableFuture<Void> second = nc.forceReconnectAsync(); // waits on the reconnect, and cuts its wait
                second.get(10, TimeUnit.SECONDS); // well before the minute is up
                first.get(1, TimeUnit.SECONDS);
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(Arrays.asList(1, 2), handler.attempts, "the call joined the reconnect: the count goes on");
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testTheSnapshotHasTheCountsTheDiscoveredFlagsAndTheLastServerInfo() throws Exception {
        String dead = dead(1);
        int discoveredPort = 2;
        String discovered = dead(discoveredPort);
        CountDownLatch fourth = new CountDownLatch(1);
        // a server that names a discovered one in its INFO, which is down, as is the other configured server
        try (PlainServer plain = new PlainServer(Collections.singletonList("127.0.0.1:" + discoveredPort))) {
            String plainUrl = "nats://127.0.0.1:" + plain.port();
            // once the plain server is down: the configured server, the discovered one, then the plain one, each at
            // once, and then a long wait
            List<String> picks = Arrays.asList(dead, discovered, plainUrl);
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                if (call < picks.size()) {
                    return ServerSelection.of(find(servers, picks.get(call)), Duration.ZERO);
                }
                fourth.countDown();
                return ServerSelection.of(find(servers, dead), Duration.ofMinutes(1));
            });
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, handler, plainUrl, dead).maxReconnects(-1).build());
            try {
                assertTrue(eventually(5000, () -> nc.getServers().contains(discovered)), nc.getServers().toString());
                plain.close();
                assertTrue(fourth.await(10, TimeUnit.SECONDS), "four picks");
                // the lost connection counts as a failed attempt of the plain server, as it does without a handler
                assertEquals(expect(plainUrl, "1", dead, "0", discovered, "0 discovered"), describe(handler.snapshots.get(0)));
                assertEquals(expect(plainUrl, "1", dead, "1", discovered, "0 discovered"), describe(handler.snapshots.get(1)));
                assertEquals(expect(plainUrl, "1", dead, "1", discovered, "1 discovered"), describe(handler.snapshots.get(2)));
                assertEquals(expect(plainUrl, "2", dead, "1", discovered, "1 discovered"), describe(handler.snapshots.get(3)));
                for (ServerInfo info : handler.infos) {
                    assertEquals("plain", info.getServerId(), "the INFO of the server last connected to");
                }
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testADiscoveredIpAddressPickedIsVerifiedAgainstTheNameItInherited() throws Exception {
        _testADiscoveredIpAddressPicked(false);
    }

    @Test
    public void testAPoolServerTheApplicationMadeIsDialedAsThePoolHoldsTheServerOfItsUrl() throws Exception {
        _testADiscoveredIpAddressPicked(true);
    }

    private static void _testADiscoveredIpAddressPicked(boolean madeByTheApplication) throws Exception {
        // The certificate names localhost only, and both servers serve it only to a client that asks for that name.
        // The seed, configured as localhost, names the other server by its address: the pool gives that server the
        // seed's name, and the pick is dialed as the pool holds it, so it asks for localhost and is verified against
        // it. A PoolServer the application made with that url is matched to the same server
        Certificates certificates = new Certificates("localhost", false);
        try (SniTestServer other = new SniTestServer(certificates, false, Collections.emptyList(), false)) {
            String otherUrl = "tls://127.0.0.1:" + other.port();
            try (SniTestServer seed = new SniTestServer(certificates, false,
                Collections.singletonList("127.0.0.1:" + other.port()), false)) {
                String seedUrl = "tls://localhost:" + seed.port();
                RecordingHandler handler = new RecordingHandler((call, servers) -> ServerSelection.of(
                    madeByTheApplication ? new UserPoolServer(otherUrl) : find(servers, otherUrl)));
                ListenerForTesting listener = new ListenerForTesting();
                Connection nc = Nats.connect(options(listener, handler, seedUrl)
                    .sslContext(certificates.clientContext())
                    .maxReconnects(-1)
                    .build());
                try {
                    assertEquals(seedUrl, nc.getConnectedUrl());
                    assertTrue(eventually(5000, () -> nc.getServers().contains(otherUrl)), nc.getServers().toString());
                    listener.prepForStatusChange(Events.RECONNECTED);
                    seed.close();
                    assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "reconnected: " + listener.getExceptions());
                    assertEquals(otherUrl, nc.getConnectedUrl());
                    assertEquals("localhost", other.requestedName.get(2, TimeUnit.SECONDS));
                    assertTrue(describe(handler.snapshots.get(0)).get(otherUrl).endsWith("discovered"));
                    assertEquals(1, handler.calls());
                    assertTrue(reported(listener).isEmpty(), reported(listener).toString());
                    nc.flush(Duration.ofSeconds(2));
                }
                finally {
                    nc.close();
                }
            }
        }
    }

    @Test
    public void testMaxReconnectsStillClosesTheConnection() throws Exception {
        // the handler keeps picking the server that is down, also once it has had its attempts and left the pool:
        // from then on it is not in the pool, and the client chooses s1, which is down too. With no server left the
        // connection closes, and the handler is not called with an empty list
        String dead = dead();
        AtomicReference<PoolServer> kept = new AtomicReference<>();
        RecordingHandler handler = new RecordingHandler((call, servers) -> {
            if (call == 0) {
                kept.set(find(servers, dead));
            }
            return ServerSelection.of(kept.get());
        });
        ListenerForTesting listener = new ListenerForTesting();
        NatsTestServer s1 = new NatsTestServer();
        Connection nc = Nats.connect(options(listener, handler, s1.getURI(), dead).maxReconnects(2).build());
        try {
            listener.prepForStatusChange(Events.CLOSED);
            s1.close();
            assertTrue(listener.waitForStatusChange(20, TimeUnit.SECONDS), "closed");
            assertEquals(Connection.Status.CLOSED, nc.getStatus());
            List<Map<String, String>> seen = new ArrayList<>();
            for (List<PoolServer> snapshot : handler.snapshots) {
                seen.add(describe(snapshot));
            }
            // a pick counts as an attempt: a server leaves the pool after three, the limit of two reconnects and the
            // first attempt. The lost connection counts as a failed attempt of s1, as it does without a handler
            assertEquals(Arrays.asList(
                expect(s1.getURI(), "1", dead, "0"),
                expect(s1.getURI(), "1", dead, "1"),
                expect(s1.getURI(), "1", dead, "2"),
                expect(s1.getURI(), "1"),
                expect(s1.getURI(), "2")), seen);
            assertTrue(eventually(5000, () -> reported(listener).size() == 2), reported(listener).toString());
        }
        finally {
            nc.close();
            s1.close();
        }
    }

    @Test
    public void testPicksTakeNoPartInTheRoundsOverThePool() throws Exception {
        // the pool holds only the server that is down. A pick of it does not start a round: the client, left to
        // choose, dials it without the wait between rounds, which comes when the client's own round comes around
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            List<Integer> askedAtCall = new CopyOnWriteArrayList<>();
            AtomicReference<RecordingHandler> handlerRef = new AtomicReference<>();
            ReconnectDelayHandler delays = rounds -> {
                askedAtCall.add(handlerRef.get().calls());
                return Duration.ofMillis(10);
            };
            CountDownLatch fourth = new CountDownLatch(1);
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                if (call == 0) {
                    return ServerSelection.of(find(servers, dead), Duration.ZERO);
                }
                if (call < 3) {
                    return null;
                }
                fourth.countDown();
                return ServerSelection.of(find(servers, dead), Duration.ofMinutes(1));
            });
            handlerRef.set(handler);
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, handler, s1.getURI())
                .reconnectDelayHandler(delays)
                .maxReconnects(-1)
                .build());
            try {
                nc.setServers(Collections.singletonList(dead));
                nc.forceReconnectAsync();
                assertTrue(fourth.await(10, TimeUnit.SECONDS));
                // one wait between rounds, before the client's second attempt, after the handler's third call
                assertEquals(Collections.singletonList(3), askedAtCall);
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testAServerNotInThePoolIsReportedWithItsCredentialsHidden() throws Exception {
        // a PoolServer the application made, with a url the pool does not hold
        try (NatsTestServer s1 = new NatsTestServer()) {
            PoolServer foreign = new UserPoolServer("nats://user:secret@127.0.0.1:1");
            RecordingHandler handler = new RecordingHandler((call, servers) -> ServerSelection.of(foreign));
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI()).build())) {
                nc.forceReconnect();
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertTrue(eventually(5000, () -> reported(listener).size() == 1), reported(listener).toString());
                String message = reported(listener).get(0).getMessage();
                assertTrue(message.contains("nats://user:***@127.0.0.1:1"), message);
                assertFalse(message.contains("secret"), message);
            }
        }
    }

    @Test
    public void testAServerPickedIsDialedAfterItsWaitEvenWhenSetServersRemovedIt() throws Exception {
        // documented behaviour: a pick is matched to the pool before its wait, as nats.go and nats.rs do, and not after
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            CountDownLatch picked = new CountDownLatch(1);
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                picked.countDown();
                return ServerSelection.of(find(servers, s2.getURI()), Duration.ofSeconds(2));
            });
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, handler, s1.getURI(), s2.getURI()).build());
            try {
                CompletableFuture<Void> future = nc.forceReconnectAsync();
                assertTrue(picked.await(10, TimeUnit.SECONDS));
                Thread.sleep(500); // the pick was matched to the pool, and its wait began
                nc.setServers(Collections.singletonList(s1.getURI()));
                future.get(10, TimeUnit.SECONDS);
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                assertEquals(Collections.singletonList(s1.getURI()), new ArrayList<>(nc.getServers()));
                assertEquals(1, handler.calls());
            }
            finally {
                nc.close();
            }
        }
    }

    /** closes itself once the next dial has failed, as a close() during that dial would */
    static class ClosingAfterADialConnection extends NatsConnection {
        volatile boolean closeAfterTheNextDial;

        ClosingAfterADialConnection(Options options) {
            super(options);
        }

        @Override
        protected void tryToConnect(NatsUri cur, NatsUri resolved, long now) {
            super.tryToConnect(cur, resolved, now);
            if (closeAfterTheNextDial) {
                closeAfterTheNextDial = false;
                try {
                    close();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @Test
    public void testNotCalledAgainOnceTheConnectionIsClosed() throws Exception {
        // the connection closes during the dial of a pick: the reconnect ends without asking the handler again. A
        // connect with reconnect on connect runs the reconnect on this thread
        String dead = dead();
        AtomicReference<ClosingAfterADialConnection> connection = new AtomicReference<>();
        RecordingHandler handler = new RecordingHandler((call, servers) -> {
            connection.get().closeAfterTheNextDial = true;
            return ServerSelection.of(find(servers, dead), Duration.ZERO);
        });
        ListenerForTesting listener = new ListenerForTesting();
        ClosingAfterADialConnection nc = new ClosingAfterADialConnection(options(listener, handler, dead).maxReconnects(-1).build());
        connection.set(nc);
        try {
            nc.connect(true);
            assertEquals(Connection.Status.CLOSED, nc.getStatus());
            assertEquals(1, handler.calls());
        }
        finally {
            nc.close();
        }
    }

    /** refuses one server, skipped or rejected, at every check or at every second one, which is the check after the wait */
    static class RefusingConnection extends NatsConnection {
        volatile String refused;
        volatile boolean reject;
        volatile boolean afterTheWaitOnly;
        final AtomicInteger checks = new AtomicInteger();

        RefusingConnection(Options options) {
            super(options);
        }

        private boolean refuses(NatsUri nuri) {
            return nuri.toString().equals(refused) && (!afterTheWaitOnly || checks.incrementAndGet() % 2 == 0);
        }

        @Override
        protected String rejectionReason(NatsUri nuri) {
            return reject && refuses(nuri) ? "rejected by the test" : super.rejectionReason(nuri);
        }

        @Override
        protected String skipReason(NatsUri nuri) {
            return !reject && refuses(nuri) ? "skipped by the test" : super.skipReason(nuri);
        }
    }

    @Test
    public void testAPickThatIsSkippedIsReportedEachTimeAndTheClientChoosesTheNextServer() throws Exception {
        // refused before its wait: the minute is not waited
        _testAPickThatIsNotDialed(false, false, Duration.ofMinutes(1), (s2, listener) -> {
            // once on the first reconnect; on the second, at each of two picks and once as the pool hands it out
            String entry = s2.getURI().substring(s2.getURI().indexOf("://") + 3);
            assertTrue(eventually(5000, () -> skipped(listener, entry) >= 3), listener.getDiscoveredServerSkippedEvents().toString());
        });
    }

    @Test
    public void testAPickThatIsSkippedAfterItsWaitIsReportedAndTheClientChoosesTheNextServer() throws Exception {
        _testAPickThatIsNotDialed(false, true, null, (s2, listener) -> {
            String entry = s2.getURI().substring(s2.getURI().indexOf("://") + 3);
            assertTrue(eventually(5000, () -> skipped(listener, entry) >= 1), listener.getDiscoveredServerSkippedEvents().toString());
        });
    }

    @Test
    public void testAPickThatIsRejectedIsReportedAndLeavesThePool() throws Exception {
        _testAPickThatIsNotDialed(true, false, Duration.ofMinutes(1), (s2, listener) -> {
            assertTrue(eventually(5000, () -> listener.getServerRejectedEvents().stream()
                .anyMatch(e -> e.server.equals(s2.getURI()) && e.reason.equals("rejected by the test"))),
                listener.getServerRejectedEvents().toString());
        });
    }

    private static long skipped(ListenerForTesting listener, String entry) {
        return listener.getDiscoveredServerSkippedEvents().stream()
            .filter(e -> e.entry.equals(entry) && e.reason.equals("skipped by the test")).count();
    }

    interface Reports {
        void check(NatsTestServer s2, ListenerForTesting listener) throws Exception;
    }

    // The handler keeps picking s2, which the checks refuse. Left to choose, the client goes to s3, the next server, and
    // then, on a second forced reconnect, past s2 to s1
    private static void _testAPickThatIsNotDialed(boolean reject, boolean afterTheWaitOnly, Duration delay,
                                                  Reports reports) throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer();
             NatsTestServer s3 = new NatsTestServer()) {
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                PoolServer server = find(servers, s2.getURI());
                if (server == null) {
                    return null; // rejected, it left the pool
                }
                return delay == null ? ServerSelection.of(server) : ServerSelection.of(server, delay);
            });
            ListenerForTesting listener = new ListenerForTesting();
            RefusingConnection nc = new RefusingConnection(options(listener, handler, s1.getURI(), s3.getURI(), s2.getURI()).build());
            try {
                nc.connect(false);
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                nc.reject = reject;
                nc.afterTheWaitOnly = afterTheWaitOnly;
                nc.refused = s2.getURI();
                nc.forceReconnectAsync().get(10, TimeUnit.SECONDS);
                assertEquals(s3.getURI(), nc.getConnectedUrl());
                assertEquals(1, handler.calls());
                assertEquals(!reject, nc.getServers().contains(s2.getURI()), "a rejected server leaves the pool, a skipped one stays");
                if (!afterTheWaitOnly) {
                    nc.forceReconnectAsync().get(10, TimeUnit.SECONDS);
                    assertEquals(s1.getURI(), nc.getConnectedUrl());
                    // the server the client chose after a pick it did not dial is not counted
                    assertEquals(reject ? Arrays.asList(1, 1) : Arrays.asList(1, 1, 2), handler.attempts);
                }
                reports.check(s2, listener);
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testTheAttemptCountsTheCallsOfAReconnectAndStartsAgainWithTheNext() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            // null, for which the client takes the server that is down, then that server again, and then s1
            RecordingHandler handler = new RecordingHandler((call, servers) ->
                call == 0 ? null : ServerSelection.of(find(servers, call == 1 ? dead : s1.getURI())));
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI(), dead).build())) {
                nc.forceReconnect();
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(Arrays.asList(1, 2, 3), handler.attempts, "a call that returned null is counted too");
                nc.forceReconnect();
                nc.forceReconnect();
                assertEquals(Arrays.asList(1, 2, 3, 1, 1), handler.attempts);
                // the count of failed attempts is left from the reconnect before
                assertEquals(expect(s1.getURI(), "0", dead, "2"), describe(handler.snapshots.get(3)));
            }
        }
    }

    @Test
    public void testTheAttemptOfAConnectThatGoesOnAsAReconnect() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            AtomicReference<RecordingHandler> handlerRef = new AtomicReference<>();
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                if (call == 2) {
                    setServers(handlerRef.get().contexts.get(call), s1.getURI());
                    return null;
                }
                return ServerSelection.of(servers.get(0));
            });
            handlerRef.set(handler);
            ListenerForTesting listener = new ListenerForTesting();
            NatsConnection nc = new NatsConnection(options(listener, handler, dead).maxReconnects(-1).build());
            try {
                Thread connecting = inAThread(() -> nc.connect(true));
                connecting.join(10_000);
                assertFalse(connecting.isAlive(), "connected");
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(Arrays.asList(1, 2, 3), handler.attempts);
                assertSame(nc, handler.contexts.get(0).getConnection());
                nc.forceReconnectAsync().get(10, TimeUnit.SECONDS);
                assertEquals(Arrays.asList(1, 2, 3, 1), handler.attempts);
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testTheContextNamesTheConnectionThatAsksWhenTwoShareTheOptions() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            RecordingHandler handler = new RecordingHandler((call, servers) -> ServerSelection.of(servers.get(0)));
            Options options = options(new ListenerForTesting(), handler, s1.getURI()).build();
            try (Connection one = Nats.connect(options);
                 Connection two = Nats.connect(options)) {
                two.forceReconnect();
                one.forceReconnect();
                two.forceReconnect();
                assertEquals(3, handler.calls());
                assertSame(two, handler.contexts.get(0).getConnection());
                assertSame(one, handler.contexts.get(1).getConnection());
                assertSame(two, handler.contexts.get(2).getConnection());
                assertEquals(Arrays.asList(1, 1, 1), handler.attempts, "each connection counts its own reconnects");
            }
        }
    }

    @Test
    public void testAContextDoesNotChangeAfterItsCallAndItsListIsTheHandlersOwn() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            String dead = dead();
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                PoolServer pick = find(servers, call == 0 ? dead : call == 1 ? s2.getURI() : s1.getURI());
                servers.removeIf(server -> server != pick); // changes neither the pool nor a later list
                return ServerSelection.of(pick);
            });
            ListenerForTesting listener = new ListenerForTesting();
            try (Connection nc = Nats.connect(options(listener, handler, s1.getURI(), s2.getURI(), dead).build())) {
                String firstId = nc.getServerInfo().getServerId();
                nc.forceReconnect();
                String secondId = nc.getServerInfo().getServerId();
                assertNotEquals(firstId, secondId);
                nc.forceReconnect();

                assertEquals(3, nc.getServers().size(), nc.getServers().toString());
                assertEquals(expect(s1.getURI(), "0", s2.getURI(), "0", dead, "1"), describe(handler.snapshots.get(1)));
                assertEquals(expect(s1.getURI(), "0", s2.getURI(), "0", dead, "1"), describe(handler.snapshots.get(2)));
                ReconnectContext first = handler.contexts.get(0);
                assertEquals(1, first.getAttempt());
                assertEquals(expect(dead, "0"), describe(first.getServers()), "what the handler left in it");
                assertEquals(firstId, first.getServerInfo().getServerId());
                assertEquals(secondId, handler.contexts.get(2).getServerInfo().getServerId());
            }
        }
    }

    /** a subclass of the client's pool that records what the connection tells it; a property can name it */
    public static class RecordingPool extends NatsServerPool {
        final AtomicInteger handedOut = new AtomicInteger();
        final List<String> failed = new CopyOnWriteArrayList<>();
        final List<String> succeeded = new CopyOnWriteArrayList<>();

        @Override
        public NatsUri nextServer() {
            handedOut.incrementAndGet();
            return super.nextServer();
        }

        @Override
        public void connectFailed(@NonNull NatsUri nuri) {
            failed.add(nuri.toString());
            super.connectFailed(nuri);
        }

        @Override
        public void connectSucceeded(@NonNull NatsUri nuri) {
            succeeded.add(nuri.toString());
            super.connectSucceeded(nuri);
        }
    }

    @Test
    public void testTheHandlerWorksWithASubclassOfNatsServerPool() throws Exception {
        Properties props = new Properties();
        props.setProperty(Options.PROP_SERVERS_POOL_IMPLEMENTATION_CLASS_PREFERRED, RecordingPool.class.getName());
        _testTheHandlerWorksWithASubclassOfNatsServerPool(new Options.Builder(props));
        _testTheHandlerWorksWithASubclassOfNatsServerPool(new Options.Builder().serverPool(new RecordingPool()));
    }

    private static void _testTheHandlerWorksWithASubclassOfNatsServerPool(Options.Builder builder) throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            String dead = dead();
            // the server that is down, then s2, and on the next reconnect the client chooses
            RecordingHandler handler = new RecordingHandler((call, servers) ->
                call == 2 ? null : ServerSelection.of(find(servers, call == 0 ? dead : s2.getURI())));
            ListenerForTesting listener = new ListenerForTesting();
            Options options = builder.servers(new String[]{s1.getURI(), s2.getURI(), dead})
                .noRandomize()
                .errorListener(listener)
                .reconnectWait(Duration.ofMillis(50))
                .reconnectJitter(Duration.ZERO)
                .reconnectToServerHandler(handler)
                .build();
            RecordingPool pool = (RecordingPool) options.getServerPool();
            try (Connection nc = Nats.connect(options)) {
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                int handedOut = pool.handedOut.get();
                nc.forceReconnect();
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                assertEquals(handedOut, pool.handedOut.get(), "a pick is not asked of the pool");
                assertEquals(Collections.singletonList(dead), pool.failed);
                assertEquals(Arrays.asList(s1.getURI(), s2.getURI()), pool.succeeded);
                assertEquals(expect(s1.getURI(), "0", s2.getURI(), "0", dead, "1"), describe(handler.snapshots.get(1)));
                nc.forceReconnect();
                assertEquals(3, handler.calls());
                assertEquals(handedOut + 1, pool.handedOut.get(), "the client chooses, so the pool hands out");
                assertTrue(reported(listener).isEmpty(), reported(listener).toString());
            }
        }
    }

    // the sample of the README, under "Clusters & Reconnecting", as printed there
    private static final ReconnectToServerHandler README_SAMPLE = context -> {
        if (context.getAttempt() <= 3) {
            for (PoolServer server : context.getServers()) {
                if (server.getUrl().contains("primary")) {
                    return ServerSelection.of(server); // after the client's own wait
                }
            }
        }
        return null;                                   // the client chooses
    };

    // the sample, noting the url of each pick, or "null"
    private static ReconnectToServerHandler readmeSample(List<String> picks) {
        return context -> {
            ServerSelection selection = README_SAMPLE.selectServer(context);
            picks.add(selection == null ? "null" : selection.getServer().getUrl());
            return selection;
        };
    }

    @Test
    public void testTheReadmeSampleReachesADiscoveredServerWhenTheOthersAreDown() throws Exception {
        List<String> picks = new CopyOnWriteArrayList<>();
        try (NatsTestServer other = new NatsTestServer();
             PlainServer primary = new PlainServer(Collections.singletonList("127.0.0.1:" + other.getNatsPort()))) {
            // the users are there for the names, of which the sample looks for one in the url
            String primaryUrl = "nats://primary:x@127.0.0.1:" + primary.port();
            String standbyUrl = "nats://standby:x@127.0.0.1:1"; // down, see dead
            String discovered = "nats://127.0.0.1:" + other.getNatsPort();
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, readmeSample(picks), primaryUrl, standbyUrl)
                .maxReconnects(-1).build());
            try {
                assertTrue(eventually(5000, () -> nc.getServers().contains(discovered)), nc.getServers().toString());
                listener.prepForStatusChange(Events.RECONNECTED);
                primary.close();
                assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "picks " + picks);
                assertEquals(discovered, nc.getConnectedUrl());
                assertEquals(Arrays.asList(primaryUrl, primaryUrl, primaryUrl, "null"), picks.subList(0, 4));
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testTheReadmeSampleGoesToTheStandbyAndReturnsToThePrimary() throws Exception {
        List<String> picks = new CopyOnWriteArrayList<>();
        // the servers ask for no user: it is there for the name that the sample looks for in the url
        int primaryPort = NatsTestServer.nextPort();
        int standbyPort = NatsTestServer.nextPort();
        String primary = "nats://primary:x@localhost:" + primaryPort;
        String standby = "nats://standby:x@localhost:" + standbyPort;
        ListenerForTesting listener = new ListenerForTesting();
        NatsTestServer primaryServer = new NatsTestServer(primaryPort, false);
        NatsTestServer standbyServer = new NatsTestServer(standbyPort, false);
        Connection nc = null;
        try {
            nc = Nats.connect(options(listener, readmeSample(picks), primary, standby).build());
            assertEquals(primary, nc.getConnectedUrl());
            for (int outage = 1; outage <= 3; outage++) {
                String message = "outage " + outage;
                picks.clear();
                listener.prepForStatusChange(Events.RECONNECTED);
                primaryServer.close();
                assertTrue(listener.waitForStatusChange(20, TimeUnit.SECONDS), message);
                assertEquals(Arrays.asList(primary, primary, primary, "null"), picks, message);
                assertEquals(standby, nc.getConnectedUrl(), message);

                // the primary is back: the next reconnect, here after the standby went down, goes to it
                primaryServer = new NatsTestServer(primaryPort, false);
                picks.clear();
                listener.prepForStatusChange(Events.RECONNECTED);
                standbyServer.close();
                assertTrue(listener.waitForStatusChange(20, TimeUnit.SECONDS), message);
                assertEquals(Collections.singletonList(primary), picks, message);
                assertEquals(primary, nc.getConnectedUrl(), message);
                standbyServer = new NatsTestServer(standbyPort, false);
            }
        }
        finally {
            if (nc != null) {
                nc.close();
            }
            primaryServer.close();
            standbyServer.close();
        }
    }

    interface Action {
        void run() throws Exception;
    }

    private static Thread inAThread(Action action) {
        Thread thread = new Thread(() -> {
            try {
                action.run();
            }
            catch (Exception e) {
                // the test looks at the connection
            }
        });
        thread.setDaemon(true); // one that hangs fails its test and does not hold the JVM
        thread.start();
        return thread;
    }

    private static void setServers(ReconnectContext context, String... servers) {
        context.getConnection().setServers(Arrays.asList(servers));
    }

    @Test
    public void testTheHandlerCanCloseTheConnection() throws Exception {
        // in a forced reconnect, which runs on the executor that close() shuts down, and in a connect that goes on as
        // a reconnect, which runs on the caller's thread
        for (boolean firstConnect : new boolean[]{false, true}) {
            String message = firstConnect ? "a connect that goes on as a reconnect" : "a forced reconnect";
            try (NatsTestServer s1 = new NatsTestServer()) {
                String dead = dead();
                AtomicReference<Object> closed = new AtomicReference<>();
                AtomicReference<Thread> reconnecting = new AtomicReference<>();
                CountDownLatch returned = new CountDownLatch(1);
                AtomicReference<RecordingHandler> handlerRef = new AtomicReference<>();
                RecordingHandler handler = new RecordingHandler((call, servers) -> {
                    reconnecting.set(Thread.currentThread());
                    try {
                        Connection nc = handlerRef.get().contexts.get(call).getConnection();
                        nc.close();
                        closed.set(nc.getStatus());
                    }
                    catch (Exception e) {
                        closed.set(e);
                    }
                    returned.countDown();
                    return ServerSelection.of(servers.get(0), Duration.ofMinutes(1));
                });
                handlerRef.set(handler);
                ListenerForTesting listener = new ListenerForTesting();
                NatsConnection nc = new NatsConnection(
                    options(listener, handler, firstConnect ? dead : s1.getURI()).maxReconnects(-1).build());
                try {
                    inAThread(() -> {
                        nc.connect(true);
                        if (!firstConnect) {
                            nc.forceReconnect();
                        }
                    });
                    assertTrue(returned.await(10, TimeUnit.SECONDS), message + ": close() returned");
                    reconnecting.get().join(5000); // the wait of a minute is not waited
                    assertFalse(reconnecting.get().isAlive(), message + ": the reconnect ended");
                    assertEquals(Connection.Status.CLOSED, closed.get(), message);
                    assertEquals(Connection.Status.CLOSED, nc.getStatus(), message);
                    assertEquals(1, handler.calls(), message);
                }
                finally {
                    nc.close();
                }
            }
        }
    }

    @Test
    public void testTheHandlerCanReplaceTheServers() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            // a server of the list the handler was given is looked for in the new list: s1 is not in it, and s2 is
            AtomicReference<RecordingHandler> handlerRef = new AtomicReference<>();
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                PoolServer pick = servers.get(0);
                setServers(handlerRef.get().contexts.get(call), s2.getURI());
                return ServerSelection.of(pick);
            });
            handlerRef.set(handler);
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, handler, s1.getURI()).build());
            try {
                nc.forceReconnectAsync().get(10, TimeUnit.SECONDS);
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                assertEquals(Collections.singletonList(s2.getURI()), new ArrayList<>(nc.getServers()));
                assertTrue(eventually(5000, () -> reported(listener).size() == 1), reported(listener).toString());
                String message = reported(listener).get(0).getMessage();
                assertTrue(message.contains("not in the pool"), message);
                nc.forceReconnectAsync().get(10, TimeUnit.SECONDS);
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                assertEquals(1, reported(listener).size(), reported(listener).toString());
                assertEquals(Arrays.asList(1, 1), handler.attempts);
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testTheHandlerCanForceAReconnect() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            String dead = dead();
            AtomicReference<RecordingHandler> handlerRef = new AtomicReference<>();
            RecordingHandler handler = new RecordingHandler((call, servers) -> {
                if (call > 0) {
                    return ServerSelection.of(find(servers, s1.getURI()));
                }
                try {
                    handlerRef.get().contexts.get(call).getConnection().forceReconnect(); // joins this reconnect
                }
                catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                return ServerSelection.of(find(servers, dead), Duration.ofMinutes(1));
            });
            handlerRef.set(handler);
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, handler, s1.getURI(), dead).build());
            try {
                nc.forceReconnectAsync().get(10, TimeUnit.SECONDS); // the call cut the wait of a minute short
                assertEquals(s1.getURI(), nc.getConnectedUrl());
                assertEquals(Arrays.asList(1, 2), handler.attempts);
                assertTrue(reported(listener).isEmpty(), reported(listener).toString());
            }
            finally {
                nc.close();
            }
        }
    }
}
