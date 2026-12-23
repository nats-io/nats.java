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
import io.nats.client.ReconnectDelayHandler;
import io.nats.client.Subscription;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static io.nats.client.NatsTestServer.getNatsLocalhostUri;
import static io.nats.client.NatsTestServer.nextPort;
import static org.junit.jupiter.api.Assertions.*;

/**
 * forceReconnect runs the reconnect on the connection's executor, and waits for it; forceReconnectAsync does not wait.
 * A call made during a connect or a reconnect waits on that one, and cuts its wait before the next round short. An
 * interrupt stops the caller's wait, not the reconnect. Most tests replace the servers with one that is not up yet,
 * on a port a server is started on later.
 */
@Isolated
public class ForceReconnectTests {

    private static Options.Builder options(ListenerForTesting listener, String... servers) {
        return new Options.Builder()
            .servers(servers)
            .noRandomize()
            .connectionListener(listener)
            .errorListener(listener)
            .connectionTimeout(Duration.ofSeconds(2))
            .reconnectWait(Duration.ofMillis(50));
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

    // a thread parked in a wait, such as the get of a future
    private static boolean waiting(Thread t) {
        Thread.State state = t.getState();
        return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
    }

    private static void assertFailedWithIOException(CompletableFuture<Void> future) throws Exception {
        ExecutionException e = assertThrows(ExecutionException.class, () -> future.get(10, TimeUnit.SECONDS));
        assertInstanceOf(IOException.class, e.getCause());
    }

    // a delay handler that waits a minute between rounds, and counts down once it is asked for its first wait
    // A minute's wait before the first round it is asked for, which the test cuts short, and short waits after it:
    // when the attempt after the cut fails, the test does not wait another minute for the next one. A cut that is lost
    // still leaves the first wait at a minute
    private static ReconnectDelayHandler aMinute(CountDownLatch asked) {
        AtomicInteger calls = new AtomicInteger();
        return totalRounds -> {
            asked.countDown();
            return calls.incrementAndGet() == 1 ? Duration.ofMinutes(1) : Duration.ofMillis(100);
        };
    }

    @Test
    public void testForceReconnectReturnsOnceReconnected() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            // the reconnect waits before its first attempt, so a call that did not wait for it would return early
            Options options = options(listener, s1.getURI(), s2.getURI())
                .reconnectDelayBehavior(Options.ReconnectDelayBehavior.BeforeAllRounds)
                .reconnectWait(Duration.ofMillis(500))
                .build();
            try (Connection nc = Nats.connect(options)) {
                Subscription sub = nc.subscribe("force.reconnect.returns");
                nc.flush(Duration.ofSeconds(2));
                nc.forceReconnect();
                // when the call returns, the client has reconnected and sent its subscriptions again
                assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                assertEquals(s2.getURI(), nc.getConnectedUrl());
                nc.publish(sub.getSubject(), new byte[]{1});
                assertNotNull(sub.nextMessage(Duration.ofSeconds(2)));
                // the events of the reconnect, in the order they had when the reconnect ran on the caller's thread
                assertTrue(eventually(5000, () -> listener.getEventCount(Events.RESUBSCRIBED) == 1));
                assertEquals(Arrays.asList(Events.CONNECTED, Events.DISCONNECTED, Events.RECONNECTED,
                    Events.RESUBSCRIBED), new ArrayList<>(listener.getConnectionEvents()));
            }
        }
    }

    @Test
    public void testForceReconnectThrowsWhenTheAttemptsRunOut() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI()).maxReconnects(2).build());
            try {
                nc.setServers(Collections.singletonList(getNatsLocalhostUri(nextPort())));
                assertThrows(IOException.class, nc::forceReconnect);
                assertEquals(Connection.Status.CLOSED, nc.getStatus());
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testForceReconnectAsyncReturnsAtOnceAndCompletesWhenAServerStarts() throws Exception {
        int port = nextPort();
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI()).maxReconnects(-1).build());
            try {
                nc.setServers(Collections.singletonList(getNatsLocalhostUri(port)));
                CompletableFuture<Void> future =
                    assertTimeoutPreemptively(Duration.ofSeconds(5), () -> nc.forceReconnectAsync());
                assertFalse(future.isDone(), "no server is up");
                try (NatsTestServer s2 = new NatsTestServer(port, false)) {
                    future.get(10, TimeUnit.SECONDS);
                    assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                    assertEquals(s2.getURI(), nc.getConnectedUrl());
                }
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testAnInterruptStopsTheWaitAndNotTheReconnect() throws Exception {
        int port = nextPort();
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI()).maxReconnects(-1).build());
            try {
                nc.setServers(Collections.singletonList(getNatsLocalhostUri(port)));
                AtomicReference<Throwable> thrown = new AtomicReference<>();
                Thread caller = new Thread(() -> {
                    try {
                        nc.forceReconnect();
                    }
                    catch (Throwable t) {
                        thrown.set(t);
                    }
                });
                caller.start();
                assertTrue(eventually(5000, () -> waiting(caller)), "the caller waits on the reconnect");
                caller.interrupt();
                caller.join(5000);
                assertFalse(caller.isAlive(), "the interrupt stopped the wait");
                assertInstanceOf(InterruptedException.class, thrown.get());

                // the reconnect goes on, and connects once a server is up
                assertNotEquals(Connection.Status.CLOSED, nc.getStatus());
                listener.prepForStatusChange(Events.RECONNECTED);
                try (NatsTestServer s2 = new NatsTestServer(port, false)) {
                    assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS));
                    assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                    assertEquals(s2.getURI(), nc.getConnectedUrl());
                }
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testCloseDuringTheReconnectFailsItsFutures() throws Exception {
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI()).maxReconnects(-1).build());
            try {
                nc.setServers(Collections.singletonList(getNatsLocalhostUri(nextPort())));
                CompletableFuture<Void> first = nc.forceReconnectAsync();
                CompletableFuture<Void> second = nc.forceReconnectAsync(); // waits on the reconnect under way
                assertNotSame(first, second);

                // a caller completing its own future leaves the reconnect, and the other futures, as they are
                assertTrue(first.complete(null));
                assertFalse(second.isDone());

                AtomicReference<Throwable> thrown = new AtomicReference<>();
                Thread caller = new Thread(() -> {
                    try {
                        nc.forceReconnect();
                    }
                    catch (Throwable t) {
                        thrown.set(t);
                    }
                });
                caller.start();
                assertTrue(eventually(5000, () -> waiting(caller)), "the caller waits on the reconnect");

                nc.close();
                assertFailedWithIOException(second);
                caller.join(10_000);
                assertFalse(caller.isAlive());
                assertInstanceOf(IOException.class, thrown.get());
                assertEquals(Connection.Status.CLOSED, nc.getStatus());

                // and on a closed connection
                CompletableFuture<Void> closed = nc.forceReconnectAsync();
                assertTrue(closed.isCompletedExceptionally());
                assertFailedWithIOException(closed);
                assertThrows(IOException.class, nc::forceReconnect);
            }
            finally {
                nc.close();
            }
        }
    }

    /** hands each task to a pool, or, once told to, holds the tasks handed to it or rejects them */
    static class SwitchingExecutor extends AbstractExecutorService {
        enum Mode { RUN, HOLD, REJECT }

        final ExecutorService pool = Executors.newCachedThreadPool();
        final List<Runnable> held = new CopyOnWriteArrayList<>();
        volatile Mode mode = Mode.RUN;

        @Override
        public void execute(@NonNull Runnable command) {
            switch (mode) {
                case HOLD:
                    held.add(command);
                    break;
                case REJECT:
                    throw new RejectedExecutionException("rejected by the test");
                default:
                    pool.execute(command);
            }
        }

        @Override
        public void shutdown() {
            pool.shutdown();
        }

        @Override
        public @NonNull List<Runnable> shutdownNow() {
            return pool.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return pool.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return pool.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, @NonNull TimeUnit unit) throws InterruptedException {
            return pool.awaitTermination(timeout, unit);
        }
    }

    @Test
    public void testCloseFailsTheFutureOfAReconnectWhoseTaskNeverRan() throws Exception {
        // an executor that holds the forced reconnect, as one that queues it or drops it on shutdown: the reconnect
        // never runs, and close() still ends its future
        SwitchingExecutor executor = new SwitchingExecutor();
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI()).executor(executor).build());
            try {
                executor.mode = SwitchingExecutor.Mode.HOLD;
                CompletableFuture<Void> future = nc.forceReconnectAsync();
                assertEquals(1, executor.held.size(), "the forced reconnect is held");
                assertFalse(future.isDone());
                nc.close();
                assertFailedWithIOException(future);
            }
            finally {
                nc.close();
                executor.shutdownNow();
            }
        }
    }

    @Test
    public void testARejectedReconnectFailsItsFutureAndALaterCallWorks() throws Exception {
        SwitchingExecutor executor = new SwitchingExecutor();
        try (NatsTestServer s1 = new NatsTestServer();
             NatsTestServer s2 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI(), s2.getURI()).executor(executor).build());
            try {
                executor.mode = SwitchingExecutor.Mode.REJECT;
                CompletableFuture<Void> rejected = nc.forceReconnectAsync();
                ExecutionException e = assertThrows(ExecutionException.class, () -> rejected.get(5, TimeUnit.SECONDS));
                assertInstanceOf(IOException.class, e.getCause());
                assertInstanceOf(RejectedExecutionException.class, e.getCause().getCause());
                assertEquals(Connection.Status.CONNECTED, nc.getStatus(), "nothing was done");
                assertEquals(s1.getURI(), nc.getConnectedUrl());

                // the rejected reconnect let go of the connection: the next call reconnects
                executor.mode = SwitchingExecutor.Mode.RUN;
                nc.forceReconnect();
                assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                assertEquals(s2.getURI(), nc.getConnectedUrl());
            }
            finally {
                executor.mode = SwitchingExecutor.Mode.RUN;
                nc.close();
                executor.shutdownNow();
            }
        }
    }

    @Test
    public void testACallCutsOneWaitShortAndTheNextRoundWaitsAgain() throws Exception {
        // the reconnect waits a minute after its first round and two seconds after its second. A call made during the
        // first wait ends that wait; the second is waited in full, rather than every later round dialing at once
        int port = nextPort();
        List<Long> asked = new CopyOnWriteArrayList<>();
        CountDownLatch firstWait = new CountDownLatch(1);
        CountDownLatch thirdWait = new CountDownLatch(1);
        ReconnectDelayHandler handler = totalRounds -> {
            asked.add(System.nanoTime());
            switch (asked.size()) {
                case 1:
                    firstWait.countDown();
                    return Duration.ofMinutes(1);
                case 2:
                    return Duration.ofSeconds(2);
                default:
                    thirdWait.countDown();
                    return Duration.ofMinutes(1);
            }
        };
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI())
                .maxReconnects(-1)
                .reconnectDelayHandler(handler)
                .build());
            try {
                nc.setServers(Collections.singletonList(getNatsLocalhostUri(port)));
                CompletableFuture<Void> future = nc.forceReconnectAsync();
                assertTrue(firstWait.await(10, TimeUnit.SECONDS), "the first round failed, a minute's wait follows");
                nc.forceReconnectAsync();
                assertTrue(thirdWait.await(20, TimeUnit.SECONDS), "a third round, well before the minute is up");
                long cutWaitMillis = TimeUnit.NANOSECONDS.toMillis(asked.get(1) - asked.get(0));
                long nextWaitMillis = TimeUnit.NANOSECONDS.toMillis(asked.get(2) - asked.get(1));
                assertTrue(cutWaitMillis < 30_000, "the first wait was cut short: " + cutWaitMillis + " ms");
                assertTrue(nextWaitMillis >= 1500, "the second wait was waited: " + nextWaitMillis + " ms");
                assertFalse(future.isDone(), "no server is up");
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testACallDuringAReconnectWaitsOnItAndCutsItsWaitShort() throws Exception {
        int port = nextPort();
        CountDownLatch asked = new CountDownLatch(1);
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI())
                .maxReconnects(-1)
                .reconnectDelayHandler(aMinute(asked))
                .build());
            try {
                nc.setServers(Collections.singletonList(getNatsLocalhostUri(port)));
                CompletableFuture<Void> first = nc.forceReconnectAsync();
                assertTrue(asked.await(10, TimeUnit.SECONDS), "the first round failed, and a minute's wait follows");
                try (NatsTestServer s2 = new NatsTestServer(port, false)) {
                    CompletableFuture<Void> second = nc.forceReconnectAsync();
                    second.get(10, TimeUnit.SECONDS); // well before the minute is up
                    first.get(1, TimeUnit.SECONDS);
                    assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                    assertEquals(s2.getURI(), nc.getConnectedUrl());
                    assertTrue(eventually(5000, () -> listener.getEventCount(Events.RESUBSCRIBED) == 1));
                    assertEquals(1, listener.getEventCount(Events.RECONNECTED), "one reconnect");
                }
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testACallDuringTheReconnectAfterALostConnectionWaitsOnIt() throws Exception {
        int port = nextPort();
        CountDownLatch asked = new CountDownLatch(1);
        ListenerForTesting listener = new ListenerForTesting();
        NatsTestServer lost = new NatsTestServer(port, false);
        Connection nc = Nats.connect(options(listener, lost.getURI())
            .maxReconnects(-1)
            .reconnectDelayHandler(aMinute(asked))
            .build());
        try {
            lost.close();
            assertTrue(asked.await(10, TimeUnit.SECONDS), "the first round failed, and a minute's wait follows");
            try (NatsTestServer back = new NatsTestServer(port, false)) {
                CompletableFuture<Void> future = nc.forceReconnectAsync();
                future.get(10, TimeUnit.SECONDS); // well before the minute is up
                assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                assertEquals(back.getURI(), nc.getConnectedUrl());
                assertTrue(eventually(5000, () -> listener.getEventCount(Events.RESUBSCRIBED) == 1));
                assertEquals(1, listener.getEventCount(Events.RECONNECTED), "one reconnect");
            }
        }
        finally {
            nc.close();
            lost.close();
        }
    }

    @Test
    public void testACallFromTheThreadOfTheReconnectReturnsAtOnceAndCutsTheNextWaitShort() throws Exception {
        // the delay handler runs on the thread of the reconnect, before the wait: a forceReconnect call there cannot
        // wait on the reconnect, and the wait that follows is cut short even though it had not started yet
        int port = nextPort();
        AtomicReference<Connection> connection = new AtomicReference<>();
        AtomicReference<Throwable> fromHandler = new AtomicReference<>();
        CountDownLatch returned = new CountDownLatch(1);
        AtomicInteger asked = new AtomicInteger();
        ReconnectDelayHandler handler = totalRounds -> {
            if (asked.incrementAndGet() == 1) {
                try {
                    connection.get().forceReconnect();
                }
                catch (Throwable t) {
                    fromHandler.set(t);
                }
                returned.countDown();
                return Duration.ofMinutes(1);
            }
            return Duration.ofMillis(50);
        };
        try (NatsTestServer s1 = new NatsTestServer()) {
            ListenerForTesting listener = new ListenerForTesting();
            Connection nc = Nats.connect(options(listener, s1.getURI())
                .maxReconnects(-1)
                .reconnectDelayHandler(handler)
                .build());
            connection.set(nc);
            try {
                nc.setServers(Collections.singletonList(getNatsLocalhostUri(port)));
                CompletableFuture<Void> future = nc.forceReconnectAsync();
                assertTrue(returned.await(10, TimeUnit.SECONDS), "the call in the handler returned");
                assertNull(fromHandler.get());
                try (NatsTestServer s2 = new NatsTestServer(port, false)) {
                    future.get(10, TimeUnit.SECONDS); // well before the minute is up
                    assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                    assertEquals(s2.getURI(), nc.getConnectedUrl());
                }
            }
            finally {
                nc.close();
            }
        }
    }

    @Test
    public void testACallDuringTheFirstConnectWaitsOnItAndCutsItsWaitShort() throws Exception {
        int port = nextPort();
        CountDownLatch asked = new CountDownLatch(1);
        ListenerForTesting listener = new ListenerForTesting();
        NatsConnection nc = new NatsConnection(options(listener, getNatsLocalhostUri(port))
            .maxReconnects(-1)
            .reconnectDelayHandler(aMinute(asked))
            .build());
        AtomicReference<Throwable> connectFailure = new AtomicReference<>();
        Thread connecting = new Thread(() -> {
            try {
                nc.connect(true);
            }
            catch (Throwable t) {
                connectFailure.set(t);
            }
        });
        connecting.start();
        try {
            assertTrue(asked.await(10, TimeUnit.SECONDS), "the connect reconnects, and a minute's wait follows");
            try (NatsTestServer s = new NatsTestServer(port, false)) {
                CompletableFuture<Void> future = nc.forceReconnectAsync();
                future.get(10, TimeUnit.SECONDS); // well before the minute is up
                connecting.join(10_000);
                assertFalse(connecting.isAlive(), "the connect returned");
                assertNull(connectFailure.get());
                assertEquals(Connection.Status.CONNECTED, nc.getStatus());
                assertEquals(s.getURI(), nc.getConnectedUrl());
            }
        }
        finally {
            nc.close();
            connecting.join(10_000);
        }
    }

    @Test
    public void testAnInterruptDuringTheWaitOfAConnectEndsTheConnect() throws Exception {
        // a connect with reconnect on connect runs its reconnect on the caller's thread: an interrupt during the wait
        // between rounds ends it at once, and the connection the caller never gets is closed. The server is named by
        // its address, so no name lookup ends it instead. The listener's events hand the test the connection
        CountDownLatch asked = new CountDownLatch(1);
        ListenerForTesting listener = new ListenerForTesting();
        Options options = options(listener, "nats://127.0.0.1:" + nextPort())
            .maxReconnects(-1)
            .reconnectDelayHandler(aMinute(asked))
            .build();
        AtomicReference<Throwable> connectFailure = new AtomicReference<>();
        Thread connecting = new Thread(() -> {
            try {
                Nats.connectReconnectOnConnect(options);
            }
            catch (Throwable t) {
                connectFailure.set(t);
            }
        });
        connecting.start();
        try {
            assertTrue(asked.await(10, TimeUnit.SECONDS), "the connect reconnects, and a minute's wait follows");
            connecting.interrupt();
            connecting.join(5000);
            assertFalse(connecting.isAlive(), "the interrupt ended the connect");
            assertInstanceOf(InterruptedException.class, connectFailure.get());

            assertTrue(eventually(5000, () -> listener.getLastEventConnection() != null), "a failed attempt's event");
            NatsConnection nc = (NatsConnection) listener.getLastEventConnection();
            assertEquals(Connection.Status.CLOSED, nc.getStatus());
            assertFalse(nc.isDisconnecting(), "close() ran to its end");
        }
        finally {
            Connection nc = listener.getLastEventConnection();
            if (nc != null) {
                nc.close();
            }
            connecting.join(10_000);
        }
    }
}
