// Copyright 2015-2018 The NATS Authors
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
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.Placement;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static io.nats.client.utils.TestBase.*;
import static org.junit.jupiter.api.Assertions.*;

public class DrainTests {

    @SuppressWarnings("resource")
    @Test
    public void testCloseOnDrainFailure() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false)) {
            final Connection nc = standardConnection(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());

            nc.subscribe("draintest");
            nc.flush(Duration.ofSeconds(1)); // Get the sub to the server, so drain has things to do

            ts.shutdown(); // shut down the server to fail drain and subsequent close

            assertThrows(Exception.class, () -> nc.drain(Duration.ofSeconds(1)));
        }
    }

    @Test
    public void testSimpleSubDrain() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            Subscription sub = subCon.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null); // publish 2
            pubCon.flush(Duration.ofSeconds(1));

            Message msg = sub.nextMessage(Duration.ofSeconds(1)); // read 1
            assertNotNull(msg);

            subCon.flush(Duration.ofSeconds(1));
            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofSeconds(1));

            msg = sub.nextMessage(Duration.ofSeconds(1)); // read the second one, should be there because we drained
            assertNotNull(msg);

            assertTrue(tracker.get(1, TimeUnit.SECONDS));
            assertFalse(sub.isActive());
            assertEquals(((NatsConnection) subCon).getConsumerCount(), 0);
        }
    }

    @Test
    public void testSubDrainTimeoutReportsFailureAfterCleanup() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             NatsConnection nc = (NatsConnection) Nats.connect(ts.getURI())) {
            Subscription sub = nc.subscribe("draintest");
            nc.publish("draintest", null);
            nc.flush(Duration.ofSeconds(5));
            assertEquals(1, sub.getPendingMessageCount());

            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofMillis(100));

            assertFalse(tracker.get(5, TimeUnit.SECONDS), "An unread message must make the drain time out");
            assertFalse(sub.isActive());
            assertEquals(-1, sub.getPendingMessageCount(), "Cleanup must still invalidate the queue");
            assertEquals(0, nc.getConsumerCount());
        }
    }

    @Test
    public void testEmptySubDrainReportsSuccessAfterCleanup() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             NatsConnection nc = (NatsConnection) Nats.connect(ts.getURI())) {
            Subscription sub = nc.subscribe("draintest");

            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofSeconds(5));

            assertTrue(tracker.get(5, TimeUnit.SECONDS));
            assertFalse(sub.isActive());
            assertEquals(-1, sub.getPendingMessageCount());
            assertEquals(0, nc.getConsumerCount());
        }
    }

    @Test
    public void testSimpleDispatchDrain() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                count.incrementAndGet();
                sleep(2000); // go slow so the main app can drain us
            });
            d.subscribe("draintest");
            d.subscribe("draintest", (msg) -> { count.incrementAndGet(); });
            subCon.flush(Duration.ofSeconds(5)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));
            subCon.flush(Duration.ofSeconds(1));

            // Drain will unsub the dispatcher, only messages that already arrived
            // are there
            CompletableFuture<Boolean> tracker = d.drain(Duration.ofSeconds(8));

            assertTrue(tracker.get(10, TimeUnit.SECONDS)); // wait for the drain to complete
            assertEquals(count.get(), 4); // Should get both, two times.
            assertFalse(d.isActive());
            assertEquals(((NatsConnection) subCon).getConsumerCount(), 0);
        }
    }

    @Test
    public void testSimpleConnectionDrain() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                count.incrementAndGet();
                sleep(500); // go slow so the main app can drain us
            });
            d.subscribe("draintest");

            Subscription sub = subCon.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));

            subCon.flush(Duration.ofSeconds(1));
            sleep(500); // give the msgs time to get to subCon

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(5));

            Message msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);
            msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);

            assertTrue(tracker.get(2, TimeUnit.SECONDS));
            assertTrue(((NatsConnection) subCon).isDrained());
            assertEquals(count.get(), 2); // Should get both
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    @Test
    public void testConnectionDrainWithZeroTimeout() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                count.incrementAndGet();
                sleep(500); // go slow so the main app can drain us
            });
            d.subscribe("draintest");

            Subscription sub = subCon.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));

            subCon.flush(Duration.ofSeconds(1));
            sleep(500); // give the msgs time to get to subCon

            CompletableFuture<Boolean> tracker = subCon.drain(null);

            Message msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);
            msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);

            assertTrue(tracker.get(2, TimeUnit.SECONDS));
            assertTrue(((NatsConnection) subCon).isDrained());
            assertEquals(count.get(), 2); // Should get both
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    @Test
    public void testDrainWithZeroTimeout() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            Subscription sub = subCon.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null); // publish 2
            pubCon.flush(Duration.ofSeconds(1));

            Message msg = sub.nextMessage(Duration.ofSeconds(1)); // read 1
            assertNotNull(msg);

            subCon.flush(Duration.ofSeconds(1));
            CompletableFuture<Boolean> tracker = sub.drain(Duration.ZERO);

            msg = sub.nextMessage(Duration.ofSeconds(1)); // read the second one, should be there because we drained
            assertNotNull(msg);

            assertTrue(tracker.get(1, TimeUnit.SECONDS));
            assertFalse(sub.isActive());
        }
    }

    @Test
    public void testSubDuringDrainThrows() {
        assertThrows(IllegalStateException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer(false);
                 Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
                 Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
                assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
                assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

                subCon.subscribe("draintest");
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

                pubCon.publish("draintest", null);
                pubCon.publish("draintest", null);
                pubCon.flush(Duration.ofSeconds(1));

                subCon.flush(Duration.ofSeconds(1));

                CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(500));

                // Try to subscribe while we are draining the sub
                subCon.subscribe("another"); // Should throw
                assertTrue(tracker.get(1000, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    public void testCreateDispatcherDuringDrainThrows() {
        assertThrows(IllegalStateException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer(false);
                 Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
                 Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
                assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
                assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

                subCon.subscribe("draintest");
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

                pubCon.publish("draintest", null);
                pubCon.publish("draintest", null);
                pubCon.flush(Duration.ofSeconds(1));

                subCon.flush(Duration.ofSeconds(1));

                CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(500));

                subCon.createDispatcher((msg) -> {
                });
                assertTrue(tracker.get(1000, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    public void testUnsubDuringDrainIsNoop() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                count.incrementAndGet();
                sleep(1000); // go slow so the main app can drain us
            });
            d.subscribe("draintest");

            Subscription sub = subCon.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));

            subCon.flush(Duration.ofSeconds(1));
            sleep(500); // give the msgs time to get to subCon

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(5));

            sleep(1000); // give the drain time to get started

            sub.unsubscribe();
            d.unsubscribe("draintest");

            Message msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);
            msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);

            assertTrue(tracker.get(2, TimeUnit.SECONDS));
            assertEquals(count.get(), 2); // Should get both
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    @Test
    public void testDrainInMessageHandler() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            AtomicReference<Dispatcher> dispatcher = new AtomicReference<>();
            AtomicReference<CompletableFuture<Boolean>> tracker = new AtomicReference<>();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                count.incrementAndGet();
                tracker.set(dispatcher.get().drain(Duration.ofSeconds(1)));
            });
            d.subscribe("draintest");
            dispatcher.set(d);
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));

            subCon.flush(Duration.ofSeconds(1));
            sleep(500); // give the msgs time to get to subCon

            assertTrue(tracker.get().get(5, TimeUnit.SECONDS)); // wait for the drain to complete
            assertEquals(count.get(), 2); // Should get both
            assertFalse(d.isActive());
            assertEquals(((NatsConnection) subCon).getConsumerCount(), 0);
        }
    }

    @Test
    public void testDrainFutureMatches() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                count.incrementAndGet();
                sleep(500); // go slow so the main app can drain us
            });
            d.subscribe("draintest");

            Subscription sub = subCon.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));

            subCon.flush(Duration.ofSeconds(1));
            sleep(500); // give the msgs time to get to subCon

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(5));

            assertSame(tracker, sub.drain(Duration.ZERO));
            assertSame(tracker, sub.drain(Duration.ZERO));
            assertSame(tracker, d.drain(Duration.ZERO));
            assertSame(tracker, d.drain(Duration.ZERO));
            assertSame(tracker, subCon.drain(Duration.ZERO));
            assertSame(tracker, subCon.drain(Duration.ZERO));

            Message msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);
            msg = sub.nextMessage(Duration.ofSeconds(1));
            assertNotNull(msg);

            assertTrue(tracker.get(2, TimeUnit.SECONDS));
            assertEquals(count.get(), 2); // Should get both
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    @Test
    public void testFirstTimeRequestReplyDuringDrain() {
        assertThrows(IllegalStateException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer(false);
                 Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
                 Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
                assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
                assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

                Subscription sub = subCon.subscribe("draintest");
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

                Dispatcher d = pubCon.createDispatcher((msg) -> {
                    pubCon.publish(msg.getReplyTo(), null);
                });
                d.subscribe("reply");
                pubCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

                pubCon.publish("draintest", null);
                pubCon.publish("draintest", null);
                pubCon.flush(Duration.ofSeconds(1));

                CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(500));

                Message msg = sub.nextMessage(Duration.ofSeconds(1)); // read 1
                assertNotNull(msg);

                CompletableFuture<Message> response = subCon.request("reply", null);
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server
                assertNotNull(response.get(200, TimeUnit.SECONDS));

                msg = sub.nextMessage(Duration.ofSeconds(1)); // read 1
                assertNotNull(msg);

                assertTrue(tracker.get(500, TimeUnit.SECONDS)); // wait for the drain to complete
                assertSame(Connection.Status.CLOSED, subCon.getStatus());
            }
        });
    }

    @Test
    public void testRequestReplyDuringDrain() {
        assertThrows(IllegalStateException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer(false);
                 Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
                 Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
                assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
                assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

                Subscription sub = subCon.subscribe("draintest");
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

                Dispatcher d = pubCon.createDispatcher((msg) -> {
                    pubCon.publish(msg.getReplyTo(), null);
                });
                d.subscribe("reply");
                pubCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

                pubCon.publish("draintest", null);
                pubCon.publish("draintest", null);
                pubCon.flush(Duration.ofSeconds(1));

                CompletableFuture<Message> response = subCon.request("reply", null);
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server
                assertNotNull(response.get(1, TimeUnit.SECONDS));

                CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(1));

                Message msg = sub.nextMessage(Duration.ofSeconds(1)); // read 1
                assertNotNull(msg);

                response = subCon.request("reply", null);
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server
                assertNotNull(response.get(200, TimeUnit.SECONDS));

                msg = sub.nextMessage(Duration.ofSeconds(1)); // read 1
                assertNotNull(msg);

                assertTrue(tracker.get(500, TimeUnit.SECONDS)); // wait for the drain to complete
                assertSame(Connection.Status.CLOSED, subCon.getStatus());
            }
        });
    }

    @Test
    public void testQueueHandoffWithDrain() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
                Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            final int total = 5_000;
            final Duration sleepBetweenDrains = Duration.ofMillis(250);
            final Duration sleepBetweenMessages = Duration.ofMillis(1);
            final Duration testTimeout = Duration.ofMillis(5 * total * (sleepBetweenDrains.toMillis() + sleepBetweenMessages.toMillis()));
            final Duration waitTimeout = testTimeout.plusSeconds(1);
            AtomicInteger count = new AtomicInteger();
            Instant start = Instant.now();
            Instant now = start;
            Connection working = null;
            NatsDispatcher workingD = null;
            NatsDispatcher drainingD = null;

            Connection draining = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
            assertSame(Connection.Status.CONNECTED, draining.getStatus(), "Connected Status");

            drainingD = (NatsDispatcher) draining.createDispatcher((msg) -> {
                count.incrementAndGet();
            }).subscribe("draintest", "queue");
            draining.flush(Duration.ofSeconds(5));

            Thread pubThread = new Thread(() -> {
                for (int i = 0; i < total; i++) {
                    pubCon.publish("draintest", null);
                    park(sleepBetweenMessages);
                }
                flushConnection(pubCon, Duration.ofSeconds(5));
            });

            pubThread.start();

            while (count.get() < total && Duration.between(start, now).compareTo(testTimeout) < 0) {

                working = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
                assertSame(Connection.Status.CONNECTED, working.getStatus(), "Connected Status");
                workingD = (NatsDispatcher) working.createDispatcher((msg) -> {
                    count.incrementAndGet();
                }).subscribe("draintest", "queue");
                working.flush(Duration.ofSeconds(5));

                park(sleepBetweenDrains);

                CompletableFuture<Boolean> tracker = draining.drain(testTimeout);

                assertTrue(tracker.get(waitTimeout.toMillis(), TimeUnit.MILLISECONDS)); // wait for the drain to complete
                assertTrue(drainingD.isDrained());
                assertTrue(((NatsConnection) draining).isDrained());
                draining.close(); // no op, but ide wants this for auto-closable

                draining = working;
                drainingD = workingD;
                now = Instant.now();
            }

            draining.close();
            pubThread.join();

            assertEquals(total, count.get());
        }
    }

    @Test
    public void testDrainWithLotsOfMessages() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            int total = 1000;
            Subscription sub = subCon.subscribe("draintest");

            sub.setPendingLimits(5 * total, -1);
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            // Sub should cache them in the pending queue
            for (int i = 0; i < total; i++) {
                pubCon.publish("draintest", null);
                sleep(1); // use a nice stead pace to avoid slow consumers
            }
            try {
                pubCon.flush(Duration.ofSeconds(5));
            } catch (Exception ignored) {}

            Message msg = sub.nextMessage(Duration.ofSeconds(1)); // read 1
            assertNotNull(msg);
            subCon.flush(Duration.ofSeconds(1));

            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofSeconds(10));

            for (int i = 1; i < total; i++) { // we read 1 so start there
                msg = sub.nextMessage(Duration.ofSeconds(1)); // read the second one, should be there because we drained
                assertNotNull(msg);
            }

            assertTrue(tracker.get(5, TimeUnit.SECONDS));
            assertFalse(sub.isActive());
            assertEquals(((NatsConnection) subCon).getConsumerCount(), 0);
        }
    }

    @Test
    public void testSlowAsyncDuringDrainCanFinishIfTime() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                try {
                    Thread.sleep(1500); // go slow so the main app can drain us
                } catch (Exception e) {
                    assertNull(e);
                }

                if (!Thread.interrupted()) {
                    count.incrementAndGet();
                }
            });
            d.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));

            subCon.flush(Duration.ofSeconds(1));
            sleep(500); // give the msgs time to get to subCon

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(4));

            assertTrue(tracker.get(10, TimeUnit.SECONDS));
            assertTrue(((NatsConnection) subCon).isDrained());
            assertEquals(count.get(), 2); // Should get both
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    @Test
    public void testSlowAsyncDuringDrainCanBeInterrupted() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).errorListener(listener).maxReconnects(0).build());
             Connection pubCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
            assertSame(Connection.Status.CONNECTED, pubCon.getStatus(), "Connected Status");

            AtomicInteger count = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher((msg) -> {
                try {
                    Thread.sleep(3000); // go slow so the main app can drain us
                } catch (Exception e) {
                    assertNull(e);
                }

                if (!Thread.interrupted()) {
                    count.incrementAndGet();
                }
            });
            d.subscribe("draintest");
            subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

            pubCon.publish("draintest", null);
            pubCon.publish("draintest", null);
            pubCon.flush(Duration.ofSeconds(1));

            subCon.flush(Duration.ofSeconds(1));
            sleep(500); // give the msgs time to get to subCon

            assertEquals(0, listener.getExceptionCount());
            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(2));

            assertFalse(tracker.get(10, TimeUnit.SECONDS));
            assertFalse(((NatsConnection) subCon).isDrained());
            assertEquals(0, listener.getExceptionCount()); // Don't throw during drain from reader
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    @Test
    public void testThrowIfCantFlush() {
        assertThrows(TimeoutException.class, () -> {
            ListenerForTesting listener = new ListenerForTesting();
            try (NatsTestServer ts = new NatsTestServer(false);
                    Connection subCon = Nats.connect(new Options.Builder().connectionListener(listener).server(ts.getURI()).build())) {
                assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");
                subCon.flush(Duration.ofSeconds(1)); // Get the sub to the server

                listener.prepForStatusChange(Events.DISCONNECTED);
                ts.close(); // make the drain flush fail
                listener.waitForStatusChange(2, TimeUnit.SECONDS); // make sure the connection is down
                subCon.drain(Duration.ofSeconds(1)); //should throw
            }
        });
    }

    @Test
    public void testThrowIfClosing() {
        assertThrows(IllegalStateException.class, () -> {
            try (NatsTestServer ts = new NatsTestServer(false);
                    Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
                assertSame(Connection.Status.CONNECTED, subCon.getStatus(), "Connected Status");

                subCon.close();
                subCon.drain(Duration.ofSeconds(1));
            }
        });
    }

    private static final String PLAIN_CONF = "src/test/resources/cluster_plain.conf";

    private static String[] clusterInserts(int listen, int route) {
        return new String[]{
            "cluster {",
            "name: drainCluster",
            "listen: localhost:" + listen,
            "routes = [",
            "nats-route://localhost:" + route,
            "]",
            "}"
        };
    }

    // a message published on each side reaches the other side, so interest has crossed the route both ways
    private static void waitForRoute(Connection ncA, Connection ncB) throws Exception {
        Subscription onA = ncA.subscribe("drain.probe.a");
        Subscription onB = ncB.subscribe("drain.probe.b");
        ncA.flush(Duration.ofSeconds(2));
        ncB.flush(Duration.ofSeconds(2));
        boolean aGot = false;
        boolean bGot = false;
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!(aGot && bGot) && System.nanoTime() < end) {
            ncB.publish("drain.probe.a", null);
            ncA.publish("drain.probe.b", null);
            aGot |= onA.nextMessage(Duration.ofMillis(100)) != null;
            bGot |= onB.nextMessage(Duration.ofMillis(100)) != null;
        }
        assertTrue(aGot && bGot, "the route between the servers formed");
        onA.unsubscribe();
        onB.unsubscribe();
        ncA.flush(Duration.ofSeconds(2));
        ncB.flush(Duration.ofSeconds(2));
    }

    private static boolean eventually(long millis, BooleanSupplier condition) {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) {
                return false;
            }
            sleep(20);
        }
        return true;
    }

    // waits for the latch, so a handler can hold its dispatcher while more messages wait behind it
    private static void await(CountDownLatch latch) {
        try {
            //noinspection ResultOfMethodCallIgnored
            latch.await(30, TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // The server of a draining connection goes away while a handler is busy and more messages wait behind it; a server
    // in lame duck mode closes its clients the same way. The connection is not reconnected, although another server of
    // the cluster is up and reconnecting is not limited, as in the other NATS clients. Publishing stops at once, so what
    // the handler publishes after the loss throws instead of being queued on a dead connection, and the messages already
    // received are still handed to the handler. Then the connection closes and the drain completes with false: its last
    // flush cannot complete without a connection.
    @Test
    public void testDrainHandsReceivedMessagesToHandlersWhenTheConnectionIsLost() throws Exception {
        int portA = NatsTestServer.nextPort();
        int portB = NatsTestServer.nextPort();
        int clusterA = NatsTestServer.nextPort();
        int clusterB = NatsTestServer.nextPort();
        ListenerForTesting listener = new ListenerForTesting();
        CountDownLatch lost = new CountDownLatch(1);
        try (NatsTestServer tsA = new NatsTestServer(PLAIN_CONF, clusterInserts(clusterA, clusterB), portA, false);
             NatsTestServer tsB = new NatsTestServer(PLAIN_CONF, clusterInserts(clusterB, clusterA), portB, false);
             Connection pub = Nats.connect(tsB.getURI());
             Connection subCon = Nats.connect(new Options.Builder()
                 .servers(new String[]{tsA.getURI(), tsB.getURI()}).noRandomize()
                 .reconnectWait(Duration.ofMillis(100)).maxReconnects(-1)
                 .connectionListener(listener).errorListener(listener).build())) {
            assertEquals(portA, subCon.getServerInfo().getPort());

            int count = 20;
            AtomicInteger handled = new AtomicInteger();
            AtomicInteger publishRefused = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher(m -> {
                await(lost); // the first message holds the handler until the connection is lost
                handled.incrementAndGet();
                try {
                    subCon.publish("drain.acks", null);
                }
                catch (IllegalStateException e) {
                    publishRefused.incrementAndGet();
                }
            });
            d.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));
            waitForRoute(subCon, pub);

            for (int i = 0; i < count; i++) {
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000, () -> d.getPendingMessageCount() == count - 1),
                "one message in the handler and the others behind it, pending " + d.getPendingMessageCount());

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(20)); // returns after the initial flush
            listener.prepForStatusChange(Events.DISCONNECTED);
            tsA.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS), "the connection notices the loss");
            assertSame(Connection.Status.DISCONNECTED, subCon.getStatus(), "not closed while the handler has messages");
            lost.countDown();

            assertFalse(tracker.get(15, TimeUnit.SECONDS), "the drain completes with false");
            assertEquals(count, handled.get(), "every message received before the loss reaches the handler");
            assertEquals(count, publishRefused.get(), "every publish after the loss throws");
            assertEquals(0, listener.getEventCount(Events.RECONNECTED));
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
        finally {
            lost.countDown();
        }
    }

    // The form of testDrainHandsReceivedMessagesToHandlersWhenTheConnectionIsLost for a subscription without a
    // dispatcher: after the loss, nextMessage still returns the messages the subscription received, and the drain closes
    // the connection once they are read, without waiting out its timeout for a reconnect.
    @Test
    public void testDrainHandsReceivedMessagesToNextMessageWhenTheConnectionIsLost() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection pub = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(-1).reconnectWait(Duration.ofMillis(100))
                 .connectionListener(listener).errorListener(listener).build())) {
            Subscription sub = subCon.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));
            int count = 10;
            for (int i = 0; i < count; i++) {
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000, () -> sub.getPendingMessageCount() == count),
                "every message reaches the subscription, pending " + sub.getPendingMessageCount());

            long start = System.nanoTime();
            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(30)); // returns after the initial flush
            listener.prepForStatusChange(Events.DISCONNECTED);
            ts.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS), "the connection notices the loss");
            assertSame(Connection.Status.DISCONNECTED, subCon.getStatus(), "not closed while messages are unread");
            for (int i = 0; i < count; i++) {
                assertNotNull(sub.nextMessage(Duration.ofSeconds(1)), "message " + i + " is returned after the loss");
            }

            assertFalse(tracker.get(10, TimeUnit.SECONDS), "the drain completes with false once the messages are read");
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsedMillis < 20000, "the drain does not wait out its timeout, took " + elapsedMillis + " ms");
            assertEquals(0, listener.getEventCount(Events.RECONNECTED));
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    // The connection of a drain is lost while a handler is busy and messages wait behind it. Whatever the timeout and the
    // reconnect options, the connection is not reconnected: the received messages are handled, then the connection
    // closes and the drain ends with false, instead of waiting for a reconnect or for a PONG that cannot come.
    private static void _testDrainEndsAfterTheConnectionIsLost(Duration drainTimeout, int maxReconnects) throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        CountDownLatch lost = new CountDownLatch(1);
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection pub = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(maxReconnects).reconnectWait(Duration.ofMillis(100))
                 .connectionListener(listener).errorListener(listener).build())) {
            int count = 20;
            AtomicInteger handled = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher(m -> {
                await(lost);
                handled.incrementAndGet();
            });
            d.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));
            for (int i = 0; i < count; i++) {
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000, () -> d.getPendingMessageCount() == count - 1),
                "one message in the handler and the others behind it, pending " + d.getPendingMessageCount());

            CompletableFuture<Boolean> tracker = subCon.drain(drainTimeout);
            listener.prepForStatusChange(Events.DISCONNECTED);
            ts.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS), "the connection notices the loss");
            lost.countDown();

            assertFalse(tracker.get(10, TimeUnit.SECONDS), "the drain ends with false once the messages are handled");
            assertEquals(count, handled.get(), "every message received before the loss reaches the handler");
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
        finally {
            lost.countDown();
        }
    }

    @Test
    public void testDrainWithoutTimeoutEndsAfterTheConnectionIsLost() throws Exception {
        _testDrainEndsAfterTheConnectionIsLost(Duration.ZERO, 0);
    }

    @Test
    public void testDrainWithTimeoutEndsAfterTheConnectionIsLost() throws Exception {
        _testDrainEndsAfterTheConnectionIsLost(Duration.ofSeconds(60), 0);
    }

    // with unlimited reconnects, a drain without a timeout whose server never comes back used to wait for ever
    @Test
    public void testDrainWithoutTimeoutEndsAfterTheConnectionIsLostWithUnlimitedReconnects() throws Exception {
        _testDrainEndsAfterTheConnectionIsLost(Duration.ZERO, -1);
    }

    // The timeout of a drain is one budget, counted from the drain() call: the initial flush waits for a reconnect
    // here and uses part of it. The backlog takes longer than the budget, so the drain ends at the timeout with false;
    // it does not run past the timeout, skip its last flush and report true.
    @Test
    public void testDrainTimeoutCountsFromTheDrainCall() throws Exception {
        int port = NatsTestServer.nextPort();
        NatsTestServer ts = new NatsTestServer(port, false);
        try (Connection pub = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(-1).reconnectWait(Duration.ofMillis(100)).build())) {
            subCon.createDispatcher(m -> sleep(100)).subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));
            for (int i = 0; i < 70; i++) { // 7 seconds of handler work
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            sleep(300); // the backlog reaches subCon
            ts.shutdown(true);

            ExecutorService es = Executors.newSingleThreadExecutor();
            try {
                long start = System.nanoTime();
                Future<CompletableFuture<Boolean>> call = es.submit(() -> subCon.drain(Duration.ofSeconds(5)));
                sleep(3000);
                ts = new NatsTestServer(port, false); // the initial flush completes after the reconnect
                CompletableFuture<Boolean> tracker = call.get(10, TimeUnit.SECONDS);
                assertFalse(tracker.get(10, TimeUnit.SECONDS));
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue(elapsedMillis < 6000, "the drain ends at its timeout, took " + elapsedMillis + " ms");
            }
            finally {
                es.shutdownNow();
            }
        }
        finally {
            ts.close();
        }
    }

    // A timeout too long to count in nanoseconds is a drain without a limit. Working the drain's budget out from it
    // threw an ArithmeticException after the drain had started, which left the connection draining with its future open.
    @Test
    public void testDrainWithATimeoutTooLongForNanoseconds() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection nc = Nats.connect(ts.getURI())) {
            nc.subscribe("drain.work");
            nc.flush(Duration.ofSeconds(2));

            CompletableFuture<Boolean> tracker = nc.drain(Duration.ofSeconds(Long.MAX_VALUE));
            assertTrue(tracker.get(10, TimeUnit.SECONDS));
            assertSame(Connection.Status.CLOSED, nc.getStatus());
        }
    }

    // drain() is called while the connection reconnects. The reconnect gives up, the connection closes, and the
    // initial flush of drain() fails then, instead of waiting for a connection that is never coming back.
    @Test
    public void testDrainDuringReconnectEndsWhenTheReconnectGivesUp() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(3).reconnectWait(Duration.ofMillis(200))
                 .connectionListener(listener).errorListener(listener).build())) {
            subCon.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));

            listener.prepForStatusChange(Events.DISCONNECTED);
            ts.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));

            ExecutorService es = Executors.newSingleThreadExecutor();
            try {
                Future<?> call = es.submit(() -> subCon.drain(Duration.ZERO));
                ExecutionException ee = assertThrows(ExecutionException.class, () -> call.get(10, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, ee.getCause());
                assertSame(Connection.Status.CLOSED, subCon.getStatus());
            }
            finally {
                es.shutdownNow();
            }
        }
    }

    // A second drain() during the first returns the first's future. When the initial flush of the first fails, that
    // future completes with false, so the second caller is not left waiting on it.
    @Test
    public void testDrainFutureCompletesWhenTheInitialFlushFails() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer(false);
             NatsConnection subCon = (NatsConnection) Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(3).reconnectWait(Duration.ofMillis(200))
                 .connectionListener(listener).errorListener(listener).build())) {
            subCon.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));

            listener.prepForStatusChange(Events.DISCONNECTED);
            ts.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));

            ExecutorService es = Executors.newSingleThreadExecutor();
            try {
                Future<?> first = es.submit(() -> subCon.drain(Duration.ZERO));
                assertTrue(eventually(5000, subCon::isDraining), "the first drain started");
                CompletableFuture<Boolean> second = subCon.drain(Duration.ZERO);

                ExecutionException ee = assertThrows(ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, ee.getCause());
                assertFalse(second.get(5, TimeUnit.SECONDS), "the second caller's future completes with false");
            }
            finally {
                es.shutdownNow();
            }
        }
    }

    // drain() fails before its initial flush: it is called while the connection reconnects, with the outgoing queue full
    // of what the application published meanwhile, so it cannot queue its UNSUB and throws. The connection closes and
    // the future of the drain completes with false, so a second drain() caller, which got that future, is not left
    // waiting on it.
    @Test
    public void testDrainFutureCompletesWhenDrainThrowsBeforeItsFlush() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer(false);
             NatsConnection subCon = (NatsConnection) Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(-1).reconnectWait(Duration.ofMillis(200))
                 .maxMessagesInOutgoingQueue(10).writeQueuePushTimeout(Duration.ofSeconds(2))
                 .connectionListener(listener).errorListener(listener).build())) {
            subCon.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));

            listener.prepForStatusChange(Events.DISCONNECTED);
            ts.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));
            for (int i = 0; i < 10; i++) {
                subCon.publish("drain.out", null); // fills the outgoing queue
            }

            ExecutorService es = Executors.newSingleThreadExecutor();
            try {
                Future<?> first = es.submit(() -> subCon.drain(Duration.ZERO));
                assertTrue(eventually(5000, subCon::isDraining), "the first drain started");
                CompletableFuture<Boolean> second = subCon.drain(Duration.ZERO);

                ExecutionException ee = assertThrows(ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
                assertInstanceOf(IllegalStateException.class, ee.getCause());
                assertFalse(second.get(5, TimeUnit.SECONDS), "the second caller's future completes with false");
                assertSame(Connection.Status.CLOSED, subCon.getStatus());
            }
            finally {
                es.shutdownNow();
            }
        }
    }

    // drain() is called while the connection reconnects, and the server comes back. The drain completes on the new
    // connection.
    @Test
    public void testDrainDuringReconnectCompletesWhenTheServerComesBack() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        int port = NatsTestServer.nextPort();
        NatsTestServer ts = new NatsTestServer(port, false);
        try (Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(-1).reconnectWait(Duration.ofMillis(100))
                 .connectionListener(listener).errorListener(listener).build())) {
            subCon.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));

            listener.prepForStatusChange(Events.DISCONNECTED);
            ts.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS));

            ExecutorService es = Executors.newSingleThreadExecutor();
            try {
                Future<CompletableFuture<Boolean>> call = es.submit(() -> subCon.drain(Duration.ofSeconds(20)));
                sleep(500);
                ts = new NatsTestServer(port, false);
                assertTrue(call.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS));
                assertSame(Connection.Status.CLOSED, subCon.getStatus());
            }
            finally {
                es.shutdownNow();
            }
        }
        finally {
            ts.close();
        }
    }

    // A drain whose connection closes while it waits for its consumers ends then with false, instead of waiting for
    // consumers that can no longer drain: the dispatcher still holds messages its handler did not get to, and the
    // subscription a message nobody read. The executor is the application's, so the close does not interrupt the
    // drain's wait, as the shutdown of the connection's own executor would.
    @Test
    public void testDrainEndsWhenTheConnectionClosesWhileItWaitsForItsConsumers() throws Exception {
        ExecutorService userExecutor = Executors.newCachedThreadPool();
        CountDownLatch release = new CountDownLatch(1);
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection pub = Nats.connect(ts.getURI());
             NatsConnection subCon = (NatsConnection) Nats.connect(new Options.Builder().server(ts.getURI())
                 .executor(userExecutor).build())) {
            Subscription sub = subCon.subscribe("drain.unread");
            Dispatcher d = subCon.createDispatcher(m -> await(release));
            d.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));
            pub.publish("drain.unread", null);
            for (int i = 0; i < 3; i++) {
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000, () -> sub.getPendingMessageCount() == 1 && d.getPendingMessageCount() == 2),
                "the messages reach subCon");

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ZERO);
            subCon.close(false, false);

            assertFalse(tracker.get(5, TimeUnit.SECONDS), "the drain ends with false when the connection closes");
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
        finally {
            release.countDown();
            userExecutor.shutdownNow();
        }
    }

    // A drain reports true only when its last flush completed. Here the server answers the PING of the drain's initial
    // flush and no PING after it: the subscription drains at once, the last flush gets no PONG, and the drain ends at
    // its timeout with false.
    @Test
    public void testDrainIsFalseWhenItsLastFlushGetsNoPong() throws Exception {
        NatsServerProtocolMock.Customizer customizer = (ts, r, w) -> {
            boolean unsubSeen = false;
            boolean answer = true;
            try {
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("UNSUB")) {
                        unsubSeen = true;
                    }
                    else if (line.startsWith("PING")) {
                        if (answer) {
                            w.write("PONG\r\n");
                            w.flush();
                        }
                        answer = !unsubSeen; // the PING after the UNSUB is the drain's initial flush
                    }
                }
            }
            catch (IOException e) {
                // the client closed the connection
            }
        };
        try (NatsServerProtocolMock ts = new NatsServerProtocolMock(customizer);
             Connection nc = Nats.connect(new Options.Builder().server(ts.getNatsLocalhostUri()).maxReconnects(0).build())) {
            nc.subscribe("drain.work");
            nc.flush(Duration.ofSeconds(2));

            long start = System.nanoTime();
            CompletableFuture<Boolean> tracker = nc.drain(Duration.ofSeconds(3));
            assertFalse(tracker.get(10, TimeUnit.SECONDS), "the drain whose last flush got no PONG completes with false");
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsedMillis >= 2000, "the last flush waits for its PONG within the timeout, took " + elapsedMillis + " ms");
            assertSame(Connection.Status.CLOSED, nc.getStatus());
        }
    }

    // The connection is lost after drain() started and before its initial flush: the server closes the connection when
    // it reads the first UNSUB, while drain() is still queueing the UNSUBs of many subscriptions. No reconnect follows a
    // loss during a drain, so the initial flush does not wait for one, even without a timeout: drain() closes the
    // connection and throws a TimeoutException, and its future completes with false.
    @Test
    public void testDrainEndsWhenTheConnectionIsLostBeforeItsInitialFlush() throws Exception {
        NatsServerProtocolMock.Customizer customizer = (ts, r, w) -> {
            try {
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("UNSUB")) {
                        w.close(); // closes the socket
                        return;
                    }
                    if (line.startsWith("PING")) {
                        w.write("PONG\r\n");
                        w.flush();
                    }
                }
            }
            catch (IOException e) {
                // the client closed the connection
            }
        };
        ExecutorService es = Executors.newSingleThreadExecutor();
        try (NatsServerProtocolMock ts = new NatsServerProtocolMock(customizer);
             NatsConnection nc = (NatsConnection) Nats.connect(new Options.Builder().server(ts.getNatsLocalhostUri())
                 .maxReconnects(-1).maxMessagesInOutgoingQueue(1_000_000).build())) {
            for (int i = 0; i < 20_000; i++) {
                nc.subscribe("drain.work." + i);
            }
            nc.flush(Duration.ofSeconds(10));

            Future<CompletableFuture<Boolean>> call = es.submit(() -> nc.drain(Duration.ZERO));
            ExecutionException ee = assertThrows(ExecutionException.class, () -> call.get(10, TimeUnit.SECONDS));
            assertInstanceOf(TimeoutException.class, ee.getCause());
            assertFalse(nc.draining.get().get(5, TimeUnit.SECONDS), "the future completes with false");
            assertSame(Connection.Status.CLOSED, nc.getStatus());
        }
        finally {
            es.shutdownNow();
        }
    }

    // a server of a three server JetStream cluster, tagged drain-<name> so a stream can be placed on it
    private static String[] jsClusterInserts(String cluster, String name, int listen, int route1, int route2) throws IOException {
        return new String[]{
            "jetstream {",
            "    store_dir=" + tempJsStoreDir(),
            "}",
            "server_name=" + cluster + "_" + name,
            "server_tags: [\"drain-" + name + "\"]",
            "cluster {",
            "  name: " + cluster,
            "  listen: 127.0.0.1:" + listen,
            "  routes: [",
            "    nats-route://127.0.0.1:" + route1,
            "    nats-route://127.0.0.1:" + route2,
            "  ]",
            "}"
        };
    }

    private static ConsumerInfo consumerInfoOrNull(JetStreamManagement jsm, String stream, String durable) {
        try {
            return jsm.getConsumerInfo(stream, durable);
        }
        catch (Exception e) {
            return null;
        }
    }

    // The JetStream form of testDrainHandsReceivedMessagesToHandlersWhenTheConnectionIsLost: the handler acknowledges the
    // messages of a push consumer. The stream and its consumer live on server B; the draining connection is on server A,
    // which goes away during the drain. The messages already received still reach the handler, but every ack() throws,
    // so none of them is acknowledged: the consumer, seen from server B, still has every message pending, to be delivered
    // again after the ack wait.
    @Test
    public void testDrainDoesNotAckJetStreamMessagesWhenTheConnectionIsLost() throws Exception {
        int portA = NatsTestServer.nextPort();
        int portB = NatsTestServer.nextPort();
        int portC = NatsTestServer.nextPort();
        int listenA = NatsTestServer.nextPort();
        int listenB = NatsTestServer.nextPort();
        int listenC = NatsTestServer.nextPort();
        String cluster = "drainjs_" + variant();
        ListenerForTesting listener = new ListenerForTesting();
        CountDownLatch lost = new CountDownLatch(1);
        try (NatsTestServer tsA = new NatsTestServer(portA, false, true, null, jsClusterInserts(cluster, "a", listenA, listenB, listenC), null);
             NatsTestServer tsB = new NatsTestServer(portB, false, true, null, jsClusterInserts(cluster, "b", listenB, listenA, listenC), null);
             NatsTestServer tsC = new NatsTestServer(portC, false, true, null, jsClusterInserts(cluster, "c", listenC, listenA, listenB), null);
             Connection ncB = Nats.connect(tsB.getURI());
             Connection subCon = Nats.connect(new Options.Builder()
                 .servers(new String[]{tsA.getURI(), tsB.getURI()}).noRandomize()
                 .reconnectWait(Duration.ofMillis(100)).maxReconnects(-1)
                 .connectionListener(listener).errorListener(listener).build())) {
            assertEquals(portA, subCon.getServerInfo().getPort());

            String stream = "drainjs";
            String subject = "drain.js";
            String durable = "drainer";
            JetStreamManagement jsm = ncB.jetStreamManagement();
            StreamConfiguration sc = StreamConfiguration.builder().name(stream).subjects(subject)
                .storageType(StorageType.Memory).replicas(1)
                .placement(Placement.builder().tags("drain-b").build())
                .build();
            AtomicReference<Exception> streamError = new AtomicReference<>();
            assertTrue(eventually(20000, () -> { // the cluster elects its JetStream leader first
                try {
                    jsm.addStream(sc);
                    return true;
                }
                catch (Exception e) {
                    streamError.set(e);
                    return false;
                }
            }), "the stream is created, last error " + streamError.get());

            int count = 20;
            AtomicInteger handled = new AtomicInteger();
            AtomicInteger ackRefused = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher();
            subCon.jetStream().subscribe(subject, d, m -> {
                await(lost); // the first message holds the handler until the connection is lost
                handled.incrementAndGet();
                try {
                    m.ack();
                }
                catch (IllegalStateException e) {
                    ackRefused.incrementAndGet();
                }
            }, false, PushSubscribeOptions.builder().durable(durable)
                .configuration(ConsumerConfiguration.builder().ackPolicy(AckPolicy.Explicit)
                    .ackWait(Duration.ofSeconds(60)).maxAckPending(1000).build())
                .build());
            subCon.flush(Duration.ofSeconds(2));

            JetStream jsB = ncB.jetStream();
            for (int i = 0; i < count; i++) {
                jsB.publish(subject, null);
            }
            assertTrue(eventually(5000, () -> d.getPendingMessageCount() == count - 1),
                "one message in the handler and the others behind it, pending " + d.getPendingMessageCount());

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(20)); // returns after the initial flush
            listener.prepForStatusChange(Events.DISCONNECTED);
            tsA.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS), "the connection notices the loss");
            lost.countDown();

            assertFalse(tracker.get(15, TimeUnit.SECONDS), "the drain completes with false");
            assertEquals(count, handled.get(), "every message received before the loss reaches the handler");
            assertEquals(count, ackRefused.get(), "every ack() after the loss throws");
            assertEquals(0, listener.getEventCount(Events.RECONNECTED));
            assertSame(Connection.Status.CLOSED, subCon.getStatus());

            AtomicReference<ConsumerInfo> info = new AtomicReference<>();
            assertTrue(eventually(10000, () -> {
                info.set(consumerInfoOrNull(jsm, stream, durable));
                return info.get() != null;
            }), "the consumer info is read from server B");
            assertEquals(count, info.get().getNumAckPending(), "no message is acknowledged, " + info.get());
            assertEquals(0, info.get().getAckFloor().getStreamSequence(), "no message is acknowledged, " + info.get());
        }
        finally {
            lost.countDown();
        }
    }

    // A mock server that answers no PING after an UNSUB, so the flush of a drain gets no PONG; with withMessage, it
    // sends one message to each subscription when it is made.
    private static NatsServerProtocolMock.Customizer noPongAfterUnsub(boolean withMessage) {
        return (ts, r, w) -> {
            boolean unsubSeen = false;
            try {
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("SUB")) {
                        if (withMessage) {
                            String[] parts = line.split(" "); // SUB <subject> <sid>
                            w.write("MSG " + parts[1] + " " + parts[parts.length - 1] + " 0\r\n\r\n");
                            w.flush();
                        }
                    }
                    else if (line.startsWith("UNSUB")) {
                        unsubSeen = true;
                    }
                    else if (line.startsWith("PING") && !unsubSeen) {
                        w.write("PONG\r\n"); // the PING after the UNSUB is the drain's flush, and gets no PONG
                        w.flush();
                    }
                }
            }
            catch (IOException e) {
                // the client closed the connection
            }
        };
    }

    // The timeout of a subscription's drain is one budget, counted from the drain() call, as for the connection's
    // drain. The server answers no PING after the UNSUB, so the drain's flush uses the whole budget, and an unread
    // message keeps the subscription from draining. The drain ends at its timeout with false; it does not wait for the
    // queue for another timeout after the flush.
    @Test
    public void testSubDrainTimeoutCountsFromTheDrainCall() throws Exception {
        try (NatsServerProtocolMock ts = new NatsServerProtocolMock(noPongAfterUnsub(true));
             Connection nc = Nats.connect(new Options.Builder().server(ts.getNatsLocalhostUri())
                 .maxReconnects(0).build())) {
            Subscription sub = nc.subscribe("drain.work");
            nc.flush(Duration.ofSeconds(2));
            assertEquals(1, sub.getPendingMessageCount(), "the message is queued, unread");

            long start = System.nanoTime();
            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofSeconds(2));
            assertFalse(tracker.get(10, TimeUnit.SECONDS), "the drain times out");
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsedMillis >= 1900,
                "the flush waits for its PONG within the timeout, took " + elapsedMillis + " ms");
            assertTrue(elapsedMillis < 3000, "the drain ends at its timeout, took " + elapsedMillis + " ms");
            assertFalse(sub.isActive());
        }
    }

    // The flush of a subscription's drain spends the whole budget, as the server answers no PING after the UNSUB, so
    // the wait for the subscription does not run. The subscription has nothing left: the drain looks at it once more
    // when the budget is spent, and reports true.
    @Test
    public void testSubDrainWhoseBudgetIsSpentLooksAtTheSubscriptionOnceMore() throws Exception {
        try (NatsServerProtocolMock ts = new NatsServerProtocolMock(noPongAfterUnsub(false));
             Connection nc = Nats.connect(new Options.Builder().server(ts.getNatsLocalhostUri())
                 .maxReconnects(0).build())) {
            Subscription sub = nc.subscribe("drain.work");
            nc.flush(Duration.ofSeconds(2));

            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofMillis(500));
            assertTrue(tracker.get(5, TimeUnit.SECONDS), "the subscription has nothing left when the budget is spent");
            assertFalse(sub.isActive());
        }
    }

    // A subscription's drain without a limit, given as null or as a negative timeout, does not wait for a connection
    // before its flush, as before the timeout became one budget; the drain hands over what the subscription holds.
    @Test
    public void testSubDrainWithNullOrNegativeTimeoutDoesNotWaitForAConnection() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        ExecutorService es = Executors.newSingleThreadExecutor();
        try (NatsTestServer ts = new NatsTestServer(false);
             NatsConnection nc = (NatsConnection) Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(-1).reconnectWait(Duration.ofMinutes(1))
                 .connectionListener(listener).errorListener(listener).build())) {
            Subscription subNull = nc.subscribe("drain.null");
            Subscription subNegative = nc.subscribe("drain.negative");
            nc.publish("drain.null", null);
            nc.publish("drain.negative", null);
            nc.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000,
                () -> subNull.getPendingMessageCount() == 1 && subNegative.getPendingMessageCount() == 1),
                "the messages reach the subscriptions");

            listener.prepForStatusChange(Events.DISCONNECTED);
            ts.shutdown(true);
            assertTrue(listener.waitForStatusChange(5, TimeUnit.SECONDS), "the connection notices the loss");
            assertTrue(eventually(5000, () -> !nc.isConnectedOrConnecting()),
                "the first reconnect attempt failed, the next one is a minute away");

            CompletableFuture<Boolean> trackerNull =
                es.submit(() -> subNull.drain(null)).get(5, TimeUnit.SECONDS);
            CompletableFuture<Boolean> trackerNegative =
                es.submit(() -> subNegative.drain(Duration.ofSeconds(-1))).get(5, TimeUnit.SECONDS);

            assertNotNull(subNull.nextMessage(Duration.ofSeconds(1)));
            assertNotNull(subNegative.nextMessage(Duration.ofSeconds(1)));
            assertTrue(trackerNull.get(5, TimeUnit.SECONDS));
            assertTrue(trackerNegative.get(5, TimeUnit.SECONDS));
        }
        finally {
            es.shutdownNow();
        }
    }

    // A subscription on a dispatcher has no queue of its own: its messages wait in the dispatcher's queue. Its drain
    // hands every message already queued for it to its handler before it completes, and the subscription stays
    // deliverable until then. Another subscription of the dispatcher is not drained: it keeps working, and its backlog,
    // held in its handler, does not hold up the first one's drain.
    private static void _testDispatcherSubDrainHandsOverItsQueuedMessages(boolean withExecutor) throws Exception {
        CountDownLatch releaseA = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        Options.Builder builder = new Options.Builder().maxReconnects(0);
        if (withExecutor) {
            builder.useDispatcherWithExecutor();
        }
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection pub = Nats.connect(ts.getURI());
             Connection subCon = Nats.connect(builder.server(ts.getURI()).build())) {
            int countA = 20;
            int countB = 10;
            AtomicInteger handledA = new AtomicInteger();
            AtomicInteger handledB = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher();
            Subscription subA = d.subscribe("drain.a", m -> {
                await(releaseA); // the messages of A wait behind the first one until the drain has started
                sleep(5); // a slow handler
                handledA.incrementAndGet();
            });
            Subscription subB = d.subscribe("drain.b", m -> {
                await(releaseB); // B's backlog stays until A's drain completed
                handledB.incrementAndGet();
            });
            subCon.flush(Duration.ofSeconds(2));

            for (int i = 0; i < countA; i++) {
                pub.publish("drain.a", null);
            }
            for (int i = 0; i < countB; i++) {
                pub.publish("drain.b", null);
            }
            pub.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000, () -> subCon.getStatistics().getInMsgs() == countA + countB),
                "every message reaches subCon, received " + subCon.getStatistics().getInMsgs());

            CompletableFuture<Boolean> trackerA = subA.drain(Duration.ofSeconds(10));
            releaseA.countDown();

            assertTrue(trackerA.get(15, TimeUnit.SECONDS), "the drain of A completes, while B's backlog waits");
            assertEquals(countA, handledA.get(),
                "every message queued for A reached its handler before the drain completed");
            assertFalse(subA.isActive());
            assertEquals(0, handledB.get(), "B's handler is still held");
            assertTrue(subB.isActive());

            releaseB.countDown();
            assertTrue(eventually(5000, () -> handledB.get() == countB),
                "B gets its backlog, handled " + handledB.get());
            for (int i = 0; i < 5; i++) {
                pub.publish("drain.b", null);
            }
            pub.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000, () -> handledB.get() == countB + 5),
                "B keeps working, handled " + handledB.get());
            assertEquals(countA, handledA.get(), "A got no message twice and none after its drain");
        }
        finally {
            releaseA.countDown();
            releaseB.countDown();
        }
    }

    @Test
    public void testDispatcherSubDrainHandsOverItsQueuedMessages() throws Exception {
        _testDispatcherSubDrainHandsOverItsQueuedMessages(false);
    }

    @Test
    public void testDispatcherSubDrainHandsOverItsQueuedMessagesWithExecutor() throws Exception {
        _testDispatcherSubDrainHandsOverItsQueuedMessages(true);
    }

    // A subscription on a dispatcher that drains stays with its dispatcher until its queued messages are handled. The
    // connection reconnects meanwhile: the subscription is not subscribed again, as for a subscription without a
    // dispatcher, so it gets no message published after the reconnect, and its drain completes with what it had.
    @Test
    public void testDispatcherSubThatDrainsIsNotSubscribedAgainOnReconnect() throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        CountDownLatch release = new CountDownLatch(1);
        int port = NatsTestServer.nextPort();
        NatsTestServer ts = new NatsTestServer(port, false);
        try (Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(-1).reconnectWait(Duration.ofMillis(100))
                 .connectionListener(listener).errorListener(listener).build())) {
            int count = 3;
            AtomicInteger handled = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher();
            Subscription sub = d.subscribe("drain.work", m -> {
                await(release); // the messages wait behind the first one until after the reconnect
                handled.incrementAndGet();
            });
            Subscription marker = subCon.subscribe("drain.marker");
            subCon.flush(Duration.ofSeconds(2));
            try (Connection pub = Nats.connect(ts.getURI())) {
                for (int i = 0; i < count; i++) {
                    pub.publish("drain.work", null);
                }
                pub.flush(Duration.ofSeconds(2));
            }
            assertTrue(eventually(5000, () -> subCon.getStatistics().getInMsgs() == count),
                "every message reaches subCon, received " + subCon.getStatistics().getInMsgs());

            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofSeconds(30)); // returns after the flush

            listener.prepForStatusChange(Events.RESUBSCRIBED);
            ts.shutdown(true);
            ts = new NatsTestServer(port, false);
            assertTrue(listener.waitForStatusChange(10, TimeUnit.SECONDS), "subCon reconnects");
            subCon.flush(Duration.ofSeconds(2)); // the subscriptions sent again have reached the server

            try (Connection pub = Nats.connect(ts.getURI())) {
                for (int i = 0; i < 5; i++) {
                    pub.publish("drain.work", null);
                }
                pub.publish("drain.marker", null); // after the others, so they have arrived if they come at all
                pub.flush(Duration.ofSeconds(2));
            }
            assertNotNull(marker.nextMessage(Duration.ofSeconds(5)), "the subscription that does not drain is back");
            release.countDown();

            assertTrue(tracker.get(10, TimeUnit.SECONDS), "the drain completes");
            assertEquals(count, handled.get(), "only the messages queued before the drain reach the handler");
        }
        finally {
            release.countDown();
            ts.close();
        }
    }

    private static ConsumerInfo waitForNoAckPending(JetStreamManagement jsm, String stream, String durable) {
        AtomicReference<ConsumerInfo> info = new AtomicReference<>();
        eventually(5000, () -> {
            info.set(consumerInfoOrNull(jsm, stream, durable));
            return info.get() != null && info.get().getNumAckPending() == 0;
        });
        return info.get();
    }

    // The drain of a push JetStreamSubscription on a dispatcher goes the same way as for a core subscription: every
    // message queued for it reaches the handler, which acknowledges it, and the consumer ends with no ack pending.
    @Test
    public void testJetStreamDispatcherSubDrainHandsOverItsQueuedMessages() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (NatsTestServer ts = new NatsTestServer(false, true);
             Connection nc = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build())) {
            String stream = stream();
            String subject = subject();
            String durable = durable();
            JetStreamManagement jsm = nc.jetStreamManagement();
            JetStreamTestBase.createMemoryStream(jsm, stream, subject);

            int count = 20;
            AtomicInteger handled = new AtomicInteger();
            Dispatcher d = nc.createDispatcher();
            JetStreamSubscription sub = nc.jetStream().subscribe(subject, d, m -> {
                await(release); // the first message holds the handler until the drain has started
                sleep(5); // a slow handler
                m.ack();
                handled.incrementAndGet();
            }, false, PushSubscribeOptions.builder().durable(durable)
                .configuration(ConsumerConfiguration.builder().ackPolicy(AckPolicy.Explicit)
                    .ackWait(Duration.ofSeconds(60)).maxAckPending(1000).build())
                .build());
            nc.flush(Duration.ofSeconds(2));

            JetStream js = nc.jetStream();
            for (int i = 0; i < count; i++) {
                js.publish(subject, null);
            }
            assertTrue(eventually(5000, () -> d.getPendingMessageCount() == count - 1),
                "one message in the handler and the others behind it, pending " + d.getPendingMessageCount());

            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofSeconds(10));
            release.countDown();

            assertTrue(tracker.get(15, TimeUnit.SECONDS), "the drain completes");
            assertEquals(count, handled.get(), "every queued message reached the handler before the drain completed");
            assertFalse(sub.isActive());

            nc.flush(Duration.ofSeconds(2)); // the acks reach the server
            ConsumerInfo info = waitForNoAckPending(jsm, stream, durable);
            assertNotNull(info, "the consumer info is read");
            assertEquals(0, info.getNumAckPending(), "every message is acknowledged, " + info);
            assertEquals(count, info.getAckFloor().getStreamSequence(), "every message is acknowledged, " + info);
        }
        finally {
            release.countDown();
        }
    }

    // A dispatcher that hands its messages to the executor (Options.Builder.useDispatcherWithExecutor) has drained only
    // when its handlers have returned, not when its own loop has handed the last message over. The drain of the
    // connection waits for them, so every ack is sent before publishing stops and reaches the server before the close.
    @Test
    public void testConnectionDrainWaitsForTheHandlersOfADispatcherWithExecutor() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false, true);
             Connection nc = Nats.connect(ts.getURI());
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0)
                 .useDispatcherWithExecutor().build())) {
            String stream = stream();
            String subject = subject();
            String durable = durable();
            JetStreamManagement jsm = nc.jetStreamManagement();
            JetStreamTestBase.createMemoryStream(jsm, stream, subject);

            int count = 50;
            AtomicInteger acked = new AtomicInteger();
            AtomicInteger ackRefused = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher();
            JetStreamSubscription sub = subCon.jetStream().subscribe(subject, d, m -> {
                sleep(300); // a slow handler, still running on the executor when the dispatcher's loop is done
                try {
                    m.ack();
                    acked.incrementAndGet();
                }
                catch (IllegalStateException e) {
                    ackRefused.incrementAndGet();
                }
            }, false, PushSubscribeOptions.builder().durable(durable)
                .configuration(ConsumerConfiguration.builder().ackPolicy(AckPolicy.Explicit)
                    .ackWait(Duration.ofSeconds(60)).maxAckPending(1000).build())
                .build());
            subCon.flush(Duration.ofSeconds(2));

            JetStream js = nc.jetStream();
            for (int i = 0; i < count; i++) {
                js.publish(subject, null);
            }
            assertTrue(eventually(5000, () -> sub.getDeliveredCount() == count),
                "every message is handed to the executor, delivered " + sub.getDeliveredCount());

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(10));
            assertTrue(tracker.get(15, TimeUnit.SECONDS), "the drain completes");
            assertEquals(count, acked.get(), "every handler acknowledged its message before the drain completed");
            assertEquals(0, ackRefused.get(), "no ack was refused");
            assertSame(Connection.Status.CLOSED, subCon.getStatus());

            ConsumerInfo info = waitForNoAckPending(jsm, stream, durable);
            assertNotNull(info, "the consumer info is read");
            assertEquals(0, info.getNumAckPending(), "every ack reached the server, " + info);
            assertEquals(count, info.getAckFloor().getStreamSequence(), "every ack reached the server, " + info);
        }
    }

    // The core form of testConnectionDrainWaitsForTheHandlersOfADispatcherWithExecutor, through Dispatcher.drain: the
    // drain of a dispatcher that hands its messages to the executor completes when its handlers have returned.
    @Test
    public void testDispatcherDrainWaitsForItsHandlersOnTheExecutor() throws Exception {
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection pub = Nats.connect(ts.getURI());
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0)
                 .useDispatcherWithExecutor().build())) {
            int count = 20;
            AtomicInteger handled = new AtomicInteger();
            Dispatcher d = subCon.createDispatcher(m -> {
                sleep(300); // a slow handler, still running on the executor when the dispatcher's loop is done
                handled.incrementAndGet();
            });
            d.subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));

            for (int i = 0; i < count; i++) {
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            assertTrue(eventually(5000, () -> subCon.getStatistics().getInMsgs() == count),
                "every message reaches subCon, received " + subCon.getStatistics().getInMsgs());

            CompletableFuture<Boolean> tracker = d.drain(Duration.ofSeconds(10));
            assertTrue(tracker.get(15, TimeUnit.SECONDS), "the drain completes");
            assertEquals(count, handled.get(), "every handler returned before the drain completed");
            assertFalse(d.isActive());
        }
    }

    // A handler on the executor counts its message down whatever happens after it returns. Here the invalidate at the
    // subscription's unsubscribe limit throws once; the dispatcher still drains.
    @Test
    public void testDispatcherWithExecutorDrainsWhenTheWorkAfterAHandlerThrows() throws Exception {
        AtomicBoolean throwOnce = new AtomicBoolean(true);
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection pub = Nats.connect(ts.getURI())) {
            NatsConnection nc = new NatsConnection(new Options.Builder().server(ts.getURI())
                .useDispatcherWithExecutor().build()) {
                @Override
                protected void invalidate(NatsSubscription sub) {
                    if (throwOnce.getAndSet(false)) {
                        throw new IllegalStateException("the invalidate of the test fails once");
                    }
                    super.invalidate(sub);
                }
            };
            try {
                nc.connect(false);
                AtomicInteger handled = new AtomicInteger();
                Dispatcher d = nc.createDispatcher();
                Subscription sub = d.subscribe("drain.work", m -> handled.incrementAndGet());
                d.unsubscribe(sub, 1); // after the handler of the first message, the invalidate at the limit throws
                nc.flush(Duration.ofSeconds(2));
                pub.publish("drain.work", null);
                pub.flush(Duration.ofSeconds(2));
                assertTrue(eventually(5000, () -> handled.get() == 1 && !throwOnce.get()),
                    "the handler ran, and the invalidate after it threw");

                CompletableFuture<Boolean> tracker = d.drain(Duration.ofSeconds(2));
                assertTrue(tracker.get(5, TimeUnit.SECONDS), "the dispatcher drains");
            }
            finally {
                nc.close();
            }
        }
    }

    // A drain that waits for its handler longer than the heartbeat alarm period of a JetStream subscription: no message
    // or heartbeat comes after the UNSUB of the drain, but the alarm does not fire, and an ordered consumer is not
    // subscribed again, on a new consumer that the drain would leave behind.
    @Test
    public void testOrderedConsumerIsNotSubscribedAgainDuringItsDrain() throws Exception {
        AtomicInteger alarms = new AtomicInteger();
        ErrorListener el = new ErrorListener() {
            @Override
            public void heartbeatAlarm(Connection conn, JetStreamSubscription sub, long lastStreamSequence,
                                       long lastConsumerSequence) {
                alarms.incrementAndGet();
            }
        };
        CountDownLatch release = new CountDownLatch(1);
        try (NatsTestServer ts = new NatsTestServer(false, true);
             Connection nc = Nats.connect(new Options.Builder().server(ts.getURI()).errorListener(el).build())) {
            String stream = stream();
            String subject = subject();
            JetStreamManagement jsm = nc.jetStreamManagement();
            JetStreamTestBase.createMemoryStream(jsm, stream, subject);
            JetStream js = nc.jetStream();
            int count = 10;
            for (int i = 0; i < count; i++) {
                js.publish(subject, null);
            }

            AtomicInteger handled = new AtomicInteger();
            Set<String> sids = ConcurrentHashMap.newKeySet();
            Dispatcher d = nc.createDispatcher();
            JetStreamSubscription sub = js.subscribe(subject, d, m -> {
                await(release); // the first message holds the handler, and the others wait behind it
                sids.add(m.getSID());
                handled.incrementAndGet();
            }, false, PushSubscribeOptions.builder().ordered(true)
                .configuration(ConsumerConfiguration.builder().idleHeartbeat(Duration.ofMillis(200)).build())
                .build());
            String sid = ((NatsSubscription) sub).getSID();
            assertTrue(eventually(5000, () -> d.getPendingMessageCount() == count - 1),
                "one message in the handler and the others behind it, pending " + d.getPendingMessageCount());

            CompletableFuture<Boolean> tracker = sub.drain(Duration.ofSeconds(20));
            sleep(2000); // longer than the alarm period, 3 heartbeats of 200 ms, without a message after the UNSUB
            release.countDown();

            assertTrue(tracker.get(15, TimeUnit.SECONDS), "the drain completes");
            assertEquals(count, handled.get(), "every message reaches the handler");
            assertEquals(Collections.singleton(sid), sids, "every message comes from the subscription that drained");
            assertEquals(0, alarms.get(), "no heartbeat alarm during the drain");
            nc.flush(Duration.ofSeconds(2));
            for (ConsumerInfo ci : jsm.getConsumers(stream)) {
                assertFalse(ci.isPushBound(), "no consumer is left subscribed after the drain, " + ci);
            }
        }
        finally {
            release.countDown();
        }
    }
}
