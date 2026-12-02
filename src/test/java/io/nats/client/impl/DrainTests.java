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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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

    // The server of a draining connection goes away; a server in lame duck mode closes its clients the same way. The
    // connection reconnects to the other server of the cluster and the drain goes on there: the drained subscription
    // is not subscribed again, the messages already received are handled, and what their handlers publish reaches the
    // cluster.
    // The handlers wait until the connection has noticed the loss. What is written in the moment between the server
    // going away and the connection noticing is lost with the socket, as on any connection, and the test would depend on
    // whether a handler publishes in that moment.
    @Test
    public void testDrainCompletesAfterReconnectToAnotherServer() throws Exception {
        int portA = NatsTestServer.nextPort();
        int portB = NatsTestServer.nextPort();
        int clusterA = NatsTestServer.nextPort();
        int clusterB = NatsTestServer.nextPort();
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer tsA = new NatsTestServer(PLAIN_CONF, clusterInserts(clusterA, clusterB), portA, false);
             NatsTestServer tsB = new NatsTestServer(PLAIN_CONF, clusterInserts(clusterB, clusterA), portB, false);
             Connection observer = Nats.connect(tsB.getURI());
             Connection pub = Nats.connect(tsB.getURI());
             Connection subCon = Nats.connect(new Options.Builder()
                 .servers(new String[]{tsA.getURI(), tsB.getURI()}).noRandomize()
                 .reconnectWait(Duration.ofMillis(100)).maxReconnects(10)
                 .connectionListener(listener).errorListener(listener).build())) {
            assertEquals(portA, subCon.getServerInfo().getPort());

            AtomicInteger acks = new AtomicInteger();
            observer.createDispatcher(m -> acks.incrementAndGet()).subscribe("drain.acks");
            observer.flush(Duration.ofSeconds(2));

            AtomicInteger handled = new AtomicInteger();
            subCon.createDispatcher(m -> {
                eventually(10000, () -> listener.getEventCount(Events.DISCONNECTED) > 0);
                sleep(100);
                handled.incrementAndGet();
                subCon.publish("drain.acks", null);
            }).subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));
            waitForRoute(subCon, observer);

            int count = 20;
            for (int i = 0; i < count; i++) {
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            sleep(300); // the backlog reaches subCon

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(10));
            sleep(300);
            tsA.shutdown(true);

            assertTrue(tracker.get(15, TimeUnit.SECONDS), "the drain completes on the other server");
            assertEquals(count, handled.get());
            assertTrue(eventually(2000, () -> acks.get() == count), "every ack reaches the cluster, got " + acks.get());
            assertTrue(listener.getEventCount(Events.DISCONNECTED) > 0);
            assertTrue(listener.getEventCount(Events.RECONNECTED) > 0);
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }

    // The connection of a drain closes because it cannot reconnect. The drain ends then, with false, whatever its
    // timeout, instead of waiting for messages it can no longer finish or for a PONG that cannot come.
    private static void _testDrainEndsWhenTheConnectionCloses(Duration drainTimeout, int maxReconnects) throws Exception {
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer ts = new NatsTestServer(false);
             Connection pub = Nats.connect(new Options.Builder().server(ts.getURI()).maxReconnects(0).build());
             Connection subCon = Nats.connect(new Options.Builder().server(ts.getURI())
                 .maxReconnects(maxReconnects).reconnectWait(Duration.ofMillis(100))
                 .connectionListener(listener).errorListener(listener).build())) {
            subCon.createDispatcher(m -> sleep(200)).subscribe("drain.work");
            subCon.flush(Duration.ofSeconds(2));
            for (int i = 0; i < 40; i++) { // 8 seconds of handler work
                pub.publish("drain.work", null);
            }
            pub.flush(Duration.ofSeconds(2));
            sleep(300); // the backlog reaches subCon

            CompletableFuture<Boolean> tracker = subCon.drain(drainTimeout);
            sleep(500);
            ts.shutdown(true);

            assertFalse(tracker.get(5, TimeUnit.SECONDS), "the drain ends when the connection closes");
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
            assertTrue(listener.getEventCount(Events.DISCONNECTED) > 0);
        }
    }

    @Test
    public void testDrainWithoutTimeoutEndsWhenTheConnectionCloses() throws Exception {
        _testDrainEndsWhenTheConnectionCloses(Duration.ZERO, 0);
    }

    @Test
    public void testDrainWithTimeoutEndsWhenTheConnectionCloses() throws Exception {
        _testDrainEndsWhenTheConnectionCloses(Duration.ofSeconds(60), 0);
    }

    // the connection is lost during the drain, tries to reconnect, and gives up
    @Test
    public void testDrainWithoutTimeoutEndsWhenTheReconnectGivesUp() throws Exception {
        _testDrainEndsWhenTheConnectionCloses(Duration.ZERO, 2);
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

    // The JetStream form of testDrainCompletesAfterReconnectToAnotherServer: the handlers acknowledge the messages of
    // a push consumer. The stream and its consumer live on server B; the draining connection is on server A, which goes
    // away during the drain. The connection reconnects to server B and every acknowledgement reaches the consumer:
    // none is pending and none of the messages is delivered again.
    // As in testDrainCompletesAfterReconnectToAnotherServer, the handlers wait until the connection has noticed the loss.
    // An acknowledgement written in the moment between the server going away and the connection noticing is lost with
    // the socket, and JetStream delivers its message again after the ack wait.
    @Test
    public void testDrainAcksJetStreamMessagesAfterReconnectToAnotherServer() throws Exception {
        int portA = NatsTestServer.nextPort();
        int portB = NatsTestServer.nextPort();
        int portC = NatsTestServer.nextPort();
        int listenA = NatsTestServer.nextPort();
        int listenB = NatsTestServer.nextPort();
        int listenC = NatsTestServer.nextPort();
        String cluster = "drainjs_" + variant();
        ListenerForTesting listener = new ListenerForTesting();
        try (NatsTestServer tsA = new NatsTestServer(portA, false, true, null, jsClusterInserts(cluster, "a", listenA, listenB, listenC), null);
             NatsTestServer tsB = new NatsTestServer(portB, false, true, null, jsClusterInserts(cluster, "b", listenB, listenA, listenC), null);
             NatsTestServer tsC = new NatsTestServer(portC, false, true, null, jsClusterInserts(cluster, "c", listenC, listenA, listenB), null);
             Connection ncB = Nats.connect(tsB.getURI());
             Connection subCon = Nats.connect(new Options.Builder()
                 .servers(new String[]{tsA.getURI(), tsB.getURI()}).noRandomize()
                 .reconnectWait(Duration.ofMillis(100)).maxReconnects(10)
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
            Dispatcher d = subCon.createDispatcher();
            subCon.jetStream().subscribe(subject, d, m -> {
                eventually(10000, () -> listener.getEventCount(Events.DISCONNECTED) > 0);
                sleep(100);
                handled.incrementAndGet();
                m.ack();
            }, false, PushSubscribeOptions.builder().durable(durable)
                .configuration(ConsumerConfiguration.builder().ackPolicy(AckPolicy.Explicit)
                    .ackWait(Duration.ofSeconds(30)).maxAckPending(1000).build())
                .build());
            subCon.flush(Duration.ofSeconds(2));

            JetStream jsB = ncB.jetStream();
            for (int i = 0; i < count; i++) {
                jsB.publish(subject, null);
            }
            assertTrue(eventually(5000, () -> {
                ConsumerInfo ci = consumerInfoOrNull(jsm, stream, durable);
                return ci != null && ci.getDelivered().getConsumerSequence() == count;
            }), "every message is delivered to subCon before the drain");

            CompletableFuture<Boolean> tracker = subCon.drain(Duration.ofSeconds(15));
            sleep(300);
            tsA.shutdown(true);

            assertTrue(tracker.get(20, TimeUnit.SECONDS), "the drain completes on the other server");
            assertEquals(count, handled.get());
            assertTrue(eventually(3000, () -> {
                ConsumerInfo ci = consumerInfoOrNull(jsm, stream, durable);
                return ci != null && ci.getNumAckPending() == 0 && ci.getAckFloor().getStreamSequence() == count;
            }), "every acknowledgement reaches the consumer, " + consumerInfoOrNull(jsm, stream, durable));
            ConsumerInfo ci = consumerInfoOrNull(jsm, stream, durable);
            assertNotNull(ci);
            assertEquals(0, ci.getRedelivered());
            assertTrue(listener.getEventCount(Events.RECONNECTED) > 0);
            assertSame(Connection.Status.CLOSED, subCon.getStatus());
        }
    }
}
