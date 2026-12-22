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

import io.nats.client.*;
import io.nats.client.api.*;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The two stops of the simplified JetStream consumers: drain(), which hands over every message received, and close(),
 * which discards them; stop() is an alias of close(). Several tests are the probes that lost messages before the
 * consumers had a drain, made into tests: a stop or close with a buffer, a stop of iterate(), the stop racing the
 * handlers, a drain outlasting the heartbeat alarm, and an iterate() loop ended before the connection drain.
 * <p>
 * A pull still being delivered when a drain unsubscribes makes the server count messages as delivered that the client
 * never receives, on one server too: they come back after AckWait. The tests that check the server's count for every
 * message delivered wait until the server has delivered the whole pull, and their stream holds no more than it, so
 * no pull is being delivered at the drain; the tests at the end check the messages that come back.
 */
public class JetStreamConsumerDrainTests extends JetStreamTestBase {

    private static final Duration ACK_WAIT = Duration.ofSeconds(60);
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(30);

    // ----------------------------------------------------------------------------------------------------
    // consume()
    // ----------------------------------------------------------------------------------------------------

    // probe closeOnly: close() after 50 of a batch of 500 left 449 ack pending; drain() hands all of them over
    @Test
    public void testConsumeDrainHandsOverEverythingReceived() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            fill(nc, tsc.subject(), 500); // the first pull's worth: the re-pull, after 251, finds nothing to deliver
            String name = addDurable(nc, tsc, 0);

            AtomicInteger handled = new AtomicInteger();
            MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(m -> {
                sleep(5);
                m.ack();
                handled.incrementAndGet();
            });
            waitFor(handled, 50);
            waitForDelivered(nc, tsc.stream, name, 500);
            CompletableFuture<Boolean> f = mc.drain(DRAIN_TIMEOUT);
            assertTrue(f.get(40, TimeUnit.SECONDS));
            assertTrue(mc.isStopped());
            assertTrue(mc.isTerminated());

            int atEnd = handled.get();
            sleep(300);
            assertEquals(atEnd, handled.get(), "nothing is handled after the drain");
            assertEquals(500, atEnd, "the buffer was handed over, not only the message in the handler");
            assertEverythingDeliveredWasAcked(nc, tsc.stream, name, atEnd);
            mc.close();
        });
    }

    // probes stopThenOneHandlerThenDrain and stopThenDrainNatural: a handler completing after the stop closed the
    // subscription and dropped the buffer. The drain, on its own and right before a connection drain, against fast
    // handlers, many times.
    @Test
    public void testDrainRacingTheHandlers() throws Exception {
        jsServer.run(admin -> {
            TestingStreamContainer tsc = new TestingStreamContainer(admin);
            fill(admin, tsc.subject(), 500); // the first pull's worth: the re-pull, after 251, finds nothing to deliver
            int runs = 40;
            List<String> lossy = new ArrayList<>();
            for (int run = 0; run < runs; run++) {
                String name = addDurable(admin, tsc, run);
                Connection nc = jsServer.connect();
                try {
                    AtomicInteger handled = new AtomicInteger();
                    MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(m -> {
                        spinMicros(200);
                        m.ack();
                        handled.incrementAndGet();
                    });
                    waitFor(handled, 100);
                    waitForDelivered(admin, tsc.stream, name, 500);
                    boolean drained;
                    if (run % 2 == 0) {
                        drained = mc.drain(Duration.ofSeconds(10)).get(20, TimeUnit.SECONDS);
                    }
                    else {
                        // the documented order, back to back: the consumer, then the connection
                        CompletableFuture<Boolean> f = mc.drain(Duration.ofSeconds(10));
                        boolean connectionDrained = nc.drain(Duration.ofSeconds(10)).get(20, TimeUnit.SECONDS);
                        drained = f.get(20, TimeUnit.SECONDS) && connectionDrained;
                    }
                    ConsumerInfo ci = ackSettled(admin, tsc.stream, name);
                    long delivered = ci.getDelivered().getConsumerSequence();
                    if (!drained || ci.getNumAckPending() != 0 || handled.get() != delivered || delivered != 500) {
                        lossy.add("run=" + run + " drained=" + drained + " handled=" + handled.get()
                            + " delivered=" + delivered + " ackPending=" + ci.getNumAckPending());
                    }
                }
                finally {
                    if (nc.getStatus() != Connection.Status.CLOSED) {
                        nc.close();
                    }
                }
            }
            assertTrue(lossy.isEmpty(), lossy.size() + " of " + runs + " runs lost messages: " + lossy);
        });
    }

    // probe heartbeatAfterDrain, with a drain longer than the alarm period: no alarm, no pull and no new subscription
    // during the drain, and everything received is handled
    @Test
    public void testDrainOutlastingTheHeartbeatAlarm() throws Exception {
        DrainErrorListener el = new DrainErrorListener();
        jsServer.run(admin -> {
            TestingStreamContainer tsc = new TestingStreamContainer(admin);
            fill(admin, tsc.subject(), 100);
            String name = addDurable(admin, tsc, 0);

            // a copy of every pull request of this consumer
            AtomicInteger pulls = new AtomicInteger();
            Dispatcher sniffer = admin.createDispatcher(m -> pulls.incrementAndGet());
            sniffer.subscribe("$JS.API.CONSUMER.MSG.NEXT." + tsc.stream + "." + name);
            admin.flush(Duration.ofSeconds(2));

            try (Connection nc = Nats.connect(Options.builder().server(jsServer.getURI()).errorListener(el).build())) {
                // idle heartbeat 500 ms, so the alarm goes off after 1.5 s without a message or a heartbeat; a batch
                // of 10 re-pulls after 3 are handled, so the handlers of a drain would make pulls if they could
                ConsumeOptions co = ConsumeOptions.builder().batchSize(10).expiresIn(1000).build();
                AtomicInteger handled = new AtomicInteger();
                MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(co, m -> {
                    sleep(300);
                    m.ack();
                    handled.incrementAndGet();
                });
                waitFor(handled, 2);
                waitForDelivered(admin, tsc.stream, name, 10); // the first pull; the next one comes after 3 handled
                NatsJetStreamPullSubscription subAtDrain = ((NatsMessageConsumerBase) mc).sub;
                long start = System.nanoTime();
                CompletableFuture<Boolean> f = mc.drain(DRAIN_TIMEOUT);
                // drain() returned after its flush, so every pull sent before the UNSUB has reached the server, which
                // routed its copy to the sniffer before it answers this flush
                admin.flush(Duration.ofSeconds(2));
                sleep(50);
                int pullsAtDrain = pulls.get();
                int handledAtDrain = handled.get();

                assertTrue(f.get(40, TimeUnit.SECONDS));
                long drainMillis = (System.nanoTime() - start) / 1_000_000;
                sleep(2000); // an alarm period after the drain
                admin.flush(Duration.ofSeconds(2));

                assertTrue(drainMillis > 1500, "the drain outlasted the alarm period: " + drainMillis + " ms");
                assertTrue(handled.get() > handledAtDrain + 3, "the drain handed over the buffer");
                assertEquals(0, el.alarms.get(), "no heartbeat alarm");
                assertEquals(pullsAtDrain, pulls.get(), "no pull after the drain started");
                assertSame(subAtDrain, ((NatsMessageConsumerBase) mc).sub, "not subscribed again");
                assertEverythingDeliveredWasAcked(admin, tsc.stream, name, handled.get());
            }
        });
    }

    @Test
    public void testDrainTimeoutDiscardsTheRestAndTellsTheErrorListener() throws Exception {
        DrainErrorListener el = new DrainErrorListener();
        jsServer.run(Options.builder().errorListener(el), nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            fill(nc, tsc.subject(), 100);
            String name = addDurable(nc, tsc, 0);
            AtomicInteger handled = new AtomicInteger();
            MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(m -> {
                sleep(100);
                m.ack();
                handled.incrementAndGet();
            });
            waitFor(handled, 2);
            CompletableFuture<Boolean> f = mc.drain(Duration.ofMillis(500));
            assertFalse(f.get(10, TimeUnit.SECONDS));
            assertTrue(mc.isTerminated());
            int atEnd = handled.get();
            sleep(500);
            assertTrue(handled.get() <= atEnd + 1, "the rest was discarded: " + atEnd + " then " + handled.get());
            assertTrue(el.eventually(e -> e instanceof TimeoutException && e.getMessage().contains("drain")),
                "the timeout went to the ErrorListener: " + el.exceptions);
        });
    }

    @Test
    public void testCloseDuringADrainAbortsIt() throws Exception {
        DrainErrorListener el = new DrainErrorListener();
        jsServer.run(Options.builder().errorListener(el), nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            fill(nc, tsc.subject(), 500);

            // consume()
            String name = addDurable(nc, tsc, 0);
            AtomicInteger handled = new AtomicInteger();
            MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(m -> {
                sleep(20);
                m.ack();
                handled.incrementAndGet();
            });
            waitFor(handled, 10);
            CompletableFuture<Boolean> f = mc.drain(DRAIN_TIMEOUT);
            waitFor(handled, 20);
            mc.close();
            assertFalse(f.get(1, TimeUnit.SECONDS));
            assertTrue(mc.isTerminated());
            assertTrue(mc.isFinished());
            int atClose = handled.get();
            sleep(500);
            assertTrue(handled.get() <= atClose + 1, "the buffer was discarded: " + atClose + " then " + handled.get());
            ConsumerInfo ci = ackSettled(nc, tsc.stream, name);
            assertTrue(ci.getNumAckPending() > 100, "the discarded messages are pending on the server");
            assertTrue(el.eventually(e -> e.getMessage() != null && e.getMessage().contains("aborted by close()")),
                "the abort went to the ErrorListener: " + el.exceptions);

            // iterate()
            String name2 = addDurable(nc, tsc, 1);
            IterableConsumer ic = nc.getConsumerContext(tsc.stream, name2).iterate();
            assertNotNull(ic.nextMessage(Duration.ofSeconds(5)));
            CompletableFuture<Boolean> f2 = ic.drain(DRAIN_TIMEOUT);
            assertNotNull(ic.nextMessage(Duration.ofSeconds(1)), "the drain hands over the buffer");
            ic.close();
            assertFalse(f2.get(1, TimeUnit.SECONDS));
            assertNull(ic.nextMessage(Duration.ofMillis(100)), "close() discarded the buffer");
            assertTrue(ic.isTerminated());
        });
    }

    // stop() is an alias of close(): it stops at once, where it used to finish the open pull first
    @SuppressWarnings("deprecation")
    @Test
    public void testStopIsClose() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            fill(nc, tsc.subject(), 500);

            String name = addDurable(nc, tsc, 0);
            AtomicInteger handled = new AtomicInteger();
            MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(m -> {
                sleep(5);
                m.ack();
                handled.incrementAndGet();
            });
            waitFor(handled, 10);
            mc.stop();
            int atStop = handled.get();
            assertTrue(mc.isStopped());
            assertTrue(mc.isFinished());
            assertTrue(mc.isTerminated());
            assertFalse(((NatsMessageConsumerBase) mc).sub.isActive());
            sleep(300);
            assertTrue(handled.get() <= atStop + 1, "nothing after the stop but the handler running: " + handled.get());
            assertFalse(mc.drain(DRAIN_TIMEOUT).get(1, TimeUnit.SECONDS),
                "a drain after the stop has nothing to hand over");

            // on a fetch, stop() discards the rest of the batch, where it did nothing before
            String name2 = addDurable(nc, tsc, 1);
            FetchConsumer fc = nc.getConsumerContext(tsc.stream, name2)
                .fetch(FetchConsumeOptions.builder().maxMessages(100).expiresIn(5000).build());
            for (int x = 0; x < 5; x++) {
                assertNotNull(fc.nextMessage());
            }
            fc.stop();
            assertNull(fc.nextMessage());
            assertTrue(fc.isFinished());
            assertTrue(fc.isTerminated());
        });
    }

    @Test
    public void testDrainTwiceAndAfterTheEnd() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            fill(nc, tsc.subject(), 20);

            String name = addDurable(nc, tsc, 0);
            MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(Message::ack);
            CompletableFuture<Boolean> f = mc.drain(Duration.ofSeconds(10));
            assertSame(f, mc.drain(Duration.ofMillis(1)), "a second drain returns the same future");
            assertSame(f, mc.drain(null));
            assertTrue(f.get(20, TimeUnit.SECONDS));
            mc.close(); // after a completed drain, close() changes nothing
            assertTrue(f.get());

            // a fetch that handed over its last message has nothing left: true at once
            String name2 = addDurable(nc, tsc, 1);
            FetchConsumer fc = nc.getConsumerContext(tsc.stream, name2)
                .fetch(FetchConsumeOptions.builder().maxMessages(5).expiresIn(2000).build());
            int read = 0;
            Message m = fc.nextMessage();
            while (m != null) {
                m.ack();
                read++;
                m = fc.nextMessage();
            }
            assertEquals(5, read);
            assertTrue(fc.isTerminated());
            assertTrue(fc.drain(Duration.ofSeconds(1)).get(1, TimeUnit.SECONDS));

            // a closed consumer has nothing to hand over: false at once
            String name3 = addDurable(nc, tsc, 2);
            IterableConsumer ic = nc.getConsumerContext(tsc.stream, name3).iterate();
            ic.close();
            assertFalse(ic.drain(Duration.ofSeconds(1)).get(1, TimeUnit.SECONDS));
        });
    }

    // ----------------------------------------------------------------------------------------------------
    // iterate() and fetch()
    // ----------------------------------------------------------------------------------------------------

    // probe iterateStop: stop() after 50, then read until null, handled 52 and left 448 ack pending
    @Test
    public void testIterateDrain() throws Exception {
        jsServer.run(admin -> iterateDrain(admin, false));
    }

    // probe iterateDrain, in the documented order: the consumer drained and the loop ended before the connection
    // drains, so every message taken is acknowledged; the connection drained directly lost the ack of the message in
    // hand
    @Test
    public void testIterateDrainThenConnectionDrain() throws Exception {
        jsServer.run(admin -> iterateDrain(admin, true));
    }

    private static void iterateDrain(Connection admin, boolean thenDrainConnection) throws Exception {
        TestingStreamContainer tsc = new TestingStreamContainer(admin);
        fill(admin, tsc.subject(), 500); // the first pull's worth: the re-pull, after 251, finds nothing to deliver
        String name = addDurable(admin, tsc, 0);

        Connection nc = jsServer.connect();
        try {
            IterableConsumer ic = nc.getConsumerContext(tsc.stream, name).iterate();
            AtomicInteger handled = new AtomicInteger();
            AtomicReference<Throwable> readerError = new AtomicReference<>();
            Thread reader = new Thread(() -> {
                try {
                    while (!ic.isTerminated()) {
                        Message m = ic.nextMessage(Duration.ofMillis(200));
                        if (m != null) {
                            sleep(5);
                            m.ack();
                            handled.incrementAndGet();
                        }
                    }
                }
                catch (Throwable t) {
                    readerError.set(t);
                }
            });
            reader.start();
            waitFor(handled, 50);
            waitForDelivered(admin, tsc.stream, name, 500);
            CompletableFuture<Boolean> f = ic.drain(DRAIN_TIMEOUT);
            reader.join(40_000);
            assertFalse(reader.isAlive(), "the loop ended on isTerminated()");
            assertNull(readerError.get());
            assertTrue(f.get(1, TimeUnit.SECONDS));
            assertNull(ic.nextMessage(Duration.ofMillis(100)));
            assertEquals(500, handled.get(), "the buffer was handed over");
            if (thenDrainConnection) {
                assertTrue(nc.drain(Duration.ofSeconds(10)).get(20, TimeUnit.SECONDS));
            }
            assertEverythingDeliveredWasAcked(admin, tsc.stream, name, handled.get());
        }
        finally {
            if (nc.getStatus() != Connection.Status.CLOSED) {
                nc.close();
            }
        }
    }

    // The order of the graceful-shutdown guide: the connection drain first, then stop() and close() on each consumer
    // at once. During a drain of its connection, close() stops the pulls but leaves what was received to the
    // connection's drain, which hands it over, as close() did before.
    @SuppressWarnings("deprecation")
    @Test
    public void testConnectionDrainThenStopAndCloseConsume() throws Exception {
        jsServer.run(admin -> {
            TestingStreamContainer tsc = new TestingStreamContainer(admin);
            fill(admin, tsc.subject(), 500); // the first pull's worth: the re-pull, after 251, finds nothing to deliver
            String name = addDurable(admin, tsc, 0);
            Connection nc = jsServer.connect();
            try {
                AtomicInteger handled = new AtomicInteger();
                MessageConsumer mc = nc.getConsumerContext(tsc.stream, name).consume(m -> {
                    sleep(5);
                    m.ack();
                    handled.incrementAndGet();
                });
                waitFor(handled, 50);
                waitForDelivered(admin, tsc.stream, name, 500);
                CompletableFuture<Boolean> connectionDrain = nc.drain(DRAIN_TIMEOUT);
                mc.stop();
                mc.close();
                assertTrue(mc.isStopped());
                assertTrue(connectionDrain.get(40, TimeUnit.SECONDS));
                assertTrue(mc.isTerminated());
                assertEquals(500, handled.get(), "the connection drain handed the buffer over");
                assertEverythingDeliveredWasAcked(admin, tsc.stream, name, 500);
            }
            finally {
                if (nc.getStatus() != Connection.Status.CLOSED) {
                    nc.close();
                }
            }
        });
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConnectionDrainThenStopAndCloseIterate() throws Exception {
        jsServer.run(admin -> {
            TestingStreamContainer tsc = new TestingStreamContainer(admin);
            fill(admin, tsc.subject(), 500); // the first pull's worth: the re-pull, after 251, finds nothing to deliver
            String name = addDurable(admin, tsc, 0);
            Connection nc = jsServer.connect();
            try {
                IterableConsumer ic = nc.getConsumerContext(tsc.stream, name).iterate();
                AtomicInteger handedOver = new AtomicInteger();
                AtomicInteger acked = new AtomicInteger();
                AtomicInteger ackFailed = new AtomicInteger();
                AtomicReference<Throwable> readerError = new AtomicReference<>();
                Thread reader = new Thread(() -> {
                    try {
                        // the loop of an application that reads until its connection is closed
                        while (true) {
                            Message m = ic.nextMessage(Duration.ofMillis(200));
                            if (m == null) {
                                if (nc.getStatus() == Connection.Status.CLOSED) {
                                    return;
                                }
                                continue;
                            }
                            handedOver.incrementAndGet();
                            sleep(5);
                            try {
                                m.ack();
                                acked.incrementAndGet();
                            }
                            catch (IllegalStateException e) {
                                ackFailed.incrementAndGet(); // the connection closed with this message in hand
                            }
                        }
                    }
                    catch (Throwable t) {
                        readerError.set(t);
                    }
                });
                reader.start();
                waitFor(handedOver, 50);
                waitForDelivered(admin, tsc.stream, name, 500);
                CompletableFuture<Boolean> connectionDrain = nc.drain(DRAIN_TIMEOUT);
                ic.stop();
                ic.close();
                assertTrue(ic.isStopped());
                connectionDrain.get(40, TimeUnit.SECONDS);
                reader.join(10_000);
                assertFalse(reader.isAlive());
                assertNull(readerError.get());
                assertEquals(500, handedOver.get(), "the connection drain handed the buffer over");

                // A message read with nextMessage counts as handled once taken, so the connection can close while the
                // reader still holds the last one: its ack fails, and it comes back after AckWait. Draining the
                // consumer before the connection avoids that (testIterateDrainThenConnectionDrain).
                ConsumerInfo ci = ackSettled(admin, tsc.stream, name);
                assertEquals(500, ci.getDelivered().getConsumerSequence());
                assertEquals(ackFailed.get(), ci.getNumAckPending(), "only the acks that failed are pending");
                assertTrue(ackFailed.get() <= 1, "at most the message in hand: " + ackFailed.get());
                assertEquals(500, acked.get() + ackFailed.get());
            }
            finally {
                if (nc.getStatus() != Connection.Status.CLOSED) {
                    nc.close();
                }
            }
        });
    }

    // The thread of a drain is interrupted while the flush of its UNSUB waits, as when the connection is slow or lost
    // and the application shuts its executor down. The drain fails, and drops the subscription with what it held, so a
    // reader waiting without limit returns; close() leaves nothing behind.
    @Test
    public void testInterruptedDrainDropsTheSubscription() throws Exception {
        jsServer.run(admin -> {
            TestingStreamContainer tsc = new TestingStreamContainer(admin);
            fill(admin, tsc.subject(), 50);
            String name = addDurable(admin, tsc, 0);
            NatsConnection nc = (NatsConnection) jsServer.connect();
            try {
                IterableConsumer ic = nc.getConsumerContext(tsc.stream, name).iterate();
                assertNotNull(ic.nextMessage(Duration.ofSeconds(5)));
                waitForDelivered(admin, tsc.stream, name, 50);
                NatsJetStreamPullSubscription sub = ((NatsMessageConsumerBase) ic).sub;
                long buffered = sub.getPendingMessageCount();
                assertTrue(buffered > 0);

                nc.getWriter().stop().get(2, TimeUnit.SECONDS); // the PING of the drain's flush never goes out
                AtomicReference<CompletableFuture<Boolean>> drain = new AtomicReference<>();
                Thread drainer = new Thread(() -> drain.set(ic.drain(Duration.ofSeconds(30))));
                drainer.start();
                long until = System.currentTimeMillis() + 5000;
                while (!sub.isDraining() && System.currentTimeMillis() < until) {
                    sleep(1);
                }
                sleep(200); // in the flush
                drainer.interrupt();
                drainer.join(5000);
                assertFalse(drainer.isAlive());

                AtomicInteger read = new AtomicInteger();
                Thread reader = new Thread(() -> {
                    try {
                        while (ic.nextMessage(Duration.ZERO) != null) {
                            read.incrementAndGet();
                        }
                    }
                    catch (Exception ignore) {
                        // ends the reader
                    }
                });
                reader.setDaemon(true);
                reader.start();
                reader.join(1000);
                ic.close();
                reader.join(3000);

                assertFalse(drain.get().get(1, TimeUnit.SECONDS), "the interrupted drain failed");
                assertFalse(sub.isActive(), "the subscription was dropped");
                assertFalse(nc.subscribers.containsKey(sub.getSID()), "and is not left in the connection");
                assertFalse(reader.isAlive(), "a reader waiting without limit returned");
                assertEquals(0, read.get(), "the interrupted drain discarded the " + buffered + " messages held");
                assertTrue(ic.isTerminated());
            }
            finally {
                nc.close();
            }
        });
    }

    // a reader blocked without limit when the drain starts returns, and ends on isTerminated()
    @Test
    public void testIterateDrainWithAReaderWaitingWithoutLimit() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            String name = addDurable(nc, tsc, 0);
            IterableConsumer ic = nc.getConsumerContext(tsc.stream, name).iterate();
            AtomicInteger nulls = new AtomicInteger();
            AtomicReference<Throwable> readerError = new AtomicReference<>();
            Thread reader = new Thread(() -> {
                try {
                    while (!ic.isTerminated()) {
                        if (ic.nextMessage(Duration.ZERO) == null) {
                            nulls.incrementAndGet();
                        }
                    }
                }
                catch (Throwable t) {
                    readerError.set(t);
                }
            });
            reader.start();
            sleep(300); // the reader waits, the stream is empty
            assertTrue(ic.drain(Duration.ofSeconds(5)).get(10, TimeUnit.SECONDS));
            reader.join(5000);
            assertFalse(reader.isAlive());
            assertNull(readerError.get());
            assertTrue(nulls.get() < 1000, "the reader did not spin: " + nulls.get());
        });
    }

    // a drained fetch hands over the part of its batch already received, without waiting for the rest
    @Test
    public void testFetchDrainHandsOverTheReceivedPart() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            fill(nc, tsc.subject(), 30);
            String name = addDurable(nc, tsc, 0);
            FetchConsumer fc = nc.getConsumerContext(tsc.stream, name)
                .fetch(FetchConsumeOptions.builder().maxMessages(100).expiresIn(10_000).build());
            int read = 0;
            for (; read < 10; read++) {
                Message m = fc.nextMessage();
                assertNotNull(m);
                m.ack();
            }
            waitForDelivered(nc, tsc.stream, name, 30); // the pull for 100 stays open
            long start = System.nanoTime();
            CompletableFuture<Boolean> f = fc.drain(Duration.ofSeconds(10));
            Message m = fc.nextMessage();
            while (m != null) {
                m.ack();
                read++;
                m = fc.nextMessage();
            }
            long millis = (System.nanoTime() - start) / 1_000_000;
            assertEquals(30, read);
            assertTrue(millis < 3000, "the drain did not wait for the pull to expire: " + millis + " ms");
            assertTrue(f.get(5, TimeUnit.SECONDS));
            assertTrue(fc.isTerminated());
            assertTrue(fc.isFinished());
            assertNull(fc.nextMessage());
            assertEverythingDeliveredWasAcked(nc, tsc.stream, name, 30);
        });
    }

    // ----------------------------------------------------------------------------------------------------
    // ordered consumers
    // ----------------------------------------------------------------------------------------------------

    // an ordered consumer allows one consume at a time, until the previous one is finished: a drain or a close
    // finishes it, where close() did not before
    @Test
    public void testOrderedConsumerConsumesAgainAfterDrainAndAfterClose() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            int total = 600;
            fill(nc, tsc.subject(), total);
            OrderedConsumerContext occ = nc.getStreamContext(tsc.stream)
                .createOrderedConsumer(new OrderedConsumerConfiguration().filterSubjects(tsc.subject()));
            ConsumeOptions co = ConsumeOptions.builder().batchSize(50).build();

            AtomicLong lastSeq = new AtomicLong();
            AtomicInteger outOfOrder = new AtomicInteger();
            AtomicInteger handled = new AtomicInteger();
            AtomicBoolean holdNext = new AtomicBoolean();
            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            MessageHandler handler = m -> {
                if (holdNext.compareAndSet(true, false)) {
                    held.countDown();
                    release.await(10, TimeUnit.SECONDS);
                }
                long seq = m.metaData().streamSequence();
                if (seq != lastSeq.get() + 1) {
                    outOfOrder.incrementAndGet();
                }
                lastSeq.set(seq);
                handled.incrementAndGet();
                sleep(1);
            };

            MessageConsumer mc1 = occ.consume(co, handler);
            waitFor(handled, 50);
            assertThrows(IOException.class, () -> occ.consume(co, handler), "one consume at a time");
            assertTrue(mc1.drain(DRAIN_TIMEOUT).get(40, TimeUnit.SECONDS));
            int afterDrain = handled.get();
            assertTrue(afterDrain < total - 100, "the drain stopped the first consume: " + afterDrain);

            // close() while the dispatcher is inside the handler: the message held there was recorded, so the next
            // consume starts after it, and the dispatcher skips the closed one's next message once the handler returns.
            // A close() that lands between the dispatcher's check of the subscription and that record can have the
            // next consume deliver that message again; after drain() it cannot. Holding the handler rules that out.
            MessageConsumer mc2 = occ.consume(co, handler);
            waitFor(handled, afterDrain + 50);
            holdNext.set(true);
            assertTrue(held.await(10, TimeUnit.SECONDS));
            mc2.close(); // while its handler holds a message
            assertTrue(mc2.isTerminated(), "close() finished the consumer at once");
            MessageConsumer mc3 = occ.consume(co, handler); // no wait for the handler of the closed one
            release.countDown();
            waitFor(handled, total);
            assertTrue(mc3.drain(DRAIN_TIMEOUT).get(40, TimeUnit.SECONDS));
            assertEquals(0, outOfOrder.get(), "every consume went on where the previous one left off");
            assertEquals(total, lastSeq.get());
            assertEquals(total, handled.get());
        });
    }

    // A closed connection ends the previous consume of an ordered consumer, so the next one fails on the closed
    // connection, not on "already receiving messages"
    @Test
    public void testOrderedConsumerAfterTheConnectionClosed() throws Exception {
        jsServer.run(admin -> {
            TestingStreamContainer tsc = new TestingStreamContainer(admin);
            fill(admin, tsc.subject(), 10);
            Connection nc = jsServer.connect();
            OrderedConsumerContext occ = nc.getStreamContext(tsc.stream)
                .createOrderedConsumer(new OrderedConsumerConfiguration().filterSubjects(tsc.subject()));
            AtomicInteger handled = new AtomicInteger();
            MessageConsumer mc = occ.consume(m -> handled.incrementAndGet());
            waitFor(handled, 10);
            nc.close();
            assertTrue(mc.isTerminated());
            assertThrows(IllegalStateException.class, () -> occ.consume(m -> {}));
        });
    }

    // ----------------------------------------------------------------------------------------------------
    // a pull being delivered at the drain: one server, a cluster, a leafnode
    // ----------------------------------------------------------------------------------------------------

    // A pull still being delivered when the drain unsubscribes: the server counts messages as delivered after it has
    // taken the UNSUB, which the client never receives. They come back after AckWait. The drain hands over everything
    // received, and with the messages sent again nothing is lost and nothing is handled twice.
    @Test
    public void testDrainWhileAPullIsDeliveredOnOneServer() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            fill(nc, tsc.subject(), 2000);
            String name = tsc.consumerName();
            nc.jetStreamManagement().addOrUpdateConsumer(tsc.stream, ConsumerConfiguration.builder()
                .durable(name).ackPolicy(AckPolicy.Explicit).ackWait(Duration.ofSeconds(4)).build());
            drainAndCollectTheRest(nc, nc, nc.getConsumerContext(tsc.stream, name), tsc.stream, name, 2000, "server");
        });
    }

    // The consumer leader is on another server than the client's, so the messages cross a route to the client's
    // server, and can still be on their way when the client's UNSUB is taken there.
    @Test
    public void testDrainInACluster() throws Exception {
        runInJsCluster((nc1, nc2, nc3) -> {
            String stream = stream();
            String subject = subject();
            StreamConfiguration sc = StreamConfiguration.builder()
                .name(stream).subjects(subject).storageType(StorageType.Memory).replicas(3).build();
            long until = System.currentTimeMillis() + 15_000;
            while (true) {
                try {
                    nc1.jetStreamManagement().addStream(sc);
                    break;
                }
                catch (JetStreamApiException | IOException e) {
                    if (System.currentTimeMillis() > until) {
                        throw e;
                    }
                    sleep(250); // the cluster is still electing its meta leader
                }
            }
            fill(nc1, subject, 2000);
            String name = name();
            ConsumerInfo ci = nc1.jetStreamManagement().addOrUpdateConsumer(stream, ConsumerConfiguration.builder()
                .durable(name).ackPolicy(AckPolicy.Explicit).ackWait(Duration.ofSeconds(4)).build());
            String leader = ci.getClusterInfo().getLeader();
            Connection nc = nc1;
            for (Connection c : Arrays.asList(nc1, nc2, nc3)) {
                if (!c.getServerInfo().getServerName().equals(leader)) {
                    nc = c;
                    break;
                }
            }
            assertNotEquals(leader, nc.getServerInfo().getServerName());
            drainAndCollectTheRest(nc, nc1, nc.getConsumerContext(stream, name), stream, name, 2000, "cluster");
        });
    }

    // The stream is on the hub and the client on the leafnode, so the pulls and the messages cross the leafnode
    // connection; nats-server newer than v2.14.0 also serves a waiting pull without interest for 2 s across it
    @Test
    public void testDrainThroughALeafnode() throws Exception {
        runInJsHubLeaf((hub, leaf) -> {
            String stream = stream();
            String subject = subject();
            hub.jetStreamManagement().addStream(StreamConfiguration.builder()
                .name(stream).subjects(subject).storageType(StorageType.Memory).build());
            fill(hub, subject, 2000);
            String name = name();
            hub.jetStreamManagement().addOrUpdateConsumer(stream, ConsumerConfiguration.builder()
                .durable(name).ackPolicy(AckPolicy.Explicit).ackWait(Duration.ofSeconds(4)).build());
            JetStreamOptions jso = JetStreamOptions.builder().domain(HUB_DOMAIN).build();
            ConsumerContext cc = leaf.getConsumerContext(stream, name, jso);
            drainAndCollectTheRest(leaf, hub, cc, stream, name, 2000, "leafnode");
        });
    }

    private static void drainAndCollectTheRest(Connection nc, Connection admin, ConsumerContext cc, String stream,
                                               String name, int total, String label) throws Exception {
        // small batches pulled one after another, so a pull is likely being delivered when the drain unsubscribes
        ConsumeOptions co = ConsumeOptions.builder().batchSize(50).build();
        Set<Long> handledByDrain = ConcurrentHashMap.newKeySet();
        AtomicInteger handledTwice = new AtomicInteger();
        MessageConsumer mc = cc.consume(co, m -> {
            if (!handledByDrain.add(m.metaData().streamSequence())) {
                handledTwice.incrementAndGet();
            }
            m.ack();
        });
        long until = System.currentTimeMillis() + 10_000;
        while (handledByDrain.size() < 300 && System.currentTimeMillis() < until) {
            sleep(1);
        }
        assertTrue(mc.drain(DRAIN_TIMEOUT).get(40, TimeUnit.SECONDS));
        int drained = handledByDrain.size();
        ConsumerInfo afterDrain = ackSettled(admin, stream, name);
        long deliveredAfterUnsub = afterDrain.getNumAckPending();

        // the messages delivered after the UNSUB come back after AckWait (4 s)
        Set<Long> handledAfter = ConcurrentHashMap.newKeySet();
        MessageConsumer again = cc.consume(co, m -> {
            if (handledByDrain.contains(m.metaData().streamSequence())) {
                handledTwice.incrementAndGet();
            }
            handledAfter.add(m.metaData().streamSequence());
            m.ack();
        });
        until = System.currentTimeMillis() + 20_000;
        while (handledByDrain.size() + handledAfter.size() < total && System.currentTimeMillis() < until) {
            sleep(10);
        }
        assertTrue(again.drain(DRAIN_TIMEOUT).get(40, TimeUnit.SECONDS));
        System.out.println("DRAIN-" + label + "| handledByDrain=" + drained
            + " deliveredAfterUnsub=" + deliveredAfterUnsub
            + " afterDrain=" + afterDrain.getDelivered().getConsumerSequence()
            + "/" + afterDrain.getAckFloor().getConsumerSequence()
            + " handledAfterAckWait=" + handledAfter.size() + " handledTwice=" + handledTwice.get());
        assertEquals(0, handledTwice.get(), "nothing the drain handed over came back");
        assertEquals(total, handledByDrain.size() + handledAfter.size(), "nothing was lost");
        ConsumerInfo end = ackSettled(admin, stream, name);
        assertEquals(0, end.getNumAckPending());
    }

    // ----------------------------------------------------------------------------------------------------
    // helpers
    // ----------------------------------------------------------------------------------------------------

    static class DrainErrorListener implements ErrorListener {
        final AtomicInteger alarms = new AtomicInteger();
        final List<Exception> exceptions = new CopyOnWriteArrayList<>();

        @Override
        public void heartbeatAlarm(Connection conn, JetStreamSubscription sub, long lastStreamSequence,
                                   long lastConsumerSequence) {
            alarms.incrementAndGet();
        }

        @Override
        public void exceptionOccurred(Connection conn, Exception exp) {
            exceptions.add(exp);
        }

        boolean eventually(java.util.function.Predicate<Exception> p) {
            long until = System.currentTimeMillis() + 3000;
            while (System.currentTimeMillis() < until) {
                for (Exception e : exceptions) {
                    if (p.test(e)) {
                        return true;
                    }
                }
                sleep(10);
            }
            return false;
        }
    }

    static void fill(Connection nc, String subject, int count) throws Exception {
        JetStream js = nc.jetStream();
        List<CompletableFuture<PublishAck>> acks = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            acks.add(js.publishAsync(subject, Integer.toString(i).getBytes(StandardCharsets.US_ASCII)));
        }
        for (CompletableFuture<PublishAck> f : acks) {
            f.get(10, TimeUnit.SECONDS);
        }
    }

    static String addDurable(Connection nc, TestingStreamContainer tsc, Object variant) throws Exception {
        String name = tsc.consumerName(variant);
        nc.jetStreamManagement().addOrUpdateConsumer(tsc.stream, ConsumerConfiguration.builder()
            .durable(name).ackPolicy(AckPolicy.Explicit).ackWait(ACK_WAIT).build());
        return name;
    }

    static void waitFor(AtomicInteger n, int atLeast) {
        long until = System.currentTimeMillis() + 10_000;
        while (n.get() < atLeast && System.currentTimeMillis() < until) {
            sleep(1);
        }
        assertTrue(n.get() >= atLeast, "reached " + n.get() + " of " + atLeast);
    }

    static void spinMicros(long micros) {
        long end = System.nanoTime() + micros * 1000;
        //noinspection StatementWithEmptyBody
        while (System.nanoTime() < end) {
        }
    }

    // Waits until the server has delivered the given count: a pull still being delivered when a drain unsubscribes
    // makes the server count messages as delivered that the client never receives, which come back after AckWait
    static void waitForDelivered(Connection nc, String stream, String name, long delivered) throws Exception {
        JetStreamManagement jsm = nc.jetStreamManagement();
        long until = System.currentTimeMillis() + 10_000;
        long now = jsm.getConsumerInfo(stream, name).getDelivered().getConsumerSequence();
        while (now < delivered && System.currentTimeMillis() < until) {
            sleep(5);
            now = jsm.getConsumerInfo(stream, name).getDelivered().getConsumerSequence();
        }
        assertTrue(now >= delivered, "the server delivered the whole pull: " + now + " of " + delivered);
    }

    // acks are sent without waiting for the server, so its count can lag
    static ConsumerInfo ackSettled(Connection nc, String stream, String name) throws Exception {
        JetStreamManagement jsm = nc.jetStreamManagement();
        ConsumerInfo ci = jsm.getConsumerInfo(stream, name);
        long until = System.currentTimeMillis() + 3000;
        while (ci.getNumAckPending() > 0 && System.currentTimeMillis() < until) {
            sleep(50);
            ci = jsm.getConsumerInfo(stream, name);
        }
        return ci;
    }

    static void assertEverythingDeliveredWasAcked(Connection nc, String stream, String name, int handled)
        throws Exception
    {
        ConsumerInfo ci = ackSettled(nc, stream, name);
        assertEquals(ci.getDelivered().getConsumerSequence(), handled, "every message delivered was handled");
        assertEquals(0, ci.getNumAckPending(), "and acked");
        assertEquals(ci.getDelivered().getConsumerSequence(), ci.getAckFloor().getConsumerSequence());
    }
}
