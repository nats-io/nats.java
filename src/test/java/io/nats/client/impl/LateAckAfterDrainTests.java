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
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A message the application takes with nextMessage() counts as handled once taken, so a drain completes while the
 * application may still hold messages it has not acknowledged. Acknowledgements sent seconds after the subscription or
 * the consumer was drained or closed, within the consumer's AckWait and with the connection open, are counted by the
 * server.
 */
public class LateAckAfterDrainTests extends JetStreamTestBase {

    private static final Duration ACK_WAIT = Duration.ofSeconds(60);
    private static final long LATE_ACK_DELAY_MILLIS = 2500;
    private static final int MESSAGES = 10;
    private static final Duration TAKE_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(5);

    @Test
    public void testLegacyPushSyncSubscriptionDrain() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            jsPublish(nc.jetStream(), tsc.subject(), MESSAGES);
            String name = tsc.consumerName();
            JetStreamSubscription sub = nc.jetStream().subscribe(tsc.subject(),
                PushSubscribeOptions.builder().configuration(explicit(name).build()).build());
            List<Message> taken = new ArrayList<>();
            while (taken.size() < MESSAGES) {
                Message m = sub.nextMessage(TAKE_TIMEOUT);
                assertNotNull(m);
                taken.add(m);
            }
            assertTrue(sub.drain(DRAIN_TIMEOUT).get(10, TimeUnit.SECONDS));
            assertFalse(sub.isActive());
            lateAckAndAssertCounted(nc, tsc.stream, name, taken);
        });
    }

    @Test
    public void testLegacyPullSubscriptionDrain() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            jsPublish(nc.jetStream(), tsc.subject(), MESSAGES);
            String name = tsc.consumerName();
            JetStreamSubscription sub = nc.jetStream().subscribe(tsc.subject(),
                PullSubscribeOptions.builder().configuration(explicit(name).build()).build());
            sub.pull(MESSAGES);
            List<Message> taken = new ArrayList<>();
            while (taken.size() < MESSAGES) {
                Message m = sub.nextMessage(TAKE_TIMEOUT);
                assertNotNull(m);
                taken.add(m);
            }
            assertTrue(sub.drain(DRAIN_TIMEOUT).get(10, TimeUnit.SECONDS));
            lateAckAndAssertCounted(nc, tsc.stream, name, taken);
        });
    }

    @Test
    public void testIterateDrain() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            jsPublish(nc.jetStream(), tsc.subject(), MESSAGES);
            ConsumerContext cc = nc.getStreamContext(tsc.stream)
                .createOrUpdateConsumer(explicit(tsc.consumerName()).build());
            IterableConsumer ic = cc.iterate();
            List<Message> taken = take(ic);
            assertTrue(ic.drain(DRAIN_TIMEOUT).get(10, TimeUnit.SECONDS));
            assertTrue(ic.isTerminated());
            lateAckAndAssertCounted(nc, tsc.stream, cc.getConsumerName(), taken);
        });
    }

    @Test
    public void testIterateClose() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            jsPublish(nc.jetStream(), tsc.subject(), MESSAGES);
            ConsumerContext cc = nc.getStreamContext(tsc.stream)
                .createOrUpdateConsumer(explicit(tsc.consumerName()).build());
            IterableConsumer ic = cc.iterate();
            List<Message> taken = take(ic);
            ic.close();
            lateAckAndAssertCounted(nc, tsc.stream, cc.getConsumerName(), taken);
        });
    }

    @Test
    public void testFetchDrain() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            jsPublish(nc.jetStream(), tsc.subject(), MESSAGES);
            ConsumerContext cc = nc.getStreamContext(tsc.stream)
                .createOrUpdateConsumer(explicit(tsc.consumerName()).build());
            FetchConsumer fc = cc.fetch(
                FetchConsumeOptions.builder().maxMessages(MESSAGES * 2).expiresIn(10_000).build());
            List<Message> taken = new ArrayList<>();
            while (taken.size() < MESSAGES) {
                Message m = fc.nextMessage();
                assertNotNull(m);
                taken.add(m);
            }
            assertTrue(fc.drain(DRAIN_TIMEOUT).get(10, TimeUnit.SECONDS));
            assertNull(fc.nextMessage());
            lateAckAndAssertCounted(nc, tsc.stream, cc.getConsumerName(), taken);
        });
    }

    // AckAll: the ack of the last message, sent late, acknowledges all of them
    @Test
    public void testIterateDrainAckAllLastOnly() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            jsPublish(nc.jetStream(), tsc.subject(), MESSAGES);
            ConsumerContext cc = nc.getStreamContext(tsc.stream).createOrUpdateConsumer(ConsumerConfiguration.builder()
                .durable(tsc.consumerName()).ackPolicy(AckPolicy.All).ackWait(ACK_WAIT).build());
            IterableConsumer ic = cc.iterate();
            List<Message> taken = take(ic);
            assertTrue(ic.drain(DRAIN_TIMEOUT).get(10, TimeUnit.SECONDS));
            lateAckAndAssertCounted(nc, tsc.stream, cc.getConsumerName(),
                Collections.singletonList(taken.get(taken.size() - 1)));
        });
    }

    // An ephemeral consumer whose inactive threshold is longer than the delay. With the default threshold, nats-server
    // before 2.11.7 deletes the consumer before the late acks, which then fail silently; that case is not tested here.
    @Test
    public void testIterateDrainEphemeralWithLongInactiveThreshold() throws Exception {
        jsServer.run(nc -> {
            TestingStreamContainer tsc = new TestingStreamContainer(nc);
            jsPublish(nc.jetStream(), tsc.subject(), MESSAGES);
            ConsumerContext cc = nc.getStreamContext(tsc.stream).createOrUpdateConsumer(
                explicit(null).inactiveThreshold(Duration.ofSeconds(60)).build());
            IterableConsumer ic = cc.iterate();
            List<Message> taken = take(ic);
            assertTrue(ic.drain(DRAIN_TIMEOUT).get(10, TimeUnit.SECONDS));
            lateAckAndAssertCounted(nc, tsc.stream, cc.getConsumerName(), taken);
        });
    }

    private static ConsumerConfiguration.Builder explicit(String durable) {
        return ConsumerConfiguration.builder().durable(durable).ackPolicy(AckPolicy.Explicit).ackWait(ACK_WAIT);
    }

    private static List<Message> take(IterableConsumer ic) throws Exception {
        List<Message> taken = new ArrayList<>();
        while (taken.size() < MESSAGES) {
            Message m = ic.nextMessage(TAKE_TIMEOUT);
            assertNotNull(m);
            taken.add(m);
        }
        return taken;
    }

    // sleeps past the drain or close, acks, and checks the server counted every ack: nothing pending, the ack floor at
    // the last message, nothing sent again
    private static void lateAckAndAssertCounted(Connection nc, String stream, String consumer, List<Message> toAck)
        throws Exception
    {
        Thread.sleep(LATE_ACK_DELAY_MILLIS);
        JetStreamManagement jsm = nc.jetStreamManagement();
        ConsumerInfo before = jsm.getConsumerInfo(stream, consumer);
        assertEquals(MESSAGES, before.getNumAckPending(), "nothing was acked before");
        for (Message m : toAck) {
            m.ack(); // throws if the ack cannot be sent
        }
        nc.flush(Duration.ofSeconds(2));
        ConsumerInfo ci = jsm.getConsumerInfo(stream, consumer);
        long until = System.currentTimeMillis() + 3000;
        while (ci.getAckFloor().getStreamSequence() < MESSAGES && System.currentTimeMillis() < until) {
            Thread.sleep(100);
            ci = jsm.getConsumerInfo(stream, consumer);
        }
        assertEquals(0, ci.getNumAckPending(), ci.toString());
        assertEquals(MESSAGES, ci.getAckFloor().getStreamSequence(), ci.toString());
        assertEquals(0, ci.getRedelivered(), ci.toString());
    }
}
