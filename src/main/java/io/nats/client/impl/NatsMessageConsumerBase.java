// Copyright 2020-2026 The NATS Authors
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

import io.nats.client.JetStreamApiException;
import io.nats.client.MessageConsumer;
import io.nats.client.NatsSystemClock;
import io.nats.client.PullRequestOptions;
import io.nats.client.api.ConsumerInfo;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

abstract class NatsMessageConsumerBase implements MessageConsumer, PullManagerObserver {
    // volatile: a re-subscribe after a heartbeat alarm or a sequence gap replaces them on another thread
    protected volatile NatsJetStreamPullSubscription sub;
    protected volatile PullMessageManager pmm;
    protected final AtomicBoolean stopped;
    protected final AtomicBoolean finished;
    protected ConsumerInfo cachedConsumerInfo;
    protected String consumerName;

    // Orders a drain, a close and a re-subscribe: each holds it while it reads or changes the state and the
    // subscription, so a re-subscribe that comes first is the subscription the drain or close ends, and one that comes
    // after sees the drain or close and does nothing. The reader thread never takes it, so a re-subscribe, which waits
    // for the reply of a JetStream API request, can hold it.
    protected final Object stateLock;

    // the future of the drain, set once drain() is called
    private final AtomicReference<CompletableFuture<Boolean>> drainFuture;

    // ended by an immediate stop, close() or stop(), or by an error, which may have discarded messages received
    protected final AtomicBoolean closed;

    NatsMessageConsumerBase(ConsumerInfo cachedConsumerInfo) {
        this.cachedConsumerInfo = cachedConsumerInfo;
        if (cachedConsumerInfo != null) {
            this.consumerName = cachedConsumerInfo.getName();
        }
        this.stopped = new AtomicBoolean(false);
        this.finished = new AtomicBoolean(false);
        this.stateLock = new Object();
        this.drainFuture = new AtomicReference<>();
        this.closed = new AtomicBoolean(false);
    }

    void setConsumerName(String consumerName) {
        this.consumerName = consumerName;
    }

    void initSub(NatsJetStreamPullSubscription sub, boolean clearCachedConsumerInfo) {
        this.sub = sub;
        this.consumerName = sub.getConsumerName();
        if (clearCachedConsumerInfo) {
            cachedConsumerInfo = null;
        }
        pmm = (PullMessageManager)sub.manager;
    }

    protected void rePull() {
        // may or may not be implemented
        // fetch does not implement
    }

    /**
     * {@inheritDoc}
     */
    public boolean isStopped() {
        return stopped.get();
    }

    /**
     * {@inheritDoc}
     */
    public boolean isFinished() {
        return finished.get();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean isTerminated() {
        if (finished.get()) {
            return true;
        }
        NatsJetStreamPullSubscription s = sub;
        if (s == null) {
            return false;
        }
        // The subscription of a drain is gone once the drain has handed everything over, or was ended: the drain
        // marks the consumer finished right after. A closed connection ends the consumer for good: its subscription
        // is gone and is not made again.
        return (isDraining() && !s.isActive()) || s.connection.isClosed();
    }

    boolean isDraining() {
        return drainFuture.get() != null;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public String getConsumerName() {
        if (consumerName == null && cachedConsumerInfo != null) {
            consumerName = cachedConsumerInfo.getName();
        }
        return consumerName;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ConsumerInfo getConsumerInfo() throws IOException, JetStreamApiException {
        if (cachedConsumerInfo == null) {
            cachedConsumerInfo = sub.getConsumerInfo();
            consumerName = cachedConsumerInfo.getName();
        }
        return cachedConsumerInfo;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ConsumerInfo getCachedConsumerInfo() {
        return cachedConsumerInfo;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public void stop() {
        closeNow();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void close() throws Exception {
        closeNow();
    }

    // The immediate stop: the subscription is unsubscribed and dropped at once, which discards what it still held.
    // Once this consumer's drain has started, also one that failed, the subscription drains, so unsubscribe() would do
    // nothing: the connection drops it, and a drain under way is aborted, its future completing with false. A
    // subscription that drains because its connection or dispatcher drains is left to that drain, which hands over
    // what it holds, as close() always did: the stop takes no more pulls and no heartbeat alarm.
    protected void closeNow() {
        CompletableFuture<Boolean> drain;
        synchronized (stateLock) {
            closed.set(true);
            stopped.set(true);
            drain = drainFuture.get();
            if (drain == null && drainingWithItsConnection()) {
                shutdownSub(); // unsubscribe() does nothing while it drains; the heartbeat timer stops
                if (!sub.isActive()) {
                    finished.set(true); // the connection's drain is over, nothing is left to hand over
                }
            }
            else {
                discardSub();
                finished.set(true);
            }
        }
        if (drain != null && drain.complete(false)) {
            report(new IllegalStateException("The drain of consumer " + getConsumerName()
                + " was aborted by close()."));
        }
    }

    // Whether the subscription drains with its connection or its dispatcher, not with this consumer's drain
    private boolean drainingWithItsConnection() {
        NatsJetStreamPullSubscription s = sub;
        if (s == null) {
            return false;
        }
        NatsDispatcher d = s.getNatsDispatcher();
        return s.isDraining() || (d != null && d.isDraining());
    }

    // A natural end, such as a fetch that handed over its last message
    protected void fullClose() {
        stopped.set(true);
        finished.set(true);
        shutdownSub();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Boolean> drain(@Nullable Duration timeout) {
        // one budget from this call, as for the drain of a subscription or a connection
        long startNanos = NatsSystemClock.nanoTime();
        long budgetNanos = NatsConnection.drainBudgetNanos(timeout);

        CompletableFuture<Boolean> future = new CompletableFuture<>();
        NatsJetStreamPullSubscription s;
        synchronized (stateLock) {
            CompletableFuture<Boolean> existing = drainFuture.get();
            if (existing != null) {
                return existing;
            }
            markDraining(future);
            s = sub;
            if (closed.get()) {
                endDrain(future, false,
                    new IllegalStateException("Consumer " + getConsumerName() + " was closed before the drain."));
                return future;
            }
            if (finished.get()) {
                endDrain(future, true, null); // a fetch that handed over its last message has nothing left
                return future;
            }
        }

        // No alarm during the drain: no message or heartbeat comes after its UNSUB, and the handover of what was
        // received may take longer than the alarm period. The subscription's drain shuts the timer down too.
        PullMessageManager m = pmm;
        if (m != null) {
            m.shutdownHeartbeatTimer();
        }

        // the queue of a subscription without a dispatcher, kept to count what is left once the subscription drops it
        ConsumerMessageQueue queue = s.getMessageQueue();
        // A drain of the subscription that fails, as when this thread is interrupted while its flush waits, leaves
        // the subscription draining, which unsubscribe() then leaves alone, with what it holds and its queue still
        // waiting for messages. The drain fails, so the subscription is dropped with what it holds, as close() does.
        CompletableFuture<Boolean> subDrain;
        try {
            subDrain = s.drain(timeLeft(timeout, startNanos, budgetNanos));
        }
        catch (InterruptedException e) {
            discardSub(); // before the interrupt is restored, which would keep its UNSUB from being queued
            endDrain(future, false, e);
            Thread.currentThread().interrupt();
            return future;
        }
        catch (RuntimeException e) {
            // the subscription was closed, by its connection or by close() since the state was set, or the task that
            // waits for its drain was refused
            discardSub();
            endDrain(future, false, e);
            return future;
        }

        // The subscription's drain judges by what it can see, which a closed connection takes away: it drops the
        // subscription from its dispatcher, or drops its queue, which looks drained, and it interrupts the wait, which
        // reports false even when the last message had been handled, as when a connection drain follows at once. The
        // counts stay where the close left them, so the verdict is the count's: nothing left, everything handed over.
        subDrain.whenComplete((drained, t) -> {
            if (t != null) {
                endDrain(future, false, t);
                return;
            }
            boolean handedOver = nothingLeft(s, queue);
            if (Boolean.TRUE.equals(drained)) {
                if (handedOver) {
                    endDrain(future, true, null);
                }
                else {
                    endDrain(future, false, new IllegalStateException("The connection of consumer "
                        + getConsumerName() + " closed before the drain handed over every message received."));
                }
            }
            else if (handedOver && NatsConnection.drainTimeLeftNanos(startNanos, budgetNanos) > 0) {
                // the wait was interrupted before its timeout, after the last message was handled; after a timeout
                // the subscription was dropped, and a dispatcher counts down what it then skips
                endDrain(future, true, null);
            }
            else {
                String within = budgetNanos < 0 ? "" : " within " + timeout;
                endDrain(future, false, new TimeoutException("The drain of consumer " + getConsumerName()
                    + " did not complete" + within + ": the messages it still held were discarded."));
            }
        });
        return future;
    }

    // Sets the draining state, under stateLock. From here no new pull is made, no heartbeat alarm or sequence gap
    // subscribes again, and no pending update closes the subscription: the drain ends it.
    protected void markDraining(CompletableFuture<Boolean> future) {
        drainFuture.set(future);
        stopped.set(true);
    }

    // Whether the subscription handed over every message it received: none waits in its queue, or, on a dispatcher,
    // in the dispatcher's queue or handler
    private static boolean nothingLeft(NatsJetStreamPullSubscription s, ConsumerMessageQueue queue) {
        return queue == null ? s.getDispatcherPending() <= 0 : queue.length() <= 0;
    }

    // The time left of the drain's budget for the drain of the subscription; null when the drain has no limit
    private static Duration timeLeft(Duration timeout, long startNanos, long budgetNanos) {
        if (budgetNanos < 0) {
            return timeout; // null, zero or negative: no limit for the subscription's drain either
        }
        return Duration.ofNanos(Math.max(1, NatsConnection.drainTimeLeftNanos(startNanos, budgetNanos)));
    }

    // finished before the future completes, so a caller woken by the future sees it, as an ordered consumer's next
    // consume does
    private void endDrain(CompletableFuture<Boolean> future, boolean drained, Throwable cause) {
        finished.set(true);
        if (future.complete(drained) && !drained && cause != null) {
            report(cause);
        }
    }

    private void report(Throwable cause) {
        NatsJetStreamPullSubscription s = sub;
        if (s != null && s.connection != null) {
            s.connection.processException(cause instanceof Exception ? (Exception) cause : new Exception(cause));
        }
    }

    protected void shutdownSub() {
        try {
            if (sub.isActive()) {
                if (sub.getNatsDispatcher() != null) {
                    sub.getDispatcher().unsubscribe(sub);
                }
                else {
                    sub.unsubscribe();
                }
            }
        }
        catch (Throwable ignore) {
            // nothing to do
        }
        if (pmm != null) {
            try {
                pmm.shutdownHeartbeatTimer();
            }
            catch (Throwable ignore) {
                // nothing to do
            }
        }
    }

    // Unsubscribes the subscription at once, also while it drains, when unsubscribe() does nothing, and when its
    // dispatcher is closed or draining: the connection drops it from its subscriptions and from its dispatcher, the
    // messages queued for it are discarded, a reader waiting in nextMessage returns, and an UNSUB goes out, in case a
    // drain has not sent its own.
    private void discardSub() {
        try {
            if (sub.isActive()) {
                sub.connection.unsubscribe(sub, -1);
            }
        }
        catch (Throwable ignore) {
            // nothing to do, a closed connection has dropped it already
        }
        if (pmm != null) {
            try {
                pmm.shutdownHeartbeatTimer();
            }
            catch (Throwable ignore) {
                // nothing to do
            }
        }
    }

    static class PinnablePullRequestOptions extends PullRequestOptions {
        final String pinId;

        public PinnablePullRequestOptions(String pinId, Builder b) {
            super(b);
            this.pinId = pinId;
        }

        @Override
        protected String getPinId() {
            return pinId;
        }
    }
}
