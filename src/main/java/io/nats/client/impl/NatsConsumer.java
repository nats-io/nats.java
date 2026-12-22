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

import io.nats.client.Consumer;
import io.nats.client.NatsSystemClock;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

abstract class NatsConsumer implements Consumer {

    NatsConnection connection;
    private final AtomicLong maxMessages;
    private final AtomicLong maxBytes;
    private final AtomicLong droppedMessages;
    private final AtomicLong messagesDelivered;
    private final AtomicBoolean slow;
    private final AtomicReference<CompletableFuture<Boolean>> drainingFuture;

    NatsConsumer(NatsConnection conn) {
        this.connection = conn;
        this.maxMessages = new AtomicLong(Consumer.DEFAULT_MAX_MESSAGES);
        this.maxBytes = new AtomicLong(Consumer.DEFAULT_MAX_BYTES);
        this.droppedMessages = new AtomicLong();
        this.messagesDelivered = new AtomicLong(0);
        this.slow = new AtomicBoolean(false);
        this.drainingFuture = new AtomicReference<>();
    }

    /**
     * Set limits on the maximum number of messages, or maximum size of messages
     * this consumer will hold before it starts to drop new messages waiting.
     * <p>
     * Messages are dropped as they encounter a full queue, which is to say, new
     * messages are dropped rather than old messages. If a queue is 10 deep and
     * fills up, the 11th message is dropped.
     * <p>
     * Any value less than or equal to zero means unlimited and will be stored as 0.
     * @param maxMessages the maximum message count to hold, defaults to
     *                    {@value #DEFAULT_MAX_MESSAGES}.
     * @param maxBytes    the maximum bytes to hold, defaults to
     *                    {@value #DEFAULT_MAX_BYTES}.
     */
    public void setPendingLimits(long maxMessages, long maxBytes) {
        this.maxMessages.set(maxMessages <= 0 ? 0 : maxMessages);
        this.maxBytes.set(maxBytes <= 0 ? 0 : maxBytes);
    }

    /**
     * @return the pending message limit set by {@link #setPendingLimits(long, long)
     *         setPendingLimits}.
     */
    public long getPendingMessageLimit() {
        return this.maxMessages.get();
    }

    /**
     * @return the pending byte limit set by {@link #setPendingLimits(long, long)
     *         setPendingLimits}.
     */
    public long getPendingByteLimit() {
        return this.maxBytes.get();
    }

    /**
     * The number of messages currently in the queue, subject to the limits set by
     * {@link #setPendingLimits(long, long) setPendingLimits}.
     * @return the number of messages, or -1 if the queue is not available
     */
    public long getPendingMessageCount() {
        ConsumerMessageQueue copy = getMessageQueue();
        return copy == null ? -1 : copy.length();
    }

    /**
     * The cumulative size of the messages currently in the queue, subject to the limits set
     * by {@link #setPendingLimits(long, long) setPendingLimits}.
     * @return the number of bytes, or -1 if the queue is not available
     */
    public long getPendingByteCount() {
        ConsumerMessageQueue copy = getMessageQueue();
        return copy == null ? -1 : copy.sizeInBytes();
    }

    /**
     * @return the total number of messages delivered to this consumer, for all
     *         time.
     */
    public long getDeliveredCount() {
        return this.messagesDelivered.get();
    }

    void incrementDeliveredCount() {
        this.messagesDelivered.incrementAndGet();
    }

    void incrementDroppedCount() {
        this.droppedMessages.incrementAndGet();
    }

    /**
     * @return the number of messages dropped from this consumer, since the last
     *         call to {@link #clearDroppedCount}.
     */
    public long getDroppedCount() {
        return this.droppedMessages.get();
    }

    /**
     * Reset the drop count to 0.
     */
    public void clearDroppedCount() {
        this.droppedMessages.set(0);
    }

    void markSlow() {
        this.slow.set(true);
    }

    void markNotSlow() {
        this.slow.set(false);
    }

    boolean isMarkedSlow() {
        return this.slow.get();
    }

    enum DeliverabilityState {
        AVAILABLE,
        FULL,
        NOT_AVAILABLE
    }

    // The queue is supplied by the caller rather than looked up here, so the caller's single
    // read of the reference is the only read on the delivery path - the queue this judges is
    // provably the same object the caller then pushes to. Looking it up again in here would
    // let an invalidate() on another thread come between the verdict and the push.
    DeliverabilityState getDeliverabilityState(ConsumerMessageQueue queue) {
        if (queue == null) {
            return DeliverabilityState.NOT_AVAILABLE;
        }

        long ml = maxMessages.get();
        if (ml > 0 && queue.length() >= ml) {
            return DeliverabilityState.FULL;
        }

        long bl = maxBytes.get();
        if (bl > 0 && queue.sizeInBytes() >= bl) {
            return DeliverabilityState.FULL;
        }

        return DeliverabilityState.AVAILABLE;
    }

    void markDraining(CompletableFuture<Boolean> future) {
        this.drainingFuture.set(future);
    }

    void markUnsubedForDrain() {
        ConsumerMessageQueue copy = getMessageQueue();
        if (copy != null) {
            copy.drain();
        }
    }

    CompletableFuture<Boolean> getDrainingFuture() {
        return this.drainingFuture.get();
    }

    boolean isDraining() {
        return this.drainingFuture.get() != null;
    }

    boolean isDrained() {
        // The count is -1 once the queue is gone, and a consumer with no queue has
        // nothing left to drain. Capture the drain result before cleanup removes it.
        return isDraining() && this.getPendingMessageCount() <= 0;
    }

    /**
    * Drain tells the consumer to process in flight, or cached messages, but stop receiving new ones. The library will
    * flush the unsubscribe call(s) insuring that any publish calls made by this client are included. When all messages
    * are processed the consumer effectively becomes unsubscribed.
    * 
    * @param timeout The time to wait for the drain to succeed, pass 0 to wait
    *                    forever. Drain involves moving messages to and from the server
    *                    so a very short timeout is not recommended.
    * @return A future containing true if draining succeeded, or false if it timed out or was interrupted
    * @throws InterruptedException if the thread is interrupted
    */
   public CompletableFuture<Boolean> drain(Duration timeout) throws InterruptedException {
       if (!this.isActive() || this.connection==null) {
           throw new IllegalStateException("Consumer is closed");
       }

       if (isDraining()) {
           return this.getDrainingFuture();
       }

       // one budget for the whole drain, counted from this call, as for the drain of the connection: the flush and the
       // wait for the consumer to drain share it
       final long startNanos = NatsSystemClock.nanoTime();
       final long budgetNanos = NatsConnection.drainBudgetNanos(timeout);

       final CompletableFuture<Boolean> tracker = new CompletableFuture<>();
       this.markDraining(tracker);
       this.sendUnsubForDrain();

       try {
           // Flush and wait up to the time left
           this.connection.flush(drainFlushTimeout(timeout, startNanos, budgetNanos));
       } catch (TimeoutException e) {
           this.connection.processException(e);
       }

       this.markUnsubedForDrain();

        // Wait for the time left or consumer is drained
        // Skipped if conn is draining
        connection.getExecutor().submit(() -> {
            boolean drained = false;
            try {
                while (NatsConnection.drainTimeLeftNanos(startNanos, budgetNanos) > 0 && !Thread.interrupted()) {
                    if (this.isDrained()) {
                        drained = true;
                        break;
                    }
                    //noinspection BusyWait
                    Thread.sleep(1); // Sleep 1 milli
                }
                if (!drained) {
                    // the budget can run out during the flush or the sleep, after the consumer drained
                    drained = this.isDrained();
                }

                this.cleanUpAfterDrain();
            } catch (InterruptedException e) {
                this.connection.processException(e);
                Thread.currentThread().interrupt();
            } finally {
                tracker.complete(drained);
            }
       });

       return getDrainingFuture();
   }

    // The timeout of the flush of a drain: the time left of the drain's budget, at least a nanosecond, so a spent
    // budget is not taken as no limit. A drain without a limit gives flush() its timeout as it came: null and negative
    // do not wait for a connection, zero does; one too long to count in nanoseconds is zero, which waits without limit.
    private static Duration drainFlushTimeout(Duration timeout, long startNanos, long budgetNanos) {
        if (budgetNanos < 0) {
            return timeout == null || timeout.isNegative() || timeout.isZero() ? timeout : Duration.ZERO;
        }
        return Duration.ofNanos(Math.max(1, NatsConnection.drainTimeLeftNanos(startNanos, budgetNanos)));
    }

    /**
     * @return whether this consumer is still processing messages. For a
     *         subscription the answer is false after unsubscribe. For a dispatcher,
     *         false after stop.
     */
    public abstract boolean isActive();

    abstract ConsumerMessageQueue getMessageQueue();

    /**
     * Called during drain to tell the consumer to send appropriate unsub requests
     * to the connection.
     * 
     * A subscription will unsub itself, while a dispatcher will unsub all of its
     * subscriptions.
     */
    abstract void sendUnsubForDrain();

    /**
     * Abstract method, called by the connection when the drain is complete.
     */
    abstract void cleanUpAfterDrain();
}
