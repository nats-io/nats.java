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

package io.nats.client;

import io.nats.client.api.ConsumerInfo;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * The MessageConsumer interface is the core interface replacing
 * a subscription for a simplified consumer.
 * <p>
 * A consumer stops in one of two ways. {@link #drain(Duration) drain} is the graceful stop: it asks the server for no
 * more messages and hands every message already received to the handler, or to {@code nextMessage}, before it
 * completes. {@link #close()} is the immediate stop: it discards the messages received and not yet handed over, which
 * the server sends again once the consumer's AckWait has passed.
 */
public interface MessageConsumer extends AutoCloseable {
    /**
     * Gets the consumer name associated with the subscription.
     * For simplified consumers, this value can be null unless
     * the consumer info was manually read via {@link #getConsumerInfo()}.
     * @return the consumer name
     */
    String getConsumerName();

    /**
     * Gets information about the consumer behind this subscription.
     * @return consumer information
     * @throws IOException covers various communication issues with the NATS
     *         server, such as timeout or interruption
     * @throws JetStreamApiException the request had an error related to the data
     */
    ConsumerInfo getConsumerInfo() throws IOException, JetStreamApiException;

    /**
     * Gets information about the consumer behind this subscription.
     * This returns the last read version of Consumer Info,
     * which could be null or out of date.
     * @return consumer information
     */
    ConsumerInfo getCachedConsumerInfo();

    /**
     * Stops the consumer at once, the same as {@link #close()}: no more messages are asked for, and the messages
     * received and not yet handed over are discarded. On a consumer made by {@code fetch}, the rest of the batch is
     * discarded. During a drain of the connection ({@link Connection#drain(Duration)}), it stops new pulls but leaves
     * the messages received to the connection's drain, which hands them over.
     * @deprecated an alias of {@link #close()}, to be removed in the next major version. Use {@link #drain(Duration)}
     * to stop gracefully, handing over every message already received, or {@link #close()} to stop at once.
     */
    @Deprecated
    void stop();

    /**
     * The immediate stop: unsubscribes at once. No more messages are asked for, and the messages received and not
     * yet handed over are discarded; a handler already running finishes. The server sends the discarded messages
     * again once the consumer's AckWait has passed. During the consumer's own {@link #drain(Duration) drain}, close
     * aborts it, discarding what the drain still held, and the drain's future completes with false.
     * <p>
     * During a drain of the connection ({@link Connection#drain(Duration)}), close stops new pulls but does not
     * unsubscribe: it leaves the messages received to the connection's drain, which hands them over. So a consumer
     * can be stopped and closed right after the connection drain starts.
     * <p>
     * An ordered consumer can consume again right after close. A message the closed consumer's dispatcher was about
     * to hand over at the close may then be delivered again by the new one; after a completed
     * {@link #drain(Duration) drain} it is not.
     * <p>
     * To stop gracefully, drain before the close, for example:
     * <pre>
     * try (MessageConsumer mc = consumerContext.consume(handler)) {
     *     // ...
     *     boolean drained = mc.drain(Duration.ofSeconds(10)).get();
     * }
     * </pre>
     */
    @Override
    void close() throws Exception;

    /**
     * The graceful stop. The consumer asks the server for no more messages and unsubscribes, which also ends the pull
     * requests still open on the server, then hands every message it has received over: to the handler for a
     * consumer made by {@code consume}, to {@code nextMessage} for one made by {@code iterate} or {@code fetch}. The
     * future completes once the last of them was handled.
     * <p>
     * A message counts as handled once its handler returned, or once {@code nextMessage} returned it, as in the
     * other NATS clients. Once the drain starts, {@code nextMessage} returns the messages already received without
     * waiting for new ones, then null every time; {@link #isTerminated()} tells a loop over {@code nextMessage} when
     * it is done. A message the server sends after the unsubscribe is not received; the server sends it again once
     * the consumer's AckWait has passed.
     * <p>
     * The application acknowledges a message it took after the drain as before: the acknowledgement goes out on the
     * connection, which the drain leaves open, and the server counts it within the consumer's AckWait. So drain the
     * consumer, let the loop acknowledge its messages and end, then drain or close the connection. A connection
     * drained or closed first fails the acknowledgement of a message still in hand. On nats-server before 2.11.7, an
     * ephemeral consumer with the default inactive threshold can be deleted before such a late acknowledgement
     * arrives, and the acknowledgement fails silently: acknowledge before draining or closing it, or give the
     * consumer an {@code inactiveThreshold} longer than the application takes to finish a message.
     * <p>
     * The future always completes normally: with true when every message received was handled within the timeout,
     * with false otherwise, the cause sent to the connection's {@link ErrorListener}. It completes with false when the
     * timeout passes, the remaining messages then discarded; when {@link #close()} aborts the drain; and when the
     * consumer or its connection was closed before. A second call returns the same future and ignores its timeout.
     * <p>
     * The drain of a consumer made by {@code consume} completes only once its handler has returned, so do not wait on
     * the future in that handler: call drain and return. Waiting there blocks until the timeout, and the future holds
     * false; with no timeout it blocks forever.
     *
     * @param timeout the time the drain may take; null or zero means no limit
     * @return a future holding true when every message received was handled, and false otherwise
     */
    @NonNull
    default CompletableFuture<Boolean> drain(@Nullable Duration timeout) {
        throw new UnsupportedOperationException("drain is not implemented by " + getClass().getName());
    }

    /**
     * Whether the consumer is done: it was drained or closed, or a consumer made by {@code fetch} handed over its
     * last message, or its connection was closed, and it has nothing left to hand over, so {@code nextMessage}
     * returns null from now on. A loop over {@code nextMessage} ends on it after a {@link #drain(Duration) drain}, as
     * a loop over an {@code ExecutorService} ends on {@code isTerminated()} after a {@code shutdown()}.
     * @return true when the consumer is done
     */
    default boolean isTerminated() {
        throw new UnsupportedOperationException("isTerminated is not implemented by " + getClass().getName());
    }

    /**
     * Stopped indicates whether consuming has been stopped: no more messages are asked for. It is true once
     * {@link #drain(Duration) drain} or {@link #close()} was called, and for a consumer made by {@code fetch} also once
     * its pull was ended by a status from the server, such as the request timing out.
     * @return the stopped flag
     */
    boolean isStopped();

    /**
     * Finished indicates the consumer has stopped and holds nothing more for the application.
     * @return the finished flag
     * @deprecated finished does not tell whether the messages received were handled. Use the future of
     * {@link #drain(Duration)}, which completes once every message received was handled, or
     * {@link #isTerminated()} to end a loop over {@code nextMessage}.
     */
    @Deprecated
    boolean isFinished();
}
