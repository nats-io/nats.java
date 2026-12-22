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

import java.time.Duration;

/**
 * A simplified consumer that does endless consume on the style of an iterator.
 * <p>
 * To stop it gracefully, call {@link #drain(Duration) drain} and keep reading until {@link #isTerminated()}:
 * <pre>
 * // the reading thread
 * while (!consumer.isTerminated()) {
 *     Message msg = consumer.nextMessage(Duration.ofSeconds(1));
 *     if (msg != null) {
 *         // handle the message
 *         msg.ack();
 *     }
 * }
 *
 * // the thread that stops it, which waits for the reading thread before it drains or closes the connection
 * consumer.drain(Duration.ofSeconds(10));
 * </pre>
 */
public interface IterableConsumer extends MessageConsumer {
    /**
     * Read the next message. Return null if the calls times out.
     * Use a timeout of 0 to wait indefinitely. This could still be interrupted if
     * the subscription is unsubscribed or the client connection is closed.
     * <p>
     * A message counts as handled once this method returned it: a {@link #drain(Duration) drain} completes once the
     * last message received was returned, and the application acknowledges it afterwards, which the server counts
     * while the connection is open and within the consumer's AckWait. Once the drain starts, this method returns the
     * messages already received without waiting for new ones, then null every time; after {@link #close()} it
     * returns null, unless the connection is draining, which hands the messages received over.
     * {@link #isTerminated()} says when there is nothing more to read.
     * @param timeout the maximum time to wait
     * @return the next message for this subscriber or null if there is a timeout
     * @throws InterruptedException if one is thrown, in order to propagate it up
     * @throws JetStreamStatusCheckedException an exception representing a status that requires attention,
     *         such as the consumer was deleted on the server in the middle of use.
     */
    Message nextMessage(Duration timeout) throws InterruptedException, JetStreamStatusCheckedException;

    /**
     * Read the next message. Return null if the calls times out.
     * Use a timeout of 0 to wait indefinitely. This could still be interrupted if
     * the subscription is unsubscribed or the client connection is closed.
     * <p>
     * As {@link #nextMessage(Duration)}, including what a drain changes.
     * @param timeoutMillis the maximum time to wait
     * @return the next message for this subscriber or null if there is a timeout
     * @throws InterruptedException if one is thrown, in order to propagate it up
     * @throws JetStreamStatusCheckedException an exception representing a status that requires attention,
     *         such as the consumer was deleted on the server in the middle of use.
     */
    Message nextMessage(long timeoutMillis) throws InterruptedException, JetStreamStatusCheckedException;
}
