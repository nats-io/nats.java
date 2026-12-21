// Copyright 2015-2026 The NATS Authors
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

import io.nats.client.api.ServerInfo;
import io.nats.client.impl.Headers;
import io.nats.client.support.NatsUri;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

/**
 * The Connection class is at the heart of the NATS Java client. Fundamentally a connection represents
 * a single network connection to the NATS server.
 * 
 * <p>Each connection you create will result in the creation of a single socket and several threads:
 * <ul>
 * <li> A reader thread for taking data off the socket
 * <li> A writer thread for putting data onto the socket
 * <li> A timer thread for a few maintenance timers
 * <li> A dispatch thread to handle request/reply traffic
 * </ul>
 * 
 * <p>The connection has a {@link Connection.Status status} which can be checked using the {@link #getStatus() getStatus}
 * method or watched using a {@link ConnectionListener ConnectionListener}.
 * 
 * <p>Connections, by default, are configured to try to reconnect to the server if there is a network failure up to
 * {@link Options#DEFAULT_MAX_RECONNECT times}. You can configure this behavior in the {@link Options Options}.
 * Moreover, the options allows you to control whether reconnect happens in the same order every time, and the time
 * to wait if trying to reconnect to the same server over and over.
 * 
 * <p>The list of servers used for connecting is provided by the {@link Options Options}. The list of servers used
 * during reconnect can be an expanded list. This expansion comes from the connections most recent server. For example,
 * if you connect to serverA, it can tell the connection &quot;i know about serverB and serverC&quot;. If serverA goes down
 * the client library will try to connect to serverA, serverB and serverC. Now, if the library connects to serverB, it may tell the client 
 * &quot;i know about serverB and serverE&quot;. The client's list of servers, available from {@link #getServers() getServers()}
 * will now be serverA from the initial connect, serverB and serverE, the reference to serverC is lost.
 * 
 * <p>When a connection is {@link #close() closed} the thread and socket resources are cleaned up.
 * 
 * <p>All outgoing messages are sent through the connection object using one of the two 
 * {@link #publish(String, byte[]) publish} methods or the {@link #request(String, byte[]) request} method.
 * When publishing you can specify a reply to subject which can be retrieved by the receiver to respond.
 * The request method will handle this behavior itself, but it relies on getting the value out of a Future
 * so may be less flexible than publish with replyTo set.
 * 
 * <p>Messages can be received in two ways. You can create a Subscription which will allow you to read messages
 * synchronously using the {@link Subscription#nextMessage(Duration) nextMessage} method or you can create a 
 * {@link Dispatcher Dispatcher}. The Dispatcher will create a thread to listen for messages on one or more subscriptions.
 * The Dispatcher groups a set of subscriptions into a single listener thread that calls application code
 * for each messages.
 * 
 * <p>Applications can use the {@link #flush(Duration) flush} method to check that published messages have 
 * made it to the server. However, this method initiates a round trip to the server and waits for the response so
 * it should be used sparingly.
 * 
 * <p>The connection provides two listeners via the Options. The {@link ConnectionListener ConnectionListener}
 * can be used to listen for lifecycle events. This listener is required for
 *  {@link Nats#connectAsynchronously(Options, boolean) connectAsynchronously}, but otherwise optional. The
 * {@link ErrorListener ErrorListener} provides three callback opportunities including slow consumers, error
 * messages from the server and exceptions handled by the client library. These listeners can only be set at creation time
 * using the {@link Options options}.
 * 
 * <p><em>Note</em>: The publish methods take an array of bytes. These arrays <strong>will not be copied</strong>. This design choice
 * is based on the common case of strings or objects being converted to bytes. Once a client can be sure a message was received by
 * the NATS server it is theoretically possible to reuse that byte array, but this pattern should be treated as advanced and only used
 * after thorough testing. 
 */
public interface Connection extends AutoCloseable {

    /**
     * Enum representing the status of a connection
     */
    enum Status {
        /**
         * The {@code Connection} is not connected.
         */
        DISCONNECTED,
        /**
         * The {@code Connection} is currently connected.
         */
        CONNECTED,
        /**
         * The {@code Connection} is currently closed.
         */
        CLOSED,
        /**
         * The {@code Connection} is currently attempting to reconnect to a server from its server list.
         */
        RECONNECTING,
        /**
         * The {@code Connection} is currently connecting to a server for the first
         * time.
         */
        CONNECTING;
    }

    /**
     * Send a message to the specified subject. The message body <strong>will
     * not</strong> be copied. The expected usage with string content is something
     * like:
     *
     * <pre>
     * nc = Nats.connect()
     * nc.publish("destination", "message".getBytes("UTF-8"))
     * </pre>
     *
     * where the sender creates a byte array immediately before calling publish.
     * See {@link #publish(String, String, byte[]) publish()} for more details on
     * publish during reconnect.
     *
     * @param subject the subject to send the message to
     * @param body the message body
     * @throws IllegalStateException if the reconnect buffer is exceeded
     */
    void publish(@NonNull String subject, byte @Nullable [] body);

    /**
     * Send a message to the specified subject. The message body <strong>will
     * not</strong> be copied. The expected usage with string content is something
     * like:
     *
     * <pre>
     * nc = Nats.connect()
     * Headers h = new Headers().put("key", "value");
     * nc.publish("destination", h, "message".getBytes("UTF-8"))
     * </pre>
     *
     * where the sender creates a byte array immediately before calling publish.
     * See {@link #publish(String, String, byte[]) publish()} for more details on
     * publish during reconnect.
     *
     * @param subject the subject to send the message to
     * @param headers Optional headers to publish with the message.
     * @param body the message body
     * @throws IllegalStateException if the reconnect buffer is exceeded
     */
    void publish(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body);

    /**
     * Send a request to the specified subject, providing a replyTo subject. The
     * message body <strong>will not</strong> be copied. The expected usage with
     * string content is something like:
     *
     * <pre>
     * nc = Nats.connect()
     * nc.publish("destination", "reply-to", "message".getBytes("UTF-8"))
     * </pre>
     *
     * where the sender creates a byte array immediately before calling publish.
     * <p>
     * During reconnect the client will try to buffer messages. The buffer size is set
     * in the connect options, see {@link Options.Builder#reconnectBufferSize(long) reconnectBufferSize()}
     * with a default value of {@link Options#DEFAULT_RECONNECT_BUF_SIZE 8 * 1024 * 1024} bytes.
     * If the buffer is exceeded an IllegalStateException is thrown. Applications should use
     * this exception as a signal to wait for reconnect before continuing.
     * </p>
     * @param subject the subject to send the message to
     * @param replyTo the subject the receiver should send any response to
     * @param body the message body
     * @throws IllegalStateException if the reconnect buffer is exceeded
     */
    void publish(@NonNull String subject, @Nullable String replyTo, byte @Nullable [] body);

    /**
     * Send a request to the specified subject, providing a replyTo subject. The
     * message body <strong>will not</strong> be copied. The expected usage with
     * string content is something like:
     *
     * <pre>
     * nc = Nats.connect()
     * Headers h = new Headers().put("key", "value");
     * nc.publish("destination", "reply-to", h, "message".getBytes("UTF-8"))
     * </pre>
     *
     * where the sender creates a byte array immediately before calling publish.
     * <p>
     * During reconnect the client will try to buffer messages. The buffer size is set
     * in the connect options, see {@link Options.Builder#reconnectBufferSize(long) reconnectBufferSize()}
     * with a default value of {@link Options#DEFAULT_RECONNECT_BUF_SIZE 8 * 1024 * 1024} bytes.
     * If the buffer is exceeded an IllegalStateException is thrown. Applications should use
     * this exception as a signal to wait for reconnect before continuing.
     * </p>
     * @param subject the subject to send the message to
     * @param replyTo the subject the receiver should send any response to
     * @param headers Optional headers to publish with the message.
     * @param body the message body
     * @throws IllegalStateException if the reconnect buffer is exceeded
     */
    void publish(@NonNull String subject, @Nullable String replyTo, @Nullable Headers headers, byte @Nullable [] body);

    /**
     * Send a message to the specified subject. The message body <strong>will
     * not</strong> be copied. The expected usage with string content is something
     * like:
     *
     * <pre>
     * nc = Nats.connect()
     * nc.publish(NatsMessage.builder()...build())
     * </pre>
     *
     * where the sender creates a byte array immediately before calling publish.
     * See {@link #publish(String, String, byte[]) publish()} for more details on
     * publish during reconnect.
     *
     * @param message the message
     * @throws IllegalStateException if the reconnect buffer is exceeded
     */
    void publish(@NonNull Message message);

    /**
     * Send a request. The returned future will be completed when the
     * response comes back.
     *
     * @param subject the subject for the service that will handle the request
     * @param body the content of the message
     * @return a Future for the response, which may be cancelled on error or timed out
     */
    @NonNull
    CompletableFuture<Message> request(@NonNull String subject, byte @Nullable [] body);

    /**
     * Send a request. The returned future will be completed when the
     * response comes back.
     *
     * @param subject the subject for the service that will handle the request
     * @param headers Optional headers to publish with the message.
     * @param body the content of the message
     * @return a Future for the response, which may be cancelled on error or timed out
     */
    @NonNull
    CompletableFuture<Message> request(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body);

    /**
     * Send a request. The returned future will be completed when the
     * response comes back.
     *
     * @param subject the subject for the service that will handle the request
     * @param body the content of the message
     * @param timeout the time to wait for a response. If not supplied a default will be used.
     * @return a Future for the response, which may be cancelled on error or timed out
     */
    @NonNull
    CompletableFuture<Message> requestWithTimeout(@NonNull String subject, byte @Nullable [] body, @Nullable Duration timeout);

    /**
     * Send a request. The returned future will be completed when the
     * response comes back.
     *
     * @param subject the subject for the service that will handle the request
     * @param body the content of the message
     * @param headers Optional headers to publish with the message.
     * @param timeout the time to wait for a response
     * @return a Future for the response, which may be cancelled on error or timed out
     */
    @NonNull
    CompletableFuture<Message> requestWithTimeout(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body, Duration timeout);

    /**
     * Send a request. The returned future will be completed when the
     * response comes back.
     *
     * <p>The Message object allows you to set a replyTo, but in requests,
     * the replyTo is reserved for internal use as the address for the
     * server to respond to the client with the consumer's reply.</p>
     *
     * @param message the message
     * @return a Future for the response, which may be cancelled on error or timed out
     */
    @NonNull
    CompletableFuture<Message> request(@NonNull Message message);

    /**
     * Send a request. The returned future will be completed when the
     * response comes back.
     *
     * <p>The Message object allows you to set a replyTo, but in requests,
     * the replyTo is reserved for internal use as the address for the
     * server to respond to the client with the consumer's reply.</p>
     *
     * @param message the message
     * @param timeout the time to wait for a response
     * @return a Future for the response, which may be cancelled on error or timed out
     */
    @NonNull
    CompletableFuture<Message> requestWithTimeout(@NonNull Message message, @Nullable Duration timeout);

    /**
     * Send a request and returns the reply or null. This version of request is equivalent
     * to calling get on the future returned from {@link #request(String, byte[]) request()} with
     * the timeout and handling the ExecutionException and TimeoutException.
     *
     * @param subject the subject for the service that will handle the request
     * @param body the content of the message
     * @param timeout the time to wait for a response
     * @return the reply message; or {@code null} if no response is received before the timeout. When
     *         {@link Options.Builder#advancedRequestBehavior() advancedRequestBehavior} is enabled a
     *         no-response instead returns a {@link RequestFailureMessage} (which is a {@code Message})
     *         describing why the request failed, rather than {@code null}.
     * @throws InterruptedException if one is thrown while waiting, in order to propagate it up
     */
    @Nullable
    Message request(@NonNull String subject, byte @Nullable [] body, @Nullable Duration timeout) throws InterruptedException;

    /**
     * Send a request and returns the reply or null. This version of request is equivalent
     * to calling get on the future returned from {@link #request(String, byte[]) request()} with
     * the timeout and handling the ExecutionException and TimeoutException.
     *
     * @param subject the subject for the service that will handle the request
     * @param headers Optional headers to publish with the message.
     * @param body the content of the message
     * @param timeout the time to wait for a response
     * @return the reply message; or {@code null} if no response is received before the timeout. When
     *         {@link Options.Builder#advancedRequestBehavior() advancedRequestBehavior} is enabled a
     *         no-response instead returns a {@link RequestFailureMessage} (which is a {@code Message})
     *         describing why the request failed, rather than {@code null}.
     * @throws InterruptedException if one is thrown while waiting, in order to propagate it up
     */
    @Nullable
    Message request(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body, @Nullable Duration timeout) throws InterruptedException;

    /**
     * Send a request and returns the reply or null. This version of request is equivalent
     * to calling get on the future returned from {@link #request(String, byte[]) request()} with
     * the timeout and handling the ExecutionException and TimeoutException.
     *
     * <p>The Message object allows you to set a replyTo, but in requests,
     * the replyTo is reserved for internal use as the address for the
     * server to respond to the client with the consumer's reply.</p>
     *
     * @param message the message
     * @param timeout the time to wait for a response
     * @return the reply message; or {@code null} if no response is received before the timeout. When
     *         {@link Options.Builder#advancedRequestBehavior() advancedRequestBehavior} is enabled a
     *         no-response instead returns a {@link RequestFailureMessage} (which is a {@code Message})
     *         describing why the request failed, rather than {@code null}.
     * @throws InterruptedException if one is thrown while waiting, in order to propagate it up
     */
    @Nullable
    Message request(@NonNull Message message, @Nullable Duration timeout) throws InterruptedException;

    /**
     * Create a synchronous subscription to the specified subject.
     * 
     * <p>Use the {@link io.nats.client.Subscription#nextMessage(Duration) nextMessage}
     * method to read messages for this subscription.
     * 
     * <p>See {@link #createDispatcher(MessageHandler) createDispatcher} for
     * information about creating an asynchronous subscription with callbacks.
     * 
     * <p>As of 2.6.1 this method will throw an IllegalArgumentException if the subject contains whitespace.
     * 
     * @param subject the subject to subscribe to
     * @return an object representing the subscription
     */
    @NonNull
    Subscription subscribe(@NonNull String subject);

    /**
     * Create a synchronous subscription to the specified subject and queue.
     * 
     * <p>Use the {@link Subscription#nextMessage(Duration) nextMessage} method to read
     * messages for this subscription.
     * 
     * <p>See {@link #createDispatcher(MessageHandler) createDispatcher} for
     * information about creating an asynchronous subscription with callbacks.
     * 
     * <p>As of 2.6.1 this method will throw an IllegalArgumentException if either string contains whitespace.
     * 
     * @param subject the subject to subscribe to
     * @param queueName the queue group to join
     * @return an object representing the subscription
     */
    @NonNull
    Subscription subscribe(@NonNull String subject, @NonNull String queueName);

    /**
     * Create a {@code Dispatcher} for this connection. The dispatcher can group one
     * or more subscriptions into a single callback thread. All messages go to the
     * same {@code MessageHandler}.
     *
     * <p>Use the Dispatcher's {@link Dispatcher#subscribe(String)} and
     * {@link Dispatcher#subscribe(String, String)} methods to add subscriptions.
     *
     * <pre>
     * nc = Nats.connect()
     * d = nc.createDispatcher((m) -&gt; System.out.println(m)).subscribe("hello");
     * </pre>
     *
     * @param handler The target for the messages. If the handler is null, subscribing without
     *                using its API that accepts a handler will discard messages.
     * @return a new Dispatcher
     */
    @NonNull
    Dispatcher createDispatcher(@Nullable MessageHandler handler);

    /**
     * Convenience method to create a dispatcher with no default handler. Only used
     * with JetStream push subscriptions that require specific handlers per subscription.
     *
     * @return a new Dispatcher
     */
    @NonNull
    Dispatcher createDispatcher();

    /**
     * Close a dispatcher. This will unsubscribe any subscriptions and stop the delivery thread.
     * 
     * <p>Once closed the dispatcher will throw an exception on subsequent subscribe or unsubscribe calls.
     * 
     * @param dispatcher the dispatcher to close
     */
    void closeDispatcher(@NonNull Dispatcher dispatcher);

    /**
     * Attach another ConnectionListener. 
     * 
     * <p>The ConnectionListener will only receive Connection events arriving after it has been attached.  When
     * a Connection event is raised, the invocation order and parallelism of multiple ConnectionListeners is not 
     * specified.
     * 
     * @param connectionListener the ConnectionListener to attach. A null listener is a no-op
     */
    void addConnectionListener(@NonNull ConnectionListener connectionListener);

    /**
     * Detach a ConnectionListioner. This will cease delivery of any further Connection events to this instance.
     * 
     * @param connectionListener the ConnectionListener to detach
     */
    void removeConnectionListener(@NonNull ConnectionListener connectionListener);

    /**
     * Flush the connection's buffer of outgoing messages, including sending a
     * protocol message to and from the server. Passing null is equivalent to
     * passing 0, which will wait forever.
     * If called while the connection is closed, this method will immediately
     * throw a TimeoutException, regardless of the timeout.
     * If called while the connection is disconnected due to network issues this
     * method will wait for up to the timeout for a reconnect or close.
     *
     * @param timeout The time to wait for the flush to succeed, pass 0 or null to wait forever.
     * @throws TimeoutException if the timeout is exceeded
     * @throws InterruptedException if the underlying thread is interrupted
     */
    void flush(@Nullable Duration timeout) throws TimeoutException, InterruptedException;

    /**
     * Drain tells the connection to process in flight messages before closing.
     * Drain initially drains all the consumers, stopping incoming messages.
     * Next, publishing is halted and a flush call is used to insure all published
     * messages have reached the server.
     * Finally, the connection is closed.
     * In order to drain subscribers, an unsub protocol message is sent to the server followed by a flush.
     * These two steps occur before drain returns. The remaining steps occur in a background thread.
     * This method tries to manage the timeout properly, so that if the timeout is 1 second, and the flush
     * takes 100ms, the remaining steps have 900ms in the background thread.
     * The connection will try to let all messages be drained, but when the timeout is reached
     * the connection is closed and any outstanding dispatcher threads are interrupted.
     * A future allows this call to be treated as synchronous or asynchronous as
     * needed by the application. The value of the future will be true only if all the subscriptions
     * were drained and the last flush completed within the timeout, and false otherwise. The future completes
     * after the connection is closed, so any connection handler notifications will happen before the future completes.
     * <p>
     * A connection lost during the drain is not reconnected, whatever the reconnect options. Publishing stops at once:
     * a publish, a JetStream acknowledgement included, throws an {@link IllegalStateException}. The messages already
     * received are still handed to the message handlers, and returned by
     * {@link Subscription#nextMessage(Duration) nextMessage}, within the timeout; then the connection is closed and
     * the future completes with false, as the last flush cannot complete without a connection.
     * If drain is called while the connection is reconnecting, the initial flush waits for the reconnect within the
     * timeout, and the drain goes on over the new connection. If the connection closes or is lost before the initial
     * flush completes, this method closes the connection and throws a TimeoutException; the messages already received
     * are not delivered then.
     *
     * @param timeout The time to wait for the drain to succeed, pass 0 or null to wait
     *                    forever. Drain involves moving messages to and from the server
     *                    so a very short timeout is not recommended. If the timeout is reached before
     *                    the drain completes, the connection is simply closed, which can result in message
     *                    loss.
     * @return A future that can be used to check if the drain has completed
     * @throws InterruptedException if the thread is interrupted
     * @throws TimeoutException if the initial flush does not complete within the timeout, or the connection closes or
     *                          is lost before it does
     */
    @NonNull
    CompletableFuture<Boolean> drain(@Nullable Duration timeout) throws TimeoutException, InterruptedException;

    /**
     * Close the connection and release all blocking calls like {@link #flush flush}
     * and {@link Subscription#nextMessage(Duration) nextMessage}.
     * If close() is called after {@link #drain(Duration) drain} it will wait up to the connection timeout
     * to return, but it will not initiate a close. The drain takes precedence and will initiate the close.
     * 
     * @throws InterruptedException if the thread, or one owned by the connection is interrupted during the close
     */
    void close() throws InterruptedException ;

    /**
     * Returns the connection's current status.
     * 
     * @return the connection's status
     */
    @NonNull
    Status getStatus();

    /**
     * MaxPayload returns the size limit that a message payload can have. This is
     * set by the server configuration and delivered to the client upon connect.
     * 
     * @return the maximum size of a message payload
     */
    long getMaxPayload();

    /**
     * Return the list of known server urls, including additional servers discovered
     * after a connection has been established.
     * Will be empty (but not null) before a connection is made and will represent the last connected server while disconnected.
     * The urls carry the credentials they were configured with, if any; for a log use
     * {@link NatsUri#redactUrl(String)} on each of them.
     * @return this connection's list of known server URLs
     */
    @NonNull
    Collection<String> getServers();

    /**
     * Replaces the servers this connection connects and reconnects to, for example with servers learned from service
     * discovery. The whole list is replaced, the servers discovered from the cluster included, also when the same list
     * is given again; later INFOs add discovered servers again, unless
     * {@link Options.Builder#ignoreDiscoveredServers()} is set.
     * <p>Every server given is treated as a server given in the options: an INFO that leaves it out does not remove
     * it, and under TLS its certificate is verified against the host of its own url. A server the new list names by
     * the url it has in the list, the scheme and host compared in any case, keeps its count of failed attempts toward
     * {@link Options.Builder#maxReconnects(int)}; any other server starts at zero, so a server dropped or rejected
     * before is attempted again. The list is shuffled unless {@link Options.Builder#noRandomize()} is set, with the
     * server last connected to last.</p>
     * <p>The call does not reconnect: the connection stays on its server, even one the new list leaves out, and the
     * INFOs of that server can add its cluster back as discovered servers. Call {@link #forceReconnect()}, which waits
     * until the client has reconnected, or {@link #forceReconnectAsync()}, which does not, to move to the new servers
     * now. The next server is taken from the new list, also during the first connect or a reconnect.
     * A server of the new list that the first connect has attempted already ends it, failed, even when the list holds
     * servers not yet tried; in a reconnect, it starts the wait before the next round. An attempt already under way,
     * or a server already taken during a wait, can still dial a server the new list leaves out, and a wait in progress
     * is not shortened by this call; a {@code forceReconnect} call cuts it short. A list replaced with new urls on
     * every failed attempt keeps the first connect, or a round of a reconnect, going.</p>
     * <p>A {@code tls://} or {@code wss://} url turns TLS on for the connection for good, as a url from a
     * {@link ServerPool} does: when the options have no SSL context, with {@code SSLContext.getDefault()} and
     * certificate verification on. Every dial made after the call uses TLS, to any server, {@code nats://} included,
     * and no later call turns it off. An attempt that has dialed, or is about to dial, when the call is made goes on
     * without TLS, its CONNECT included, and the connection it makes stays, as one made before the call does. Once TLS
     * is on, a {@code ws://} url is refused and a {@code ws://} server is not dialed, since a plain websocket is never
     * upgraded to TLS; use {@code wss://}. An {@code opentls://} url is refused when the connection has no SSL context,
     * since a url never creates the trust-all context.</p>
     * <p>Null and blank entries are skipped, and so is a url given twice. Of two urls with the same host and port,
     * under different schemes or with different user info, one is dropped, as for the servers of the options: a secure
     * url takes the place of one given before it, and otherwise the one given first stays. A call that throws changes
     * nothing.</p>
     * <p>When the options set a {@link ServerPool}, the call replaces the servers of that pool, through
     * {@link ServerPool#replaceServers}. A pool written from scratch decides itself about the order, the counts and
     * two urls with the same host and port. A pool set in the options is shared by every connection made from them, so
     * the servers are replaced for all of them. TLS and the hosts whose names are trusted belong to each connection, so
     * give a list with a {@code tls://} or {@code wss://} url to each of them; one that is not given it can skip those
     * servers and close. A connection made from the options later initializes the pool again, which adds the servers of
     * the options back to a {@code NatsServerPool}.</p>
     * @param servers the server urls, one url per entry
     * @throws IllegalStateException if the connection is closed or closing
     * @throws IllegalArgumentException if no server is given, a url does not parse, a {@code ws://} url is given while
     * the connection uses TLS or next to a {@code tls://} or {@code wss://} url, or an {@code opentls://} url is given
     * while the connection has no SSL context
     * @throws UnsupportedOperationException if the options set a {@link ServerPool} that does not implement
     * {@link ServerPool#replaceServers}, or if this connection does not support replacing its servers
     */
    default void setServers(@NonNull Collection<String> servers) {
        throw new UnsupportedOperationException(getClass().getName() + " does not support replacing its servers");
    }

    /**
     * a wrapper for useful statistics about the connection
     * @return the Statistics implementation
     */
    @NonNull
    Statistics getStatistics();

    /**
     * the read-only options used to create this connection
     * @return the Options
     */
    @NonNull
    Options getOptions();

    /**
     * Return the server info object. Will never be null, but will be an instance of {@link ServerInfo#EMPTY_INFO}
     * before a connection is made, and will represent the last connected server once connected and while disconnected
     * until a new connection is made.
     * @return the server information such as id, client info, etc.
     */
    @NonNull
    ServerInfo getServerInfo();

    /**
     * the url used for the current connection, or null if disconnected. The url carries the credentials it was
     * configured with, if any; for a log, an event or an error use {@link #getConnectedUrlRedacted()}.
     * <p>The url is the server as the server pool handed it out, and its scheme does not show whether the connection
     * uses TLS: once a {@code tls://} or {@code wss://} url from a custom {@link ServerPool} turned TLS on for the
     * connection, a {@code nats://} server is reached over TLS too. {@link Options#isTLSRequired()} does not show it
     * either.</p>
     * @return the url string
     */
    @Nullable
    String getConnectedUrl();

    /**
     * the url used for the current connection with its credentials hidden, or null if disconnected: a password is
     * replaced by {@code ***}, a token as a whole, and nothing else about the url changes. The connection's own
     * events and errors name servers this way.
     * @return the url string with its credentials hidden
     */
    @Nullable
    default String getConnectedUrlRedacted() {
        String url = getConnectedUrl();
        return url == null ? null : NatsUri.redactUrl(url);
    }

    /**
     * the InetAddress of client as known by the NATS server, otherwise null.
     * @return the InetAddress
     */
    @Nullable
    InetAddress getClientInetAddress();

    /**
     * the error text from the last error sent by the server to this client
     * @return the last error text
     */
    @Nullable
    String getLastError();

    /**
     * Clear the last error from the server
     */
    void clearLastError();

    /**
     * Create a new inbox subject, can be used for directed replies from
     * subscribers. These are guaranteed to be unique, but can be shared and subscribed
     * to by others.
     * @return the inbox
     */
    @NonNull
    String createInbox();

    /**
     * Immediately flushes the underlying connection buffer if the connection is valid.
     * @throws IOException if the connection flush fails
     */
    void flushBuffer() throws IOException;

    /**
     * Forces reconnect behavior. Stops the current connection including the reading and writing,
     * copies already queued outgoing messages, and then begins the reconnect logic.
     * Does not flush. Does not force close the connection. See {@link ForceReconnectOptions}.
     * <p>The reconnect runs on the connection's executor, and this call waits for it, as
     * {@link #forceReconnect(ForceReconnectOptions)} describes. A call from a {@link ConnectionListener} or an
     * {@link ErrorListener} blocks the thread that delivers the connection's events until the reconnect ends, so
     * listeners should use {@link #forceReconnectAsync()}.</p>
     * @throws IOException if the reconnect ends without a connection, as when the attempts run out and the connection
     * closes, or if the connection is closed already
     * @throws InterruptedException if the calling thread is interrupted while it waits; the reconnect goes on
     */
    void forceReconnect() throws IOException, InterruptedException;

    /**
     * Forces reconnect behavior. Stops the current connection including the reading and writing,
     * copies already queued outgoing messages, and then begins the reconnect logic.
     * If options are not provided, the default options are used meaning Does not flush and Does not force close the connection.
     * See {@link ForceReconnectOptions}.
     * <p>The reconnect runs on the connection's executor, and this call waits for it. It returns once the client has
     * reconnected and sent its subscriptions again. It throws an {@link IOException} if the reconnect ends without a
     * connection, as when every server has had the attempts {@link Options.Builder#maxReconnects(int)} allows and the
     * connection closes, or when {@link #close()} is called during the reconnect. With {@code maxReconnects(-1)} and no
     * server reachable, it waits until a server is reachable or the connection is closed, which can be forever; use
     * {@link #forceReconnectAsync(ForceReconnectOptions)} to go on without waiting.</p>
     * <p>An interrupt stops the wait and not the reconnect, which goes on until it reconnects or the connection
     * closes.</p>
     * <p>A call made while the connection connects or reconnects starts no other reconnect, and its options are not
     * used: it waits on the one under way, and cuts short that one's wait before its next round of attempts. A call
     * made on the thread that runs the reconnect, as from a {@link ServerPool} or a {@link ReconnectDelayHandler},
     * returns at once. A call from a {@link ConnectionListener} or an {@link ErrorListener} blocks the thread that
     * delivers the connection's events until the reconnect ends, so listeners should use
     * {@link #forceReconnectAsync(ForceReconnectOptions)}.</p>
     * @param options options for how the forceReconnect works.
     * @throws IOException if the reconnect ends without a connection, as when the attempts run out and the connection
     * closes, or if the connection is closed already
     * @throws InterruptedException if the calling thread is interrupted while it waits; the reconnect goes on
     */
    void forceReconnect(@Nullable ForceReconnectOptions options) throws IOException, InterruptedException;

    /**
     * Forces reconnect behavior as {@link #forceReconnect()} does, without waiting for the reconnect.
     * See {@link #forceReconnectAsync(ForceReconnectOptions)}.
     * @return a future that completes once the client has reconnected, or completes exceptionally with an
     * {@link IOException} if the reconnect ends without a connection
     */
    @NonNull
    default CompletableFuture<Void> forceReconnectAsync() {
        return forceReconnectAsync(null);
    }

    /**
     * Forces reconnect behavior as {@link #forceReconnect(ForceReconnectOptions)} does, and returns at once. The
     * reconnect runs on the connection's executor.
     * <p>The future completes once the client has reconnected and sent its subscriptions again. It completes
     * exceptionally with an {@link IOException} if the reconnect ends without a connection, as when the attempts run
     * out and the connection closes, or when {@link #close()} is called during the reconnect. On a closed connection it
     * is failed already. With {@code maxReconnects(-1)} and no server reachable, it completes once a server is
     * reachable, or exceptionally once the connection is closed.</p>
     * <p>A call made while the connection connects or reconnects starts no other reconnect, and its options are not
     * used: its future completes with the one under way, whose wait before its next round of attempts it cuts short.
     * Each call gets a future of its own. Cancelling it, or completing it, does not stop the reconnect;
     * {@link #close()} does. Actions chained to the future without an executor of their own can run on a thread of the
     * connection, so they must not block.</p>
     * <p>The default implementation, for connections other than the client's own, calls
     * {@link #forceReconnect(ForceReconnectOptions)} on the calling thread, and returns once that call returns, with a
     * future completed with its outcome.</p>
     * @param options options for how the forceReconnect works, or null for the default options.
     * @return a future that completes once the client has reconnected, or completes exceptionally with an
     * {@link IOException} if the reconnect ends without a connection
     */
    @NonNull
    default CompletableFuture<Void> forceReconnectAsync(@Nullable ForceReconnectOptions options) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            forceReconnect(options);
            future.complete(null);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.completeExceptionally(e);
        }
        catch (Exception e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /**
     * Calculates the round trip time between this client and the server.
     * @return the RTT as a duration
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    Duration RTT() throws IOException;

    /**
     * Get a stream context for a specific stream.
     * 
     * <p><b>Recommended:</b> See {@link #getStreamContext(String, JetStreamOptions) getStreamContext(String, JetStreamOptions)} 
     * @param streamName the stream for the context
     * @return a StreamContext instance.
     * @throws IOException covers various communication issues with the NATS
     *         server such as timeout or interruption
     * @throws JetStreamApiException the request had an error related to the data
     */
    @NonNull
    StreamContext getStreamContext(@NonNull String streamName) throws IOException, JetStreamApiException;

    /**
     * Get a stream context for a specific stream
     * <p><b>Recommended:</b> {@link StreamContext StreamContext} and {@link ConsumerContext ConsumerContext} are the preferred way to interact with existing streams and consume from streams. 
     * {@link JetStreamManagement JetStreamManagement} should be used to create streams and consumers. {@link ConsumerContext#consume ConsumerContext.consume()} supports both push and pull consumers transparently.
     * 
     * <pre>
     * nc = Nats.connect();
	 * StreamContext streamContext = nc.getStreamContext("my-stream");
	 * ConsumerContext consumerContext = streamContext.getConsumerContext("my-consumer");
	 * // Or directly: 
	 * // ConsumerContext consumerContext = nc.getConsumerContext("my-stream", "my-consumer"); 
	 * consumerContext.consume(
	 *      	msg -&gt; {
	 *             System.out.println("   Received " + msg.getSubject());
	 *             msg.ack();
	 *           });
	   </pre>         
     * 
     * @param streamName the stream for the context
     * @param options JetStream options. If null, default / no options are used.
     * @return a StreamContext instance.
     * @throws IOException covers various communication issues with the NATS
     *         server such as timeout or interruption
     * @throws JetStreamApiException the request had an error related to the data
     */
    @NonNull
    StreamContext getStreamContext(@NonNull String streamName, @Nullable JetStreamOptions options) throws IOException, JetStreamApiException;

    /**
     * Get a consumer context for a specific named stream and specific named consumer.
     * Verifies that the stream and consumer exist.
     * 
     * <p><b>Recommended:</b> See {@link #getStreamContext(String, JetStreamOptions) getStreamContext(String, JetStreamOptions)} 
     * 
     * @param streamName the name of the stream
     * @param consumerName the name of the consumer
     * @return a ConsumerContext object
     * @throws IOException covers various communication issues with the NATS
     *         server such as timeout or interruption
     * @throws JetStreamApiException the request had an error related to the data
     */
    @NonNull
    ConsumerContext getConsumerContext(@NonNull String streamName, @NonNull String consumerName) throws IOException, JetStreamApiException;

    /**
     * Get a consumer context for a specific named stream and specific named consumer.
     * Verifies that the stream and consumer exist.
     * 
     * <p><b>Recommended:</b> See {@link #getStreamContext(String, JetStreamOptions) getStreamContext(String, JetStreamOptions)} 
     * 
     * @param streamName the name of the stream
     * @param consumerName the name of the consumer
     * @param options JetStream options. If null, default / no options are used.
     * @return a ConsumerContext object
     * @throws IOException covers various communication issues with the NATS
     *         server such as timeout or interruption
     * @throws JetStreamApiException the request had an error related to the data
     */
    @NonNull
    ConsumerContext getConsumerContext(@NonNull String streamName, @NonNull String consumerName, @Nullable JetStreamOptions options) throws IOException, JetStreamApiException;

    /**
     * Gets a context for publishing and subscribing to subjects backed by Jetstream streams
     * and consumers.
     * @return a JetStream instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    JetStream jetStream() throws IOException;

    /**
     * Gets a context for publishing and subscribing to subjects backed by Jetstream streams
     * and consumers.
     * @param options JetStream options. If null, default / no options are used.
     * @return a JetStream instance.
     * @throws IOException covers various communication issues with the NATS
     *         server such as timeout or interruption
     */
    @NonNull
    JetStream jetStream(@Nullable JetStreamOptions options) throws IOException;

    /**
     * Gets a context for managing Jetstream streams
     * and consumers.
     * @return a JetStreamManagement instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    JetStreamManagement jetStreamManagement() throws IOException;

    /**
     * Gets a context for managing Jetstream streams
     * and consumers.
     * @param options JetStream options. If null, default / no options are used.
     * @return a JetStreamManagement instance.
     * @throws IOException covers various communication issues with the NATS
     *         server such as timeout or interruption
     */
    @NonNull
    JetStreamManagement jetStreamManagement(@Nullable JetStreamOptions options) throws IOException;

    /**
     * Gets a context for working with a Key Value bucket
     * @param bucketName the bucket name
     * @return a KeyValue instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    KeyValue keyValue(@NonNull String bucketName) throws IOException;

    /**
     * Gets a context for working with a Key Value bucket
     * @param bucketName the bucket name
     * @param options KeyValue options. If null, default / no options are used.
     * @return a KeyValue instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    KeyValue keyValue(@NonNull String bucketName, @Nullable KeyValueOptions options) throws IOException;

    /**
     * Gets a context for managing Key Value buckets
     * @return a KeyValueManagement instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    KeyValueManagement keyValueManagement() throws IOException;

    /**
     * Gets a context for managing Key Value buckets
     * @param options KeyValue options. If null, default / no options are used.
     * @return a KeyValueManagement instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    KeyValueManagement keyValueManagement(@Nullable KeyValueOptions options) throws IOException;

    /**
     * Gets a context for working with an Object Store.
     * @param bucketName the bucket name
     * @return an ObjectStore instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    ObjectStore objectStore(@NonNull String bucketName) throws IOException;

    /**
     * Gets a context for working with an Object Store.
     * @param bucketName the bucket name
     * @param options ObjectStore options. If null, default / no options are used.
     * @return an ObjectStore instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    ObjectStore objectStore(@NonNull String bucketName, @Nullable ObjectStoreOptions options) throws IOException;

    /**
     * Gets a context for managing Object Stores
     * @return an ObjectStoreManagement instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    ObjectStoreManagement objectStoreManagement() throws IOException;

    /**
     * Gets a context for managing Object Stores
     * @param options ObjectStore options. If null, default / no options are used.
     * @return a ObjectStoreManagement instance.
     * @throws IOException various IO exception such as timeout or interruption
     */
    @NonNull
    ObjectStoreManagement objectStoreManagement(ObjectStoreOptions options) throws IOException;

    /**
     * Get the number of messages in the outgoing queue for this connection.
     * This value is volatile in the sense that it changes often and may be adjusted by more than one message.
     * It changes every time a message is published (put in the outgoing queue)
     * and every time a message is removed from the queue to be written over the socket
     * @return the number of messages in the outgoing queue
     */
    long outgoingPendingMessageCount();

    /**
     * Get the number of bytes based to be written calculated from the messages in the outgoing queue for this connection.
     * This value is volatile in the sense that it changes often and may be adjusted by more than one message's bytes.
     * It changes every time a message is published (put in the outgoing queue)
     * and every time a message is removed from the queue to be written over the socket
     * @return the number of messages in the outgoing queue
     */
    long outgoingPendingBytes();
}
