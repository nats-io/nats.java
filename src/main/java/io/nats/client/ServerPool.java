// Copyright 2023-2026 The NATS Authors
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

import io.nats.client.support.NatsUri;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * Allows the developer to provide the list of servers to try for connecting/reconnecting
 * <p>A {@code tls://} or {@code wss://} url that the pool hands out, or holds in {@link #getServerList()} when the
 * connection reads it, turns TLS on for the connection, for that attempt and every later one to any server; see
 * {@link #acceptDiscoveredUrls(List, NatsUri)} for the rule.</p>
 */
public interface ServerPool {

    /**
     * Initialize the pool.
     * @param opts the options that was used to make the connection is supplied
     */
    void initialize(@NonNull Options opts);

    /**
     * When the connection received discovered servers (ServerInfo.getConnectURLs)
     * it passes them on to the provider for later use.
     * Each entry is {@code host:port}, with an IPv6 address in brackets, as nats-server writes it. Before the call,
     * the connection drops the user info of an entry and leaves out an entry that carries a scheme, that does not
     * parse as {@code host:port}, or whose port is outside 1 to 65535, and, under TLS with the name check on, a
     * discovered ip address that has no name to verify against (see
     * {@link Options.Builder#tlsVerifyDiscoveredByIp()}), reporting each one through
     * {@link ErrorListener#discoveredServerSkipped(Connection, String, String)}; the rule is
     * {@link NatsUri#discoveredHostPort(String)}. A discovered server is dialed with the transport and the TLS
     * of the server that reported it, never with a transport the entry names.
     * <p>The connection passes the list whether or not the options ignore discovered servers, see
     * {@link Options.Builder#ignoreDiscoveredServers()}: a custom pool honors that option itself, as
     * {@code NatsServerPool} does, by returning false and keeping its list unchanged when it is set.</p>
     * @param discoveredServers the list of discovered servers, each as {@code host:port}
     * @return true if there were any unknown servers provided
     */
    boolean acceptDiscoveredUrls(@NonNull List<@NonNull String> discoveredServers);

    /**
     * When the connection received discovered servers (ServerInfo.getConnectURLs)
     * it passes them on to the provider for later use, together with the server whose INFO supplied them.
     * The entries are {@code host:port} only, and the list arrives whether or not the options ignore discovered
     * servers, see {@link #acceptDiscoveredUrls(List)}.
     * A discovered server is dialed with the transport and the TLS of the origin; the default pool gives it
     * the origin's scheme for that purpose.
     * A discovered server given as a bare ip address has no hostname to verify against and to present to the server
     * during the TLS handshake; the pool may save on it the hostname the origin was configured with or inherited
     * itself, see {@link NatsUri#tlsHostToInherit()} and {@link NatsUri#withTlsHost(String)}, for that purpose.
     * A discovered server is sent the credentials used for the server that reported it; the pool may save
     * the origin's user info on it for that purpose, see {@link NatsUri#withInheritedUserInfo(String)}.
     * The default implementation ignores the origin and calls {@link #acceptDiscoveredUrls(List)}.
     * <p>TLS follows the urls the pool hands out. When the pool hands out a {@code tls://} or {@code wss://} url, or
     * holds one in {@link #getServerList()} when the connection reads it, and the connection does not use TLS yet, the
     * connection starts using TLS, with {@code SSLContext.getDefault()} and certificate verification on when its
     * options have no SSL context, for that attempt and every later one, to any server, {@code nats://} included.
     * Nothing turns it off, and the options are not changed. So a pool that mixes {@code nats://} and {@code tls://}
     * urls uses TLS for every server; servers that need different TLS belong to separate connections. Once the
     * connection uses TLS, a {@code ws://} url is rejected, see {@link #serverRejected(NatsUri)}. An
     * {@code opentls://} url never creates the trust-all context: without a context on the connection it is rejected,
     * with one it is dialed with that context.</p>
     * <p>The entries passed here from an INFO that arrived without TLS are remembered for the pool instance, shared by
     * every connection that uses it, since a pool set in the options serves every connection made from them. Once a
     * connection uses TLS, it does not dial such a server, whatever url the pool built for it, when the name its
     * certificate would be verified against came without TLS as well: a host name, an ip address with no name to
     * inherit, or an ip address whose inherited name was itself learned without TLS. An ip address that inherited the
     * name of a configured server is dialed and verified against that name, and a server whose host is the host of a
     * server in the connection's options, or in the list last given to its {@link Connection#setServers}, is dialed. A
     * skipped server is reported through
     * {@link ErrorListener#discoveredServerSkipped(Connection, String, String)} and is not rejected: the pool may keep
     * it, and it becomes usable once an INFO that arrives over TLS names it. A report over TLS is permanent: the
     * server gains TLS, and no later INFO without TLS, on any connection of the pool, takes it away. Any SSL context
     * counts as TLS here, a trust-all one included, so do not share one pool instance between a connection that
     * trusts all certificates and connections that verify them. {@code tlsVerifyHostname(false)} lifts the skip. An
     * SSL context in the options, {@code tlsServerName} or {@code tlsVerifyDiscoveredByIp} keeps TLS on from the first
     * attempt, so the connection learns nothing without TLS.</p>
     * @param discoveredServers the list of discovered servers, each as {@code host:port}
     * @param origin the server whose INFO supplied the list, or null when it is not known
     * @return true if there were any unknown servers provided
     */
    default boolean acceptDiscoveredUrls(@NonNull List<@NonNull String> discoveredServers, @Nullable NatsUri origin) {
        return acceptDiscoveredUrls(discoveredServers);
    }

    /**
     * Replace every server of the pool, the discovered ones included, with the given ones. The connection calls this
     * when the application calls {@link Connection#setServers}, after it has checked the servers. The next
     * {@link #nextServer()} hands out a server of the new list.
     * <p>This method, {@link #peekNextServer()}, {@link #nextServer()} and {@link #getServerList()} are called under a
     * lock of the connection: do not block in them, and do not call {@code setServers} while holding a lock they take.
     * The call comes on the thread that called {@code setServers}, while other threads can be in other methods of the
     * pool.</p>
     * <p>An exception thrown here is thrown by {@code setServers} and leaves the connection as it was; throw before
     * the pool changes. The default implementation throws {@link UnsupportedOperationException}.</p>
     * @param servers the servers, parsed, at least one. Each url is there once, but two can have the same host and port
     */
    default void replaceServers(@NonNull List<@NonNull NatsUri> servers) {
        throw new UnsupportedOperationException("The server pool " + getClass().getName()
            + " does not support replacing its servers: implement ServerPool.replaceServers in it");
    }

    /**
     * Just take a peek at the next server without doing any processing.
     * @return the next server Nuri or null if the pool is empty.
     */
    @Nullable
    NatsUri peekNextServer();

    /**
     * Get the next server to try to connect to.
     * A {@code tls://} or {@code wss://} url turns TLS on for the connection, see
     * {@link #acceptDiscoveredUrls(List, NatsUri)}.
     * @return the next server Nuri or null if the pool is empty.
     */
    @Nullable
    NatsUri nextServer();

    /**
     * @deprecated NatsConnection calls resolveHostToIps(String, resolveInstruction) now
     * Resolve a host name to an ip address
     * @param host the host to resolve
     * @return a list of resolved hosts. Can be null.
     */
    @Nullable
    @Deprecated
    List<String> resolveHostToIps(@NonNull String host);

    /**
     * Resolve a host name to an ip address based on the instructions. Replaces resolveHostToIps(String)
     * <p>The connection calls this on a thread of its executor, under the connection timeout, and moves on when the
     * call does not return in time: a call it gave up on may still be running when {@link #nextServer()} or
     * {@link #connectFailed(NatsUri)} is called, so an implementation that keeps state across calls must guard it.</p>
     *
     * @param host         the host to resolve
     * @param maxOneResult flag to indicate to only return one result
     * @param includeIPV6  flag to indicate to include IPV6 ip addresses in the results.
     * @return a list of resolved hosts. Can be null if host does not resolve
     */
    @Nullable
    default List<String> resolveHostToIps(@NonNull String host, boolean maxOneResult, boolean includeIPV6) {
        return resolveHostToIps(host);
    }

    /**
     * Indicate that the connection to this NatsUri succeeded.
     * @param nuri should match the NatsUri given by nextServer
     */
    void connectSucceeded(@NonNull NatsUri nuri);

    /**
     * Indicate that the connection to this NatsUri failed.
     * @param nuri should match the NatsUri given by nextServer
     */
    void connectFailed(@NonNull NatsUri nuri);

    /**
     * The connection will never attempt the server, because it cannot be used with the TLS of the connection:
     * a plain ws:// server once the connection uses TLS, by the SSL context of the options or because a tls:// or
     * wss:// url from the pool turned TLS on, since a plain websocket is never upgraded to TLS; or an opentls:// url
     * when the connection has no SSL context, since a url from the pool never creates the trust-all context. The
     * connection has already taken the server from the pool and goes on to the next one. The pool should stop
     * supplying the server, including when it is discovered again, as the default pool does.
     * The default implementation does nothing. A pool that keeps supplying it does not make the connection
     * attempt it: when the pool supplies a rejected server again and has supplied nothing usable since,
     * the connection ends that connect or reconnect.
     * @param nuri the server that was rejected
     */
    default void serverRejected(@NonNull NatsUri nuri) {}

    /**
     * Get the list of servers known to the pool. While the connection does not use TLS, it reads the list at the last
     * check before a server is dialed, in a reconnect after any wait: a {@code tls://} or {@code wss://} url in it
     * turns TLS on for the connection for good, for that attempt and every later one, see
     * {@link #acceptDiscoveredUrls(List, NatsUri)}. Once the connection uses TLS, from the options or from a url, the
     * list is not read. A list that is null or cannot be read, and a null entry in it, turn nothing on.
     * @return the list of servers
     */
    @NonNull
    List<String> getServerList();

    /**
     * Whether the pool has any server with a secure scheme
     * @return the flag
     */
    boolean hasSecureServer();
}
