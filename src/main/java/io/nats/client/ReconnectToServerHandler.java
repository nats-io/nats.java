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

package io.nats.client;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * Picks the server each reconnect attempt goes to, and how long to wait before it is dialed, for example to try a
 * primary server a few times before any other. Set it with
 * {@link Options.Builder#reconnectToServerHandler(ReconnectToServerHandler)}.
 * <p>The client calls it before each reconnect attempt, the first included, and before each attempt of a first
 * connect that goes on as a reconnect, see {@link Nats#connectReconnectOnConnect(Options)}; not during the first
 * connect itself. It runs on the thread that reconnects, so it must not block: return a delay rather than sleep.</p>
 * <p>What it returns:</p>
 * <ul>
 * <li>{@link ServerSelection#of(PoolServer)}: the server, dialed after the client's own wait. There is none before the
 * first pick of a reconnect, unless {@link Options.Builder#reconnectDelayBehavior(Options.ReconnectDelayBehavior)}
 * asks for one, and before each later pick the client waits {@link Options.Builder#reconnectWait(java.time.Duration)}
 * plus jitter, or {@link ReconnectDelayHandler#getWaitTime(long)} with the count of picks before it.</li>
 * <li>{@link ServerSelection#of(PoolServer, java.time.Duration)}: the server, dialed after that wait;
 * {@link java.time.Duration#ZERO} dials it at once.</li>
 * <li>null: the client chooses the server and waits as it does without a handler.</li>
 * </ul>
 * <p>The client also chooses when the handler throws an exception, or picks a server that is not in the pool,
 * matched by its url; both are reported through {@link ErrorListener#exceptionOccurred(Connection, Exception)}. An
 * {@link Error} is not caught, as with a {@link ReconnectDelayHandler}. A server picked is
 * checked as a server the pool hands out is: a {@code tls://} or {@code wss://} url turns TLS on, a {@code ws://}
 * server is rejected once the connection uses TLS, and a server learned from an INFO that arrived without TLS is
 * skipped when its name cannot be trusted, see
 * {@link ServerPool#acceptDiscoveredUrls(java.util.List, io.nats.client.support.NatsUri)}.
 * A server picked that the client does not dial is reported through
 * {@link ErrorListener#serverRejected(Connection, String, String)} or
 * {@link ErrorListener#discoveredServerSkipped(Connection, String, String)}, each time it is picked, and the client
 * chooses the next server.</p>
 * <p>A wait ends when the connection is closed, and a {@link Connection#forceReconnect()} call cuts it short. A pick is
 * an attempt like any other: a failed one counts toward {@link Options.Builder#maxReconnects(int)}. Picks take no part
 * in the client's rounds over the pool, and the wait between rounds is for the servers the client chooses. A server
 * the handler picked is dialed after the wait even when {@link Connection#setServers(java.util.Collection)} removed it
 * from the pool during the wait.</p>
 * <p>The handler picks among the servers of a {@code NatsServerPool}: the one the client creates, or one set with
 * {@link Options.Builder#serverPool(ServerPool)}, a subclass included. Options that set a handler and any other pool
 * are refused when they are built. For a server the handler picks, the pool's {@link ServerPool#nextServer()} is not
 * called; its {@link ServerPool#connectFailed} and {@link ServerPool#connectSucceeded} are. The handler is shown the
 * list that {@code NatsServerPool} keeps, not one a subclass keeps of its own, and is not called while that list is
 * empty.</p>
 * <p>Connections made from the same options share the handler, so several threads can call it at the same time.</p>
 */
public interface ReconnectToServerHandler {

    /**
     * Picks the server of the next reconnect attempt.
     * @param context the servers to pick from, the number of the attempt, the connection and the last INFO
     * @return the server and the wait, or null to let the client choose
     */
    @Nullable
    ServerSelection selectServer(@NonNull ReconnectContext context);
}
