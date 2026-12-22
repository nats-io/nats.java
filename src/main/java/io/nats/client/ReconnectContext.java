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

import io.nats.client.api.ServerInfo;
import org.jspecify.annotations.NonNull;

import java.util.List;

/**
 * What a {@link ReconnectToServerHandler} is given for one call. The client creates it, and a later version of the
 * client can add methods to it. The servers and the INFO are taken just before the call and do not change afterward.
 */
public interface ReconnectContext {

    /**
     * The connection that reconnects. Connections made from the same options share the handler, and this tells them
     * apart.
     * <p>The handler runs on the thread that reconnects, so what it calls on the connection must not block. A flush, a
     * request, a drain and a wait on the future of {@link Connection#forceReconnectAsync()} do, and can hold the
     * reconnect for good. It can call {@link Connection#close()}, {@link Connection#setServers(java.util.Collection)}
     * and {@link Connection#forceReconnect()}. The server it returns is looked for in the pool after the call, so in
     * the new list after a {@code setServers}. A {@code forceReconnect} returns at once, and cuts short the next wait
     * of the reconnect under way.</p>
     * @return the connection
     */
    @NonNull
    Connection getConnection();

    /**
     * The number of this call: 1 on the first call of a reconnect, one more on each later call, and 1 again with the
     * next reconnect. An attempt the client makes without calling the handler is not counted. A
     * {@link Connection#forceReconnect()} during a reconnect joins that reconnect, so the count goes on.
     * @return the attempt number, from 1
     */
    int getAttempt();

    /**
     * The servers of the pool, without the servers that have had every attempt
     * {@link Options.Builder#maxReconnects(int)} allows. Never empty, since a reconnect with no server left closes the
     * connection without calling the handler. The list is the handler's own: it can sort it or remove from it, which
     * changes neither the pool nor the list of a later call.
     * @return the servers
     */
    @NonNull
    List<@NonNull PoolServer> getServers();

    /**
     * The last INFO the client received, as {@link Connection#getServerInfo()} returns it. It can come from a server
     * the client then failed to connect to, and it is {@link ServerInfo#EMPTY_INFO} before any INFO arrived.
     * @return the INFO
     */
    @NonNull
    ServerInfo getServerInfo();
}
