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

import java.time.Duration;

/**
 * What a {@link ReconnectToServerHandler} picks: the server the next reconnect attempt goes to, and how long to wait
 * before it is dialed.
 */
public final class ServerSelection {
    private final PoolServer server;
    private final Duration delay;

    private ServerSelection(PoolServer server, Duration delay) {
        this.server = server;
        this.delay = delay;
    }

    /**
     * Picks a server, dialed after the client's own wait: none before the first pick of a reconnect,
     * unless {@link Options.Builder#reconnectDelayBehavior(Options.ReconnectDelayBehavior)} asks for one, and before
     * each later pick {@link Options.Builder#reconnectWait(Duration)} plus jitter, or
     * {@link ReconnectDelayHandler#getWaitTime(long)} with the count of picks before it. See
     * {@link ReconnectToServerHandler}.
     * @param server a server of {@link ReconnectContext#getServers()}
     * @return the selection
     * @throws IllegalArgumentException if the server is null
     */
    @NonNull
    public static ServerSelection of(@NonNull PoolServer server) {
        return new ServerSelection(requireServer(server), null);
    }

    /**
     * Picks a server, dialed after the given wait. {@link Duration#ZERO} dials it at once.
     * @param server a server of {@link ReconnectContext#getServers()}
     * @param delay the wait before the server is dialed, zero or more
     * @return the selection
     * @throws IllegalArgumentException if the server or the delay is null, or the delay is negative
     */
    @NonNull
    public static ServerSelection of(@NonNull PoolServer server, @NonNull Duration delay) {
        if (delay == null || delay.isNegative()) {
            throw new IllegalArgumentException("The delay cannot be null or negative; Duration.ZERO dials at once.");
        }
        return new ServerSelection(requireServer(server), delay);
    }

    private static PoolServer requireServer(PoolServer server) {
        if (server == null) {
            throw new IllegalArgumentException("The server cannot be null; return null to let the client choose.");
        }
        return server;
    }

    /**
     * The server picked.
     * @return the server
     */
    @NonNull
    public PoolServer getServer() {
        return server;
    }

    /**
     * The wait before the server is dialed.
     * @return the wait, or null for the client's own wait, see {@link #of(PoolServer)}
     */
    @Nullable
    public Duration getDelay() {
        return delay;
    }
}
