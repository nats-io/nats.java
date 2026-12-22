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

import io.nats.client.support.NatsUri;
import org.jspecify.annotations.NonNull;

/**
 * A server of the connection's pool, as a {@link ReconnectToServerHandler} is shown it: a snapshot taken just before
 * the handler is called, which does not change afterward. The handler picks one by returning it in a
 * {@link ServerSelection}; the client matches it to the pool by its url, so a server the handler did not get from the
 * list is matched the same way.
 */
public interface PoolServer {

    /**
     * The url of the server, as {@link Connection#getServers()} lists it. It carries the credentials it was
     * configured with, if any; for a log use {@link #toString()}.
     * @return the url
     */
    @NonNull
    String getUrl();

    /**
     * The failed attempts of the server that count toward {@link Options.Builder#maxReconnects(int)}. A lost
     * connection counts as a failed attempt of the server it was connected to. A server that has had every attempt
     * the limit allows has left the pool, so it is not shown.
     * <p>While the server stays in the pool, the count is reset only when the client connects to that server, so it can
     * be left from an earlier reconnect; {@link ReconnectContext#getAttempt()} starts again with each reconnect. A pool
     * set in the options is shared by every connection made from them, and so is the count.</p>
     * @return the count of failed attempts
     */
    int getFailedAttempts();

    /**
     * Whether the server was discovered from the cluster, from the {@code connect_urls} of a server's INFO, rather
     * than given in the options or to {@link Connection#setServers(java.util.Collection)}.
     * @return true if the server was discovered
     */
    boolean isDiscovered();

    /**
     * The url with its credentials hidden, see {@link NatsUri#redactUrl(String)}.
     * @return the redacted url
     */
    @Override
    @NonNull
    String toString();
}
