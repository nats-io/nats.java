// Copyright 2020 The NATS Authors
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
 * Allows the developer to provide the duration of time to before reconnecting a second or more
 * time through the servers list
 * <p>With a {@link ReconnectToServerHandler}, {@link #getWaitTime(long)} is also asked before a server it picks
 * without a delay of its own, with the count of picks before that one, see {@link ServerSelection#of(PoolServer)}.</p>
 */
public interface ReconnectDelayHandler {

    /**
     * Get the duration of time to wait before trying to reconnect against the server list
     *
     * @param totalTries the total number of individual tries to connect to a server
     *
     * @return The wait time
     */
    Duration getWaitTime(long totalTries);
}
