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

package io.nats.client.utils;

import io.nats.client.ReconnectContext;
import io.nats.client.ReconnectToServerHandler;
import io.nats.client.ServerSelection;
import org.jspecify.annotations.NonNull;

/**
 * Concrete ReconnectToServerHandler used to test setting it via PROP_RECONNECT_TO_SERVER_HANDLER_CLASS.
 * Requires a public no-arg constructor for reflective instantiation. It picks the first server.
 */
public class CoverageReconnectToServerHandler implements ReconnectToServerHandler {
    @Override
    public ServerSelection selectServer(@NonNull ReconnectContext context) {
        return ServerSelection.of(context.getServers().get(0));
    }
}
