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

package io.nats.client.impl;

import io.nats.client.*;
import io.nats.client.api.ConsumerInfo;

import java.io.IOException;
import java.time.Duration;

class NatsIterableConsumer extends NatsMessageConsumer implements IterableConsumer {

    NatsIterableConsumer(SimplifiedSubscriptionMaker subscriptionMaker, ConsumerInfo cachedConsumerInfo, ConsumeOptions opts) throws IOException, JetStreamApiException {
        super(subscriptionMaker, cachedConsumerInfo, opts, null, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Message nextMessage(Duration timeout) throws InterruptedException, JetStreamStatusCheckedException {
        try {
            NatsJetStreamPullSubscription s = sub;
            Message msg;
            if (isDraining() && timeout != null && timeout.toNanos() <= 0) {
                // No wait without limit during a drain. Once the drain's flush is done, its queue hands over what it
                // holds without waiting, so the read of a wait without limit would spin; this read returns null then,
                // and before then it waits until a message arrives or the flush is done.
                msg = s._nextUnmanaged(Long.MAX_VALUE, null);
            }
            else {
                msg = s.nextMessage(timeout);
            }
            if (msg != null) {
                updateProcessed(msg);
            }
            return msg;
        }
        catch (JetStreamStatusException e) {
            throw new JetStreamStatusCheckedException(e);
        }
        catch (IllegalStateException i) {
            // this happens if the consumer is stopped, since it is
            // drained/unsubscribed, so don't pass it on if it's expected
            return null;
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Message nextMessage(long timeoutMillis) throws InterruptedException, JetStreamStatusCheckedException {
        return nextMessage(Duration.ofMillis(timeoutMillis));
    }
}
