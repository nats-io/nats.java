// Copyright 2024 The NATS Authors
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

import io.nats.client.MessageHandler;

import java.util.concurrent.atomic.AtomicLong;

class NatsDispatcherWithExecutor extends NatsDispatcher {

    // the handlers handed to the executor that have not returned yet
    private final AtomicLong handlersRunning;

    NatsDispatcherWithExecutor(NatsConnection conn, MessageHandler handler) {
        super(conn, handler);
        this.handlersRunning = new AtomicLong();
    }

    @Override
    public void run() {
        try {
            while (running.get() && !Thread.interrupted()) {
                NatsMessage msg = this.incoming.pop(this.waitForMessage);
                if (msg != null) {
                    NatsSubscription sub = msg.getNatsSubscription();
                    boolean handedOver = false;
                    if (sub != null && sub.isActive()) {
                        MessageHandler handler = nonDefaultHandlerBySid.get(sub.getSID());
                        if (handler == null) {
                            handler = defaultHandler;
                        }
                        // A dispatcher can have a null defaultHandler. You can't subscribe without a handler,
                        // but messages might come in while the dispatcher is being closed or after unsubscribe
                        // and the [non-default] handler has already been removed from subscriptionHandlers
                        if (handler != null) {
                            sub.incrementDeliveredCount();
                            this.incrementDeliveredCount();
                            handOver(sub, handler, msg);
                            handedOver = true; // counted down when its handler returns
                        }
                    }
                    if (sub != null && !handedOver) {
                        // skipped, the message no longer holds up the drain of its subscription
                        sub.decrementDispatcherPending();
                    }
                }

                if (breakRunLoop()) {
                    return;
                }
            }
        }
        catch (InterruptedException exp) {
            if (this.running.get()){
                this.connection.processException(exp);
            } //otherwise we did it
            Thread.currentThread().interrupt();
        }
        finally {
            this.running.set(false);
            this.thread = null;
        }
    }

    // Hands the message to its handler on the executor. The message counts as handled, for the drain of its
    // subscription and of this dispatcher, when the handler has returned.
    private void handOver(NatsSubscription sub, MessageHandler handler, NatsMessage msg) {
        handlersRunning.incrementAndGet();
        boolean handedOver = false;
        try {
            connection.getExecutor().execute(() -> {
                try {
                    try {
                        handler.onMessage(msg);
                    } catch (Exception exp) {
                        connection.processException(exp);
                    } catch (Error err) {
                        connection.processException(new Exception(err));
                    }

                    if (sub.reachedUnsubLimit()) {
                        connection.invalidate(sub);
                    }
                }
                finally {
                    // whatever happened above, or the drains waiting for this count never complete
                    sub.decrementDispatcherPending();
                    handlersRunning.decrementAndGet();
                }
            });
            handedOver = true;
        }
        finally {
            if (!handedOver) { // the executor refused the task
                sub.decrementDispatcherPending();
                handlersRunning.decrementAndGet();
            }
        }
    }

    // The loop of this dispatcher hands each message to the executor and goes on, so the loop being done and the queue
    // empty does not make it drained: the handlers it handed messages to must have returned too.
    @Override
    public boolean isDrained() {
        return super.isDrained() && handlersRunning.get() == 0;
    }
}
