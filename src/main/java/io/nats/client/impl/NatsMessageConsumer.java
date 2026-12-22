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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.ReentrantLock;

class NatsMessageConsumer extends NatsMessageConsumerBase implements PullManagerObserver {
    protected final ConsumeOptions consumeOpts;
    protected final SimplifiedSubscriptionMaker subscriptionMaker;
    protected final Dispatcher userDispatcher;
    protected final MessageHandler userMessageHandler;

    protected final int thresholdMessages;
    protected final long thresholdBytes;
    protected final boolean isTrackingBytes;

    // The pending counters are written by the reader thread (a message or a status arrives), by the dispatcher or the
    // application's thread (a message is handled or taken), and by the thread of a re-subscribe. Every entry point that
    // touches them takes this lock, which also orders a re-pull against the start of a drain (markDraining), so a pull
    // goes out before the drain's UNSUB or not at all. Subscribing is never done under it: for an ordered consumer that
    // is a JetStream API request whose reply the reader thread delivers, and the reader may be waiting for this lock.
    protected final ReentrantLock pendingLock;
    protected int pendingReceivedMessages;
    protected long pendingReceivedBytes;
    protected boolean noReceivedArePending;
    protected boolean forcePull;
    protected int pendingProcessedMessages;
    protected long pendingProcessedBytes;
    protected boolean processedHasCrossedThreshold;

    NatsMessageConsumer(SimplifiedSubscriptionMaker subscriptionMaker,
                        ConsumerInfo cachedConsumerInfo,
                        ConsumeOptions consumeOpts,
                        Dispatcher userDispatcher,
                        final MessageHandler userMessageHandler) throws IOException, JetStreamApiException
    {
        super(cachedConsumerInfo);

        this.subscriptionMaker = subscriptionMaker;
        this.consumeOpts = consumeOpts;
        this.userDispatcher = userDispatcher;
        this.userMessageHandler = userMessageHandler;
        this.pendingLock = new ReentrantLock();

        int bm = consumeOpts.getBatchSize();
        long bb = consumeOpts.getBatchBytes();
        int rePullMessages = Math.max(1, bm * consumeOpts.getThresholdPercent() / 100);
        long rePullBytes = bb == 0 ? 0 : Math.max(1, bb * consumeOpts.getThresholdPercent() / 100);
        // The threshold is what the pending count has to drop below for the next pull. A batch of 1
        // gives a re-pull size of 1 and so a threshold of 0, which pending can never go below, so the
        // consumer pulled once and then stopped. Never let the threshold fall under 1.
        int thresholdM = bm - rePullMessages;
        thresholdMessages = thresholdM < 1 ? 1 : thresholdM;
        long thresholdB = bb - rePullBytes;
        thresholdBytes = bb == 0 ? Integer.MIN_VALUE : (thresholdB < 1 ? 1 : thresholdB);
        isTrackingBytes = rePullBytes > 0;
        doSub(true);
    }

    @Override
    protected void markDraining(CompletableFuture<Boolean> future) {
        pendingLock.lock();
        try {
            super.markDraining(future);
        }
        finally {
            pendingLock.unlock();
        }
    }

    // under pendingLock
    protected void fullResetPending() {
        pendingReceivedMessages = 0;
        pendingReceivedBytes = 0;
        noReceivedArePending = true;
        forcePull = true;
        pendingProcessedMessages = 0;
        pendingProcessedBytes = 0;
        processedHasCrossedThreshold = true;
    }

    // under pendingLock
    protected void statusAdjustPending(int messages, long bytes) {
        pendingReceivedMessages = Math.max(0, pendingReceivedMessages - messages);
        pendingReceivedBytes = Math.max(0, pendingReceivedBytes - bytes);
        noReceivedArePending = pendingReceivedMessages == 0 || (isTrackingBytes && pendingReceivedBytes == 0);
        forcePull = true;
        pendingProcessedMessages = Math.max(0, pendingProcessedMessages - messages);
        pendingProcessedBytes = Math.max(0, pendingProcessedBytes - bytes);
        processedHasCrossedThreshold = pendingProcessedMessages < thresholdMessages || (isTrackingBytes && pendingProcessedBytes < thresholdBytes);
    }

    // under pendingLock
    protected void aboutToPull(int messages, long bytes) {
        pendingReceivedMessages += messages;
        pendingReceivedBytes += bytes;
        noReceivedArePending = false;
        forcePull = false;
        pendingProcessedMessages += messages;
        pendingProcessedBytes += bytes;
        processedHasCrossedThreshold = false;
    }

    protected void updateProcessed(Message msg) {
        pendingLock.lock();
        try {
            pendingProcessedMessages = Math.max(0, pendingProcessedMessages - 1);
            if (pendingProcessedMessages < thresholdMessages) {
                processedHasCrossedThreshold = true;
            }
            if (isTrackingBytes) {
                pendingProcessedBytes = Math.max(0, pendingProcessedBytes - msg.consumeByteCount());
                processedHasCrossedThreshold |= pendingProcessedBytes < thresholdBytes;
            }
            afterPendingUpdated();
        }
        finally {
            pendingLock.unlock();
        }
    }

    @Override
    public void messageReceived(Message msg) {
        pendingLock.lock();
        try {
            pendingReceivedMessages = Math.max(0, pendingReceivedMessages - 1);
            if (pendingReceivedMessages == 0) {
                noReceivedArePending = true;
            }
            if (isTrackingBytes) {
                pendingReceivedBytes = Math.max(0, pendingReceivedBytes - msg.consumeByteCount());
                noReceivedArePending |= pendingReceivedBytes == 0;
            }
            afterPendingUpdated();
        }
        finally {
            pendingLock.unlock();
        }
    }

    @Override
    public void pullCompletedWithStatus(int messages, long bytes) {
        pendingLock.lock();
        try {
            if (messages == -1) {
                // status without Nats-Pending-* headers
                fullResetPending();
            }
            else {
                statusAdjustPending(messages, bytes);
            }
            afterPendingUpdated();
        }
        finally {
            pendingLock.unlock();
        }
    }

    // Called by the heartbeat alarm, and by the ordered manager when the consumer sequence has a gap; never on the
    // reader thread, so it may hold stateLock while it subscribes again.
    @Override
    public void pullTerminatedByError() {
        synchronized (stateLock) {
            // A drain or a close is ending this consumer. It is not subscribed again: a new subscription would outlive
            // the drain, which ends the one it knows, and would undo a close. What was received is the drain's to hand
            // over or the close's to discard.
            if (isDraining() || stopped.get()) {
                return;
            }
            try {
                shutdownSub();
                doSub(false);
            }
            catch (JetStreamApiException | IOException e) {
                resetOnException();
            }
        }
    }

    void doSub(boolean first) throws JetStreamApiException, IOException {
        MessageHandler mh = userMessageHandler == null ? null : msg -> {
            try {
                userMessageHandler.onMessage(msg);
            }
            finally {
                updateProcessed(msg);
            }
        };

        try {
            stopped.set(false);
            finished.set(false);
            // not under pendingLock, see the comment on the lock
            NatsJetStreamPullSubscription newSub = subscriptionMaker.subscribe(mh, userDispatcher, pmm, null);
            pendingLock.lock();
            try {
                super.initSub(newSub, !first);
                fullResetPending();
                rePull();
            }
            finally {
                pendingLock.unlock();
            }
        }
        catch (JetStreamApiException | IOException e) {
            if (first) {
                throw e;
            }
            resetOnException();
        }
    }

    private void resetOnException() {
        pendingLock.lock();
        try {
            fullResetPending();
        }
        finally {
            pendingLock.unlock();
        }
        pmm.updateLastMessageReceived();
        pmm.initOrResetHeartbeatTimer();
    }

    // under pendingLock
    protected void afterPendingUpdated() {
        // A drain or a close stopped this consumer: no more pulls. The subscription is theirs to end: closing it here,
        // as a stop once did when everything had been received, would discard what was still queued for the handler.
        if (stopped.get() || isDraining()) {
            return;
        }
        if (forcePull || processedHasCrossedThreshold) {
            rePull();
        }
    }

    // under pendingLock
    protected void rePull() {
        if (isDraining()) {
            return; // nothing is asked for once a drain starts, see markDraining
        }
        int rePullMessages = Math.max(1, consumeOpts.getBatchSize() - pendingProcessedMessages);
        long rePullBytes = consumeOpts.getBatchBytes() == 0 ? 0 : consumeOpts.getBatchBytes() - pendingProcessedBytes;
        PinnablePullRequestOptions pro = new PinnablePullRequestOptions(pmm.currentPinId,
            PullRequestOptions.builder(rePullMessages)
                .maxBytes(rePullBytes)
                .expiresIn(consumeOpts.getExpiresInMillis())
                .idleHeartbeat(consumeOpts.getIdleHeartbeat())
                .group(consumeOpts.getGroup())
                .priority(consumeOpts.getPriority())
                .minPending(consumeOpts.getMinPending())
                .minAckPending(consumeOpts.getMinAckPending()));
        aboutToPull(rePullMessages, rePullBytes);
        sub._pull(pro, consumeOpts.raiseStatusWarnings(), this);
    }
}
