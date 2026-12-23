// Copyright 2015-2026 The NATS Authors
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
import io.nats.client.ConnectionListener.Events;
import io.nats.client.Options.HostnameResolveMode;
import io.nats.client.api.ServerInfo;
import io.nats.client.support.*;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.net.InetAddress;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

import static io.nats.client.support.NatsConstants.*;
import static io.nats.client.support.NatsRequestCompletableFuture.CancelAction;
import static io.nats.client.support.Validator.emptyAsNull;
import static java.nio.charset.StandardCharsets.UTF_8;

class NatsConnection implements Connection {

    public static final double NANOS_PER_SECOND = 1_000_000_000.0;

    protected final Options options;
    protected final boolean forceFlushOnRequest;

    protected final StatisticsCollector statistics;

    protected volatile boolean connecting; // you can only connect in one thread
    protected volatile boolean disconnecting; // you can only disconnect in one thread
    protected volatile boolean closing; // respect a close call regardless
    protected Exception exceptionDuringConnectChange; // exception occurred in another thread while dis/connecting
    protected final ReentrantLock closeSocketLock;

    private volatile Status status;
    protected final ReentrantLock statusLock;
    protected final Condition statusChanged;

    protected CompletableFuture<DataPort> dataPortFuture;
    protected DataPort dataPort;
    // the data port of an attempt in progress, from its connect until the attempt ends, so that close() can end it
    private volatile DataPort attemptDataPort;
    // true while the INFO read in plaintext before a TLS upgrade is handled; see readInitialInfo and handleInfo
    private volatile boolean infoBeforeTlsUpgrade;
    // why the last connection attempt failed, the cause of the exception a failed connect throws; see tryToConnect
    private volatile Throwable connectFailure;
    // the reason a discovered ip address is skipped under TLS when it has no name to verify against; see handleInfo
    static final String DISCOVERED_IP_HAS_NO_NAME = "the server is an ip address with no name to verify its certificate against, learned through a server given as an ip address; set tlsServerName to the name the certificates carry, or tlsVerifyDiscoveredByIp to verify it against its address";
    // the reason a server the pool hands out is skipped once the connection uses TLS, when it was learned from an INFO
    // that arrived without TLS and the name it would be verified against came without TLS as well; see skipReason. It
    // does not suggest turning the name check off, which is what lifts the skip
    static final String LEARNED_WITHOUT_TLS = "the server was learned from an INFO that arrived without TLS, and the connection uses TLS now: the name its certificate would be verified against came without TLS, so it is not trusted. The server is used once an INFO that arrives over TLS names it. An SSLContext in the options, tlsServerName or tlsVerifyDiscoveredByIp keeps TLS on from the first server, so that servers are learned over TLS";

    // TLS for this connection, which the options cannot hold, since options can be shared between connections. It
    // starts from the context of the options and only ever goes from no TLS to TLS: a tls:// or wss:// url the server
    // pool hands out, or holds in its list, turns it on with SSLContext.getDefault(), see turnTlsOnFromPool. Both
    // fields are written under serverLock, tlsRequired first, and read without it, the context first, see isTlsOn and
    // tlsContextForAttempt. TLS required with no context is a connection whose default context could not be had: its
    // attempts fail, and none goes out without TLS
    private volatile boolean tlsRequired;
    private volatile SSLContext tlsContext;
    // held while a server is taken from the pool, while TLS is turned on from the pool and while the checks made before
    // a server is dialed read the pool and the TLS state, so that what is done together reads one state, and while
    // setServers replaces the servers and turns TLS on for them. Never held during a lookup, a dial or a wait
    private final ReentrantLock serverLock;
    // the SSL context of the attempt in progress, or of the attempt that made the connection in use: null when it
    // does not use TLS. Set in tryToConnect once the reader and writer of the connection before have stopped, so it
    // also tells handleInfo which transport an INFO came on
    private volatile SSLContext attemptTlsContext;
    // the servers learned without TLS through the server pool of this connection, shared with every connection that
    // uses the same pool, see LearnedWithoutTls
    private final LearnedWithoutTls learnedWithoutTls;
    // the hosts of the servers in the options, lower case
    private final Set<String> optionHosts;
    // the hosts of the servers the user gave: those of the options, and those of the list setServers last gave, lower
    // case. A server under one of them is not skipped, see skipReason
    private volatile Set<String> configuredHosts;

    /**
     * The servers learned from the connect_urls of an INFO that arrived without TLS, and not named since by an INFO
     * that arrived over TLS, for one ServerPool instance. Kept for any ServerPool, since a pool builds its own urls.
     * The record is the pool's, not a connection's: a pool set in the options is shared by every connection made from
     * them, so a server one connection learned without TLS is in the pool for the others too, which may use TLS from
     * their first attempt. Indexed by host, lower case, with the ports learned under it.
     * <p>A report over TLS is permanent, across the connections of the pool: the server gains TLS, whether it was
     * learned without TLS before or not, and no later report without TLS, which a tampered INFO on another connection
     * could be, takes it away. Any SSL context counts as TLS, a trust-all one included: it cannot be told reliably,
     * since a user can supply a trust-all context of their own, and treating it as plaintext would make an opentls
     * connection skip its own discovered servers. Both sets are guarded by the record's lock.</p>
     * <p>Neither set has a bound. Dropping old entries would let whoever can change a plaintext INFO flood the record
     * until the name they injected falls out of it and is trusted. The servers learned over TLS are kept for the same
     * reason: dropping one would let a plaintext report take it away again. The record holds one entry for each address
     * advertised to the connections of the pool.</p>
     */
    static final class LearnedWithoutTls {
        private final Map<String, Set<Integer>> portsByHost = new HashMap<>();
        private final Set<String> learnedOverTls = new HashSet<>(); // host:port, the host lower case

        // a report from an INFO that arrived without TLS: kept unless a connection of the pool learned it over TLS
        synchronized void reportedWithoutTls(String host, int port) {
            if (!learnedOverTls.contains(host + ":" + port)) {
                portsByHost.computeIfAbsent(host, h -> new HashSet<>()).add(port);
            }
        }

        // a report from an INFO that arrived over TLS: the server gains TLS for good
        synchronized void reportedOverTls(String host, int port) {
            learnedOverTls.add(host + ":" + port);
            Set<Integer> ports = portsByHost.get(host);
            if (ports != null && ports.remove(port) && ports.isEmpty()) {
                portsByHost.remove(host);
            }
        }

        synchronized boolean contains(String host, int port) {
            Set<Integer> ports = portsByHost.get(host);
            return ports != null && ports.contains(port);
        }

        synchronized boolean hasHost(String host) {
            return portsByHost.containsKey(host);
        }

        synchronized boolean isEmpty() {
            return portsByHost.isEmpty();
        }
    }

    // The record of each pool instance, keyed by identity, not by equals and hashCode: a pool's equals and hashCode can
    // follow its list, which changes as servers are discovered, and a record found that way would be lost to the next
    // connection of the same pool. The keys are weak, so a pool that nothing uses any more is let go, and its entry is
    // dropped on a later access; a record holds no reference to its pool. Guarded by the map itself
    private static final Map<PoolKey, LearnedWithoutTls> LEARNED_WITHOUT_TLS_BY_POOL = new HashMap<>();
    private static final ReferenceQueue<ServerPool> RELEASED_POOLS = new ReferenceQueue<>();

    // a weak reference to a pool, equal only to a reference to the same instance
    private static final class PoolKey extends WeakReference<ServerPool> {
        private final int hash;

        PoolKey(ServerPool pool, @Nullable ReferenceQueue<ServerPool> queue) {
            super(pool, queue);
            hash = System.identityHashCode(pool);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true; // also a key whose pool was let go, when it is removed
            }
            if (!(o instanceof PoolKey)) {
                return false;
            }
            ServerPool pool = get();
            return pool != null && pool == ((PoolKey) o).get();
        }
    }

    static LearnedWithoutTls learnedWithoutTlsFor(ServerPool pool) {
        synchronized (LEARNED_WITHOUT_TLS_BY_POOL) {
            Reference<? extends ServerPool> released;
            while ((released = RELEASED_POOLS.poll()) != null) {
                LEARNED_WITHOUT_TLS_BY_POOL.remove(released);
            }
            LearnedWithoutTls record = LEARNED_WITHOUT_TLS_BY_POOL.get(new PoolKey(pool, null));
            if (record == null) {
                record = new LearnedWithoutTls();
                LEARNED_WITHOUT_TLS_BY_POOL.put(new PoolKey(pool, RELEASED_POOLS), record);
            }
            return record;
        }
    }
    // bytes read past the INFO line, handed to the reader when it starts; see readInitialInfo
    private byte[] infoTrailingBytes;
    // completed by the first INFO the reader handles while an attempt waits for the INFO that follows the first PONG
    private volatile CompletableFuture<Void> infoAfterPong;
    protected NatsUri currentServer;
    protected NatsUri connectingServer;
    protected NatsUri lastServer;
    // the wait between rounds waits on it; a forceReconnect call during a run completes it, which ends the wait in
    // progress or the next one. Each run starts with a new one, see claimRun
    protected volatile CompletableFuture<Boolean> reconnectWaiter;
    protected final ConcurrentHashMap<NatsUri, String> serverAuthErrors;

    protected NatsConnectionReader reader;
    protected NatsConnectionWriter writer;

    protected final AtomicReference<ServerInfo> serverInfo;

    protected final Map<String, NatsSubscription> subscribers;
    protected final Map<String, NatsDispatcher> dispatchers; // use a concurrent map so we get more consistent iteration behavior
    protected final Collection<ConnectionListener> connectionListeners;
    protected final Map<String, NatsRequestCompletableFuture> responsesAwaiting;
    protected final Map<String, NatsRequestCompletableFuture> responsesRespondedTo;
    protected final ConcurrentLinkedDeque<CompletableFuture<Boolean>> pongQueue;

    protected final String mainInbox;
    protected final AtomicReference<NatsDispatcher> inboxDispatcher;
    protected final ReentrantLock inboxDispatcherLock;
    protected ScheduledTask pingTask;
    protected ScheduledTask cleanupTask;

    protected final AtomicBoolean needPing;

    protected final AtomicLong nextSid;
    protected final NUID nuid;

    protected final AtomicReference<String> connectError;
    protected final AtomicReference<String> lastError;
    protected final AtomicReference<CompletableFuture<Boolean>> draining;
    protected final AtomicBoolean blockPublishForDrain;
    // set, under the statusLock, when the connection is lost during a drain; it is not reconnected (see
    // handleCommunicationIssue and drain)
    protected volatile boolean lostDuringDrain;
    protected final AtomicBoolean tryingToConnect;
    // A connect, a reconnect after a lost connection and a forced reconnect each hold tryingToConnect while they run,
    // so one runs at a time. The run that holds it has a future, completed when the run ends: normally when it ends
    // connected, with an IOException otherwise. A forceReconnect call made during a run waits on that run's future.
    // runFuture changes together with tryingToConnect, under runLock, see claimRun and endRun
    private final ReentrantLock runLock = new ReentrantLock();
    private CompletableFuture<Void> runFuture;
    private volatile Thread runThread; // the thread a run is running on, which must not wait on its own future

    // these are not final so they can be nullified on close
    protected ExecutorService callbackExecutor;
    protected ExecutorService executor;
    protected ExecutorService connectExecutor;
    protected ExecutorService readerExecutor;
    protected ExecutorService writerExecutor;
    protected ScheduledExecutorService scheduledExecutor;

    protected final boolean advancedTracking;

    protected final ServerPool serverPool;
    protected final DispatcherFactory dispatcherFactory;
    protected final @NonNull CancelAction cancelAction;

    protected final boolean trace;
    protected final TimeTraceLogger timeTraceLogger;

    // allows user to opt into the level of subject validation they want
    protected interface SubjectReplyValidator {
        String validate(String subject, boolean required);
    }

    protected final SubjectReplyValidator subjectValidator;
    protected final SubjectReplyValidator replyValidator;

    protected String subjectValidate(String subject, boolean required) {
        return subjectValidator.validate(subject, required);
    }

    protected String replyValidate(String replyTo) {
        return replyValidator.validate(replyTo, false);
    }

    protected NatsConnection(@NonNull Options options) {
        trace = options.isTraceConnection();
        timeTraceLogger = options.getTimeTraceLogger();
        timeTraceLogger.trace("creating connection object");

        this.options = options;
        forceFlushOnRequest = options.forceFlushOnRequest();

        advancedTracking = options.isTrackAdvancedStats();
        this.statistics = options.getStatisticsCollector() == null ? new NatsStatistics() : options.getStatisticsCollector();
        this.statistics.setAdvancedTracking(advancedTracking);

        this.closeSocketLock = new ReentrantLock();

        this.statusLock = new ReentrantLock();
        this.statusChanged = this.statusLock.newCondition();
        this.status = Status.DISCONNECTED;
        this.reconnectWaiter = new CompletableFuture<>();
        this.reconnectWaiter.complete(Boolean.TRUE);

        this.connectionListeners = ConcurrentHashMap.newKeySet();
        if (options.getConnectionListener() != null) {
            addConnectionListener(options.getConnectionListener());
        }

        this.dispatchers = new ConcurrentHashMap<>();
        this.subscribers = new ConcurrentHashMap<>();
        this.responsesAwaiting = new ConcurrentHashMap<>();
        this.responsesRespondedTo = new ConcurrentHashMap<>();
        this.serverAuthErrors = new ConcurrentHashMap<>();

        this.nextSid = new AtomicLong(1);
        timeTraceLogger.trace("creating NUID");
        this.nuid = new NUID();
        this.mainInbox = createInbox() + ".*";

        this.lastError = new AtomicReference<>();
        this.connectError = new AtomicReference<>();

        this.serverInfo = new AtomicReference<>(ServerInfo.EMPTY_INFO); // we want serverInfo.get to never return a null
        this.inboxDispatcher = new AtomicReference<>();
        this.inboxDispatcherLock = new ReentrantLock();
        this.pongQueue = new ConcurrentLinkedDeque<>();
        this.draining = new AtomicReference<>();
        this.blockPublishForDrain = new AtomicBoolean();
        this.tryingToConnect = new AtomicBoolean();

        timeTraceLogger.trace("creating executors");
        options.incrementExecutorUse();
        this.executor = options.getExecutor();
        this.callbackExecutor = options.getCallbackExecutor();
        this.connectExecutor = options.getConnectExecutor();
        this.readerExecutor = options.getReaderExecutor();
        this.writerExecutor = options.getWriterExecutor();
        this.scheduledExecutor = options.getScheduledExecutor();

        timeTraceLogger.trace("creating reader and writer");
        this.reader = new NatsConnectionReader(this);
        this.writer = new NatsConnectionWriter(this);

        this.needPing = new AtomicBoolean(true);

        tlsContext = options.getSslContext();
        tlsRequired = tlsContext != null;
        serverLock = new ReentrantLock();
        Set<String> hosts = new HashSet<>();
        for (NatsUri nuri : options.getNatsServerUris()) {
            hosts.add(nuri.getHost().toLowerCase());
        }
        optionHosts = Collections.unmodifiableSet(hosts);
        configuredHosts = optionHosts;

        serverPool = options.getServerPool() == null ? new NatsServerPool() : options.getServerPool();
        serverPool.initialize(options);
        learnedWithoutTls = learnedWithoutTlsFor(serverPool);
        dispatcherFactory = options.getDispatcherFactory() == null ? new DispatcherFactory() : options.getDispatcherFactory();

        cancelAction = options.isReportNoResponders() ? CancelAction.REPORT : CancelAction.CANCEL;

        timeTraceLogger.trace("connection object created");

        switch (options.subjectValidationType()) {
            case None:
                subjectValidator = (subject, required) -> required
                    ? Validator.required(subject, "Subject")
                    : Validator.emptyAsNull(subject);
                replyValidator = (replyTo, required) -> Validator.emptyAsNull(replyTo);
                break;
            case Strict:
                subjectValidator = (subject, required) ->
                    Validator.validateSubjectTermStrict(subject, "Subject", required);
                replyValidator = Validator::validateReplyTo;
                break;
            default:
                subjectValidator = (subject, required) ->
                    Validator.validateSubjectTerm(subject, "Subject", required);
                replyValidator = Validator::validateReplyTo;
                break;
        }
    }

    // Connect is only called after creation
    protected void connect(boolean reconnectOnConnect) throws InterruptedException, IOException {
        CompletableFuture<Void> run = claimRun();
        if (run != null) {
            // the type is given, since the javac of Java 8 infers Exception from the two exceptions connectImpl throws
            this.<IOException>runClaimed(run, () -> connectImpl(reconnectOnConnect));
        }
    }

    protected void connectImpl(boolean reconnectOnConnect) throws InterruptedException, IOException {
        if (options.getServers().isEmpty()) {
            throw new IllegalArgumentException("No servers provided in options");
        }

        boolean trace = options.isTraceConnection();
        long start = NatsSystemClock.nanoTime();

        this.lastError.set(null);
        this.connectFailure = null;

        timeTraceLogger.trace("starting connect loop");

        Set<NatsUri> failList = new HashSet<>();
        boolean keepGoing = true;
        Set<NatsUri> pass = new HashSet<>();    // the servers tried in this one pass over the pool
        // A server that is not dialed, mapped to the count of usable servers handed out when it was last supplied.
        // The pool is told to drop a rejected server; if it supplies one again with nothing usable in between, it has nothing else.
        Map<NatsUri, Long> notDialed = new HashMap<>();
        long usableCount = 0;

        while (keepGoing) {
            NatsUri cur;
            String rejection;
            String skip;
            // the server is peeked at, TLS is turned on from the pool, and the server is checked and taken, together.
            // This is the last check before the dial, so the pool is read for TLS here
            serverLock.lock();
            try {
                cur = serverPool.peekNextServer();
                if (cur == null) {
                    break;
                }
                turnTlsOnFromPool(cur);
                rejection = rejectionReason(cur);
                skip = rejection == null ? skipReason(cur) : null;
                if (rejection != null || skip != null || !pass.contains(cur)) {
                    // b/c we only peeked, and the pool must have handed out a server it is told about
                    serverPool.nextServer();
                }
            }
            finally {
                serverLock.unlock();
            }
            if (rejection != null || skip != null) {
                failList.add(cur);
                if (!notDialed(cur, rejection, skip, notDialed, usableCount)) {
                    break;
                }
                continue; // before first is set: a server that is not dialed must not end the pass
            }
            usableCount++;
            if (!pass.add(cur)) {
                // a server tried in this pass came back: connect only goes through the pool once. The pass ends on any
                // server returning, not only on its first one, which may have left the pool by then
                break;
            }

            // let server pool resolve hostnames, then loop through resolved
            List<NatsUri> resolvedList;
            try {
                // an attempt that cannot have the SSL context it requires fails before the name is looked up; the
                // context it dials with is read at the dial, see tryToConnect
                tlsContextForAttempt();
                resolvedList = resolveHostBounded(cur);
            }
            catch (IOException e) {
                if (isClosed()) {
                    break; // closed while the lookup ran, or before it could start
                }
                // ADR-40, connection timeout: a lookup that fails, runs out of time or cannot be started is a failed
                // attempt of this server, reported and counted as one; the server joins the fail list below. Nothing
                // was dialed, so the attempt has no status events. So is an attempt of a connection that requires TLS
                // without the default context it asked for
                processException(e);
                connectFailure = e;
                resolvedList = Collections.emptyList();
            }
            // ADR-40, connection timeout: a name that resolves to several addresses is one attempt, and the
            // addresses share its budget, so every address gets the same deadline
            long attemptStart = NatsSystemClock.nanoTime();
            for (NatsUri resolved : resolvedList) {
                if (isClosed()) {
                    keepGoing = false;
                    break;
                }
                connectError.set(null); // new on each attempt
                connectFailure = null;

                timeTraceLogger.trace("setting status to connecting");
                updateStatus(Status.CONNECTING, resolved, cur);

                timeTraceLogger.trace("trying to connect to %s", cur.toRedactedString());
                tryToConnect(cur, resolved, attemptStart);

                if (isConnected()) {
                    serverPool.connectSucceeded(cur);
                    keepGoing = false;
                    break;
                }

                timeTraceLogger.trace("setting status to disconnected");
                updateStatus(Status.DISCONNECTED, resolved, cur);

                String err = connectError.get();

                if (this.isAuthenticationError(err)) {
                    this.serverAuthErrors.put(resolved, err);
                }
            }

            if (!isConnected() && !isClosed()) {
                failList.add(cur);
                serverPool.connectFailed(cur);
            }
        }

        if (!isConnected() && !isClosed()) {
            if (reconnectOnConnect) {
                timeTraceLogger.trace("trying to reconnect on connect");
                reconnectImpl(); // call the impl here otherwise the tryingToConnect guard will block the behavior
            }
            else {
                timeTraceLogger.trace("connection failed, closing to cleanup");
                close();

                String err = connectError.get();
                if (this.isAuthenticationError(err)) {
                    throw new AuthenticationException("Authentication error connecting to NATS server: " + err);
                }
                Throwable cause = connectFailure; // the last attempt's failure, or null when it ended without one
                connectFailure = null;
                throw new IOException("Unable to connect to NATS servers: " + redacted(failList), cause);
            }
        }
        else if (trace) {
            long end = NatsSystemClock.nanoTime();
            double seconds = ((double) (end - start)) / NANOS_PER_SECOND;
            timeTraceLogger.trace("connect complete in %.3f seconds", seconds);
        }
    }

    @Override
    public void forceReconnect() throws IOException, InterruptedException {
        forceReconnect(ForceReconnectOptions.DEFAULT_INSTANCE);
    }

    @Override
    public void forceReconnect(@Nullable ForceReconnectOptions options) throws IOException, InterruptedException {
        CompletableFuture<Void> run = forceReconnectRun(options);
        if (Thread.currentThread() == runThread) {
            return; // called from the run itself, as from a server pool, which waiting on the run would deadlock
        }
        try {
            run.get(); // an interrupt ends this wait and not the run
        }
        catch (ExecutionException e) {
            Throwable cause = e.getCause();
            throw cause instanceof IOException ? (IOException) cause : new IOException(cause);
        }
    }

    @Override
    @NonNull
    public CompletableFuture<Void> forceReconnectAsync() {
        return forceReconnectAsync(ForceReconnectOptions.DEFAULT_INSTANCE);
    }

    @Override
    @NonNull
    public CompletableFuture<Void> forceReconnectAsync(@Nullable ForceReconnectOptions options) {
        // the caller gets a future of its own: completing or cancelling it leaves the run's future, and the run, as
        // they are
        CompletableFuture<Void> run = forceReconnectRun(options);
        CompletableFuture<Void> copy = new CompletableFuture<>();
        run.whenComplete((v, t) -> {
            if (t == null) {
                copy.complete(null);
            }
            else {
                copy.completeExceptionally(t);
            }
        });
        return copy;
    }

    // The future of the run a forceReconnect call waits on: the run under way, whose wait between rounds the call cuts
    // short, or a forced reconnect started on the executor. A closed or closing connection gives a future failed
    // already
    private CompletableFuture<Void> forceReconnectRun(@Nullable ForceReconnectOptions options) {
        ForceReconnectOptions frOpts = options == null ? ForceReconnectOptions.DEFAULT_INSTANCE : options;
        CompletableFuture<Void> run;
        runLock.lock();
        try {
            if (isClosing() || isClosed()) {
                CompletableFuture<Void> closed = new CompletableFuture<>();
                closed.completeExceptionally(new IOException("The connection is closed."));
                return closed;
            }
            run = runFuture;
            if (run != null) {
                reconnectWaiter.complete(Boolean.TRUE);
                return run;
            }
            run = claimRun(); // free, since runFuture is null: tryingToConnect is not held
        }
        finally {
            runLock.unlock();
        }

        final CompletableFuture<Void> started = run;
        try {
            executor.submit(() -> {
                try {
                    runClaimed(started, () -> forceReconnectImpl(frOpts));
                }
                catch (InterruptedException e) {
                    // the executor is shutting down: the future has the outcome
                    processException(e);
                    Thread.currentThread().interrupt();
                }
            });
        }
        catch (RuntimeException e) {
            // rejected by the executor, or the executor is gone since the connection closed: the run never starts
            endRun(started, e);
        }
        catch (Error e) {
            endRun(started, e);
            throw e;
        }
        return started;
    }

    // A connect, a reconnect or a forced reconnect runs when it gets tryingToConnect from here, and its run has the
    // future this returns. Null when another run holds tryingToConnect. The new run's waits are not cut short yet
    private CompletableFuture<Void> claimRun() {
        runLock.lock();
        try {
            if (!tryingToConnect.compareAndSet(false, true)) {
                return null;
            }
            reconnectWaiter = new CompletableFuture<>();
            runFuture = new CompletableFuture<>();
            return runFuture;
        }
        finally {
            runLock.unlock();
        }
    }

    private interface RunBody<E extends Exception> {
        void run() throws E, InterruptedException;
    }

    // Runs a claimed run on this thread and ends it, however the body ends
    private <E extends Exception> void runClaimed(CompletableFuture<Void> run, RunBody<E> body)
        throws E, InterruptedException {
        runThread = Thread.currentThread();
        Throwable failure = null;
        try {
            body.run();
        }
        catch (Throwable t) {
            failure = t;
            throw t;
        }
        finally {
            endRun(run, failure);
        }
    }

    // Releases tryingToConnect and completes the run's future: normally when the run ended connected, with an
    // IOException otherwise. The outcome is read before the release, since the next run changes the status
    private void endRun(CompletableFuture<Void> run, Throwable failure) {
        IOException outcome = null;
        if (failure != null || !isConnected()) {
            String message = isClosed() ? "The connection is closed." : "The reconnect ended without a connection.";
            outcome = failure instanceof IOException ? (IOException) failure : new IOException(message, failure);
        }
        runLock.lock();
        try {
            runThread = null;
            runFuture = null;
            tryingToConnect.set(false);
        }
        finally {
            runLock.unlock();
        }
        if (outcome == null) {
            run.complete(null);
        }
        else {
            run.completeExceptionally(outcome);
        }
    }

    // Runs on the executor, holding tryingToConnect
    protected void forceReconnectImpl(@NonNull ForceReconnectOptions frOpts) throws InterruptedException {
        if (isClosing() || isClosed()) {
            return; // close() came between the call and this run: the run ends with the connection closed
        }
        if (frOpts.getFlushWait() != null) {
            try {
                flush(frOpts.getFlushWait());
            }
            catch (TimeoutException e) {
                // Ignored. Manual test demonstrates that if the connection is dropped
                // in the middle of the flush, the most likely reason for a TimeoutException,
                // the socket is closed.
            }
        }

        closeSocketLock.lock();
        try {
            updateStatus(Status.DISCONNECTED);

            // Stop the reader and writer BEFORE the port is closed below. stop(false) sets running=false
            // without shutdownInput, so when the close unblocks a socket-blocked read the reader treats
            // the resulting IOException as an expected shutdown rather than a communication issue that
            // would spawn another reconnect. Capture the stopped-futures so we can join them below.
            Future<Boolean> readerStopped = reader.isRunning() ? reader.stop(false) : null;
            Future<Boolean> writerStopped = writer.isRunning() ? writer.stop() : null;

            // Close and reset the current data port and future
            if (dataPortFuture != null) {
                dataPortFuture.cancel(true);
                dataPortFuture = null;
            }

            // close the data port as a task so as not to block reconnecting
            if (dataPort != null) {
                final DataPort dataPortToClose = dataPort;
                dataPort = null;
                executor.submit(() -> {
                    try {
                        if (frOpts.isForceClose()) {
                            dataPortToClose.forceClose();
                        }
                        else {
                            dataPortToClose.close();
                        }
                    }
                    catch (IOException ignore) {
                        // ignored since running as a task and nothing we can do.
                    }
                });
            }

            // Join the reader and writer with the full connection timeout, NOT a fixed 100ms. The port
            // close above is what actually unblocks a socket-blocked reader, and it runs asynchronously,
            // so a 100ms budget can expire before the reader thread has terminated. That matters because
            // stop(false) has already cleared running, so the downstream reconnect (tryToConnect) re-joins
            // the reader only when reader.isRunning() - now false - and will NOT wait for it. A reader
            // still alive at that point can later throw, see running flipped back true by the new reader's
            // start(), call handleCommunicationIssue on the now-healthy connection, and stomp the shared
            // running flag. Waiting the real budget here guarantees the old threads are dead before their
            // reader/writer instances are reused. In the common case the close lands in well under a
            // millisecond and these joins return immediately, so no latency is added to a normal failover.
            long timeoutNanos = options.getConnectionTimeout().toNanos();
            try {
                if (readerStopped != null) {
                    readerStopped.get(timeoutNanos, TimeUnit.NANOSECONDS);
                }
            }
            catch (Exception ex) {
                processException(ex);
            }
            try {
                if (writerStopped != null) {
                    writerStopped.get(timeoutNanos, TimeUnit.NANOSECONDS);
                }
            }
            catch (Exception ex) {
                processException(ex);
            }
        }
        finally {
            closeSocketLock.unlock();
        }

        reconnectImpl();
    }

    protected void reconnect() throws InterruptedException {
        CompletableFuture<Void> run = claimRun();
        if (run != null) {
            runClaimed(run, this::reconnectImpl);
        }
    }

    // Reconnect can only be called when the connection is disconnected
    protected void reconnectImpl() throws InterruptedException {
        if (isClosed()) {
            return;
        }

        // close(false, false), not close(): close() does nothing while the connection drains, and a connection that
        // cannot reconnect must close, which also ends the drain
        if (options.getMaxReconnect() == 0) {
            this.close(false, false);
            return;
        }

        writer.enterReconnectMode();

        if (!isConnected() && !isClosed() && !this.isClosing()) {
            reconnectImplConnect();
        }

        if (!isConnected()) {
            this.close(false, false);
            return;
        }

        this.subscribers.forEach((sid, sub) -> {
            if (sub.getDispatcher() == null && !sub.isDraining()) {
                sendSubscriptionMessage(sub.getSID(), sub.getSubject(), sub.getQueueName(), true);
            }
        });

        this.dispatchers.forEach((nuid, d) -> {
            if (!d.isDraining()) {
                d.resendSubscriptions();
            }
        });

        writer.enterWaitingForEndReconnectMode();

        processConnectionEvent(Events.RESUBSCRIBED, uriDetail(currentServer));
    }

    protected void reconnectImplConnect() throws InterruptedException {
        int totalRounds = 0;
        Set<NatsUri> round = new HashSet<>();   // the servers handed out in the current round over the pool
        // see connect: a server that is not dialed, mapped to the count of usable servers handed out when it was last
        // supplied
        Map<NatsUri, Long> notDialed = new HashMap<>();
        long usableCount = 0;
        int attempt = 0; // the calls of the reconnect-to-server handler, see ReconnectContext.getAttempt
        int picks = 0; // the servers the reconnect-to-server handler picked, see waitBeforePick
        boolean askHandler = true; // false right after a server the handler picked is not dialed
        while (true) {
            // the server the reconnect-to-server handler picks; null when there is none, and the pool hands one out
            ServerPick pick = askHandler ? pickServer(++attempt) : null;
            askHandler = true;
            NatsUri cur;
            String rejection;
            String skip;
            // the server is taken and checked together, against the TLS in effect now, so that a server that is not
            // dialed does not join the round or start a wait. The pool is read for TLS after any wait, below
            serverLock.lock();
            try {
                cur = pick == null ? serverPool.nextServer() : pick.server;
                if (cur == null) {
                    return;
                }
                rejection = rejectionReason(cur);
                skip = rejection == null ? skipReason(cur) : null;
            }
            finally {
                serverLock.unlock();
            }
            if (rejection != null || skip != null) {
                if (pick != null) {
                    // reported each time it is picked, and the client chooses the next server, so that a handler that
                    // keeps picking it does not hold the reconnect up
                    reportNotDialed(cur, rejection, skip);
                    askHandler = false;
                }
                else if (!notDialed(cur, rejection, skip, notDialed, usableCount)) {
                    return;
                }
                continue; // before first is set and before the delay: a server that is not dialed is not an attempt
            }
            if (pick != null) {
                waitBeforePick(pick.delay, picks++);
                throwIfInterrupted();
            }
            else if (round.isEmpty()) {
                if (options.reconnectDelayBehavior() == Options.ReconnectDelayBehavior.BeforeAllRounds) {
                    invokeReconnectDelayHandler(0);
                    throwIfInterrupted();
                }
            }
            else if (round.contains(cur)) {
                // went around the pool an entire time: a server handed out in this round came back. The round ends on
                // any server returning, not only on its first one, so the wait between rounds holds when that server
                // left the pool through its attempt limit or an INFO that pruned it (ADR-40, reconnect process)
                round.clear();
                invokeReconnectDelayHandler(++totalRounds);
                throwIfInterrupted();
            }
            if (pick == null) {
                round.add(cur); // a pick takes no part in the rounds over the pool
            }

            // The last check before the dial, after any wait: the pool is read for TLS here, and the checks are made
            // again against the TLS now in use. A server the checks before the wait let through has
            // joined the round already, even when this read turns TLS on and makes it rejected or skipped; a change to
            // the pool's list after this read is seen at the next attempt. A server the handler picked is not looked
            // for in the pool again: it is dialed even when the pool no longer lists it
            serverLock.lock();
            try {
                turnTlsOnFromPool(cur);
                rejection = rejectionReason(cur);
                skip = rejection == null ? skipReason(cur) : null;
            }
            finally {
                serverLock.unlock();
            }
            if (rejection != null || skip != null) {
                if (pick != null) {
                    reportNotDialed(cur, rejection, skip); // see above
                    askHandler = false;
                }
                else if (!notDialed(cur, rejection, skip, notDialed, usableCount)) {
                    return;
                }
                continue;
            }
            usableCount++;

            // let server list provider resolve hostnames
            // then loop through resolved
            List<NatsUri> resolvedList;
            try {
                tlsContextForAttempt(); // see connectImpl
                resolvedList = resolveHostBounded(cur);
            }
            catch (IOException e) {
                if (isClosed()) {
                    return; // closed while the lookup ran, or before it could start
                }
                // a failed lookup is a failed attempt of this server, see connectImpl
                processException(e);
                connectFailure = e;
                resolvedList = Collections.emptyList();
            }
            long attemptStart = NatsSystemClock.nanoTime(); // one budget for all the addresses of the name, see connectImpl
            for (NatsUri resolved : resolvedList) {
                if (isClosed()) {
                    return;
                }
                connectError.set(null); // reset on each loop
                connectFailure = null;
                if (isDisconnectingOrClosed() || this.isClosing()) {
                    return;
                }
                updateStatus(Status.RECONNECTING, resolved, cur);

                timeTraceLogger.trace("reconnecting to server %s", cur.toRedactedString());
                tryToConnect(cur, resolved, attemptStart);

                if (isConnected()) {
                    serverPool.connectSucceeded(cur);
                    statistics.incrementReconnects();
                    return;
                }

                String err = connectError.get();
                if (this.isAuthenticationError(err)) {
                    // ADR-40, authorization violation: the client may stop reconnecting after repeated authorization
                    // errors, and the user must be able to switch that off. The second identical error from one server
                    // ends the reconnect, and the caller closes; with ignoreAuthErrorAbort the reconnect goes on. An
                    // error line before a TLS handshake fails the handshake without being parsed, so it never counts
                    if (!options.isIgnoreAuthErrorAbort() && err.equals(this.serverAuthErrors.get(resolved))) {
                        return; // double auth error
                    }
                    serverAuthErrors.put(resolved, err);
                }
            }

            if (!isConnected() && !isClosed()) {
                serverPool.connectFailed(cur);
            }
        }
    }

    protected long timeCheck(long endNanos, String message) throws TimeoutException {
        long remainingNanos = endNanos - NatsSystemClock.nanoTime();
        if (trace) {
            traceTimeCheck(message, remainingNanos);
        }
        if (remainingNanos < 0) {
            throw new TimeoutException("connection timed out");
        }
        return remainingNanos;
    }

    protected void traceTimeCheck(String message, long remainingNanos) {
        if (remainingNanos < 0) {
            if (remainingNanos > -1_000_000) { // less than -1 ms
                timeTraceLogger.trace(message + String.format(", %d (ns) beyond timeout", -remainingNanos));
            }
            else if (remainingNanos > -1_000_000_000) { // less than -1 second
                long ms = -remainingNanos / 1_000_000;
                timeTraceLogger.trace(message + String.format(", %d (ms) beyond timeout", ms));
            }
            else {
                double seconds = ((double) -remainingNanos) / 1_000_000_000.0;
                timeTraceLogger.trace(message + String.format(", %.3f (s) beyond timeout", seconds));
            }
        }
        else if (remainingNanos < 1_000_000) {
            timeTraceLogger.trace(message + String.format(", %d (ns) remaining", remainingNanos));
        }
        else if (remainingNanos < 1_000_000_000) {
            long ms = remainingNanos / 1_000_000;
            timeTraceLogger.trace(message + String.format(", %d (ms) remaining", ms));
        }
        else {
            double seconds = ((double) remainingNanos) / 1_000_000_000.0;
            timeTraceLogger.trace(message + String.format(", %.3f (s) remaining", seconds));
        }
    }

    // is called from reconnect and connect
    // will wait for any previous attempt to complete, using the reader.stop and
    // writer.stop
    // A server the connection will never attempt because it cannot be used with the TLS of the connection. A ws://
    // server is a plain websocket that is never upgraded to TLS, so once the connection uses TLS it would be reached
    // without it. An opentls:// url does not create the trust-all context, since a url that arrives at runtime must
    // not turn certificate verification off: without a context it cannot be dialed, and with one it is dialed with
    // it. Both connect loops ask this when the pool hands a server out, before anything is sent to it, a reconnect
    // again after any wait, and tryToConnect at the dial. The bootstrap list cannot hold such a server, since the
    // options are built with a context or without a ws:// server, and a connect_urls entry never brings a scheme of
    // its own (handleInfo), so one comes from a custom ServerPool, or was handed out before setServers turned TLS on.
    protected String rejectionReason(NatsUri nuri) {
        String scheme = nuri.getScheme();
        if (WEBSOCKET_PROTOCOL.equals(scheme) && isTlsOn()) {
            return options.isTLSRequired()
                ? "the options require TLS and a ws:// server is never upgraded to TLS"
                : "a tls:// or wss:// url from the server pool turned TLS on, and a ws:// server is never upgraded to TLS";
        }
        if (OPENTLS_PROTOCOL.equals(scheme) && tlsContext == null) {
            return "the connection has no SSL context, and an opentls:// url from the server pool does not create the trust-all one, since a url that arrives at runtime must not turn certificate verification off; set opentls() in the options, or provide an SSLContext";
        }
        return null;
    }

    // The pool has already handed the server out. Tell it so it stops supplying the server, and report it.
    protected void rejectServer(NatsUri nuri, String reason) {
        serverPool.serverRejected(nuri);
        makeCallback(() -> options.getErrorListener().serverRejected(this, nuri.toRedactedString(), reason));
    }

    // A server the pool hands out that is not dialed while the connection uses TLS, though it is not rejected: it was
    // learned from an INFO that arrived without TLS, and the name its certificate would be verified against came
    // without TLS as well. Whoever could change that INFO could name a server of their own, pass verification under
    // that name and be sent the credentials. A host name is that name itself. An ip address is verified against the
    // name it inherited from the server that reported it, trusted unless that name was learned without TLS too, and
    // one with no name to inherit is skipped as a discovered one is under TLS (handleInfo). A server whose host is the
    // host of a server in the options is not skipped: that name is the user's. With the name check off no name is
    // verified, which lifts the skip; tlsServerName names every server and tlsVerifyDiscoveredByIp verifies an ip
    // address against itself, so they lift it too, though both give the options a context, and with TLS from the
    // first attempt nothing is learned without TLS. The server stays in the pool: an INFO that arrives over TLS and
    // names it makes it usable, see recordDiscovered
    protected String skipReason(NatsUri nuri) {
        if (learnedWithoutTls.isEmpty() || !isTlsOn() || !options.isTlsVerifyHostname()
            || options.getTlsServerName() != null) {
            return null;
        }
        String host = nuri.getHost().toLowerCase();
        if (configuredHosts.contains(host) || !learnedWithoutTls.contains(host, nuri.getPort())) {
            return null;
        }
        if (nuri.hostIsIpAddress()) {
            if (options.isTlsVerifyDiscoveredByIp()) {
                return null;
            }
            String name = nuri.tlsHostToInherit();
            if (name != null && !isNameLearnedWithoutTls(name)) {
                return null;
            }
        }
        return LEARNED_WITHOUT_TLS;
    }

    // whether a name is the host of a server learned without TLS; the hosts of the servers in the options never are
    private boolean isNameLearnedWithoutTls(String name) {
        String host = name.toLowerCase();
        return !configuredHosts.contains(host) && learnedWithoutTls.hasHost(host);
    }

    // A server the pool handed out that is not dialed: rejected or skipped, one reason or the other. It is reported the
    // first time in this connect or reconnect. Returns false when the pool supplies it again with nothing usable
    // handed out since: the pool has nothing else to offer
    private boolean notDialed(NatsUri nuri, @Nullable String rejection, @Nullable String skip,
                              Map<NatsUri, Long> notDialed, long usableCount) {
        Long usableAtLast = notDialed.put(nuri, usableCount);
        if (usableAtLast == null) {
            reportNotDialed(nuri, rejection, skip);
            return true;
        }
        return usableAtLast != usableCount;
    }

    // Reports a server that is not dialed: one rejected, which the pool is told to drop, or one skipped
    private void reportNotDialed(NatsUri nuri, @Nullable String rejection, @Nullable String skip) {
        if (rejection != null) {
            rejectServer(nuri, rejection);
        }
        else if (skip != null) {
            String hostPort = nuri.getUri().getHost() + ":" + nuri.getPort();
            makeCallback(() -> options.getErrorListener().discoveredServerSkipped(this, hostPort, skip));
        }
    }

    // What the reconnect-to-server handler is given for one call
    private static final class HandlerContext implements ReconnectContext {
        private final Connection connection;
        private final int attempt;
        private final List<PoolServer> servers;
        private final ServerInfo serverInfo;

        HandlerContext(Connection connection, int attempt, List<PoolServer> servers, ServerInfo serverInfo) {
            this.connection = connection;
            this.attempt = attempt;
            this.servers = servers;
            this.serverInfo = serverInfo;
        }

        @Override
        public @NonNull Connection getConnection() {
            return connection;
        }

        @Override
        public int getAttempt() {
            return attempt;
        }

        @Override
        public @NonNull List<@NonNull PoolServer> getServers() {
            return servers;
        }

        @Override
        public @NonNull ServerInfo getServerInfo() {
            return serverInfo;
        }
    }

    // A server the reconnect-to-server handler picked, as the pool holds it, and the wait it asked for
    private static final class ServerPick {
        final NatsUri server;
        final Duration delay; // null: the client's own wait, see waitBeforePick

        ServerPick(NatsUri server, @Nullable Duration delay) {
            this.server = server;
            this.delay = delay;
        }
    }

    // Asks the reconnect-to-server handler for the server of the next attempt. Null when there is no handler, when the
    // connection is closing or closed, when the pool has no server left, which ends the reconnect as it does without a
    // handler, and when the client chooses: the handler returned null, threw an exception, or picked a server not in
    // the pool, the last two reported. An Error is not caught, as from a ReconnectDelayHandler. The pick is matched to
    // the pool by url, and the pool's own server is dialed, with the name and the user info it inherited
    private @Nullable ServerPick pickServer(int attempt) {
        ReconnectToServerHandler handler = options.getReconnectToServerHandler();
        if (handler == null || isClosing() || isClosed()) {
            return null; // closed during the attempt before: the loop ends without asking the handler again
        }
        NatsServerPool pool = (NatsServerPool) serverPool; // the options refuse a handler with any other pool
        List<PoolServer> servers = pool.poolServers();
        if (servers.isEmpty()) {
            return null;
        }
        try {
            ServerSelection selection =
                handler.selectServer(new HandlerContext(this, attempt, servers, serverInfo.get()));
            if (selection == null) {
                return null;
            }
            // a PoolServer the application made is application code too, so its url is read here
            String url = selection.getServer().getUrl();
            NatsUri server = pool.findServer(url);
            if (server == null) {
                processException(new IllegalArgumentException("The server the reconnect-to-server handler picked is"
                    + " not in the pool: " + NatsUri.redactUrl(url) + ". The client chooses the server instead."));
                return null;
            }
            return new ServerPick(server, selection.getDelay());
        }
        catch (Exception e) {
            processException(e);
            return null;
        }
    }

    // The wait before a server the reconnect-to-server handler picked: the delay the handler gave, or without one the
    // client's own, counted in picks as the wait between rounds is counted in rounds. There is none before the first
    // pick unless the delay behavior asks for one, and before each later pick the client waits what
    // invokeReconnectDelayHandler gives for the count of picks before it
    private void waitBeforePick(@Nullable Duration delay, int picksBefore) {
        if (delay != null) {
            waitToReconnect(waitNanos(delay));
        }
        else if (picksBefore > 0 || options.reconnectDelayBehavior() == Options.ReconnectDelayBehavior.BeforeAllRounds) {
            invokeReconnectDelayHandler(picksBefore);
        }
    }

    // Whether the connection uses TLS: with the context of the options, or since a url from the pool turned it on
    boolean isTlsOn() {
        return tlsContext != null || tlsRequired;
    }

    // Turns TLS on when the url of the server about to be dialed is tls:// or wss://, or when the pool's list holds
    // such a url. Called under serverLock at the last check before the dial: in a connect when the pool hands the
    // server out, in a reconnect after any wait. The list is read only while TLS is off, and only to
    // turn TLS on, never off. Once TLS is on, by the options or by a url, the list is not read at all, so a connection
    // whose options have a context never calls it. TLS turns on before the server's name is looked up, so a lookup
    // that stalls cannot leave the next attempt to go out without TLS
    void turnTlsOnFromPool(NatsUri cur) {
        if (isTlsOn()) {
            return;
        }
        boolean on = asksForTls(cur.getScheme());
        // the list was only informational before it could turn TLS on, so a pool whose list fails, is null or holds
        // null must not stop the connect or the reconnect: it turns nothing on
        try {
            List<String> list = serverPool.getServerList();
            if (list != null) {
                for (String listedUrl : list) {
                    if (listedUrl != null) {
                        int colon = listedUrl.indexOf("://");
                        on |= colon != -1 && asksForTls(listedUrl.substring(0, colon).toLowerCase());
                    }
                }
            }
        }
        catch (RuntimeException e) {
            // turns nothing on
        }
        if (on) {
            turnTlsOn();
        }
    }

    // Turns TLS on for good, with the default context, when the connection does not use TLS yet: for a url of the
    // pool, see turnTlsOnFromPool, or of the list setServers gives. Called under serverLock
    private void turnTlsOn() {
        if (isTlsOn()) {
            return;
        }
        tlsRequired = true;
        timeTraceLogger.trace("a tls:// or wss:// url turned TLS on");
        try {
            tlsContext = defaultSslContext();
        }
        catch (NoSuchAlgorithmException e) {
            // TLS stays required: the attempt fails when the server is dialed, see tlsContextForAttempt
        }
    }

    private static boolean asksForTls(String scheme) {
        return TLS_PROTOCOL.equals(scheme) || SECURE_WEBSOCKET_PROTOCOL.equals(scheme);
    }

    // The context TLS turns on with when the options have none: the JVM's default, which verifies certificates
    protected SSLContext defaultSslContext() throws NoSuchAlgorithmException {
        return SSLContext.getDefault();
    }

    // The SSL context of an attempt, read when the server is dialed: null when the connection does not use TLS. When
    // it requires TLS and the default context cannot be had, the attempt fails as a failed lookup does, and no attempt
    // goes out without TLS
    private SSLContext tlsContextForAttempt() throws IOException {
        SSLContext context = tlsContext; // the context first: it is set after tlsRequired
        if (context != null || !tlsRequired) {
            return context;
        }
        serverLock.lock();
        try {
            if (tlsContext == null) {
                tlsContext = defaultSslContext();
            }
            return tlsContext;
        }
        catch (NoSuchAlgorithmException e) {
            throw new IOException(
                "A tls:// or wss:// url from the server pool turned TLS on, and the default SSL context cannot be had", e);
        }
        finally {
            serverLock.unlock();
        }
    }

    // The SSL context of the attempt in progress, or of the attempt that made the connection in use: null when it does
    // not use TLS. SocketDataPort upgrades with it
    SSLContext getAttemptTlsContext() {
        return attemptTlsContext;
    }

    // Remembers the servers of the connect_urls of an INFO by the transport that INFO came on, in the record of the
    // pool: one that arrived without TLS adds them to the servers learned without TLS, unless a connection of the pool
    // learned them over TLS, and one that arrived over TLS takes them out for good. Each entry is host:port as
    // NatsUri.discoveredHostPort gives it. See LearnedWithoutTls and skipReason
    void recordDiscovered(List<String> hostPorts, boolean overTls) {
        for (String hostPort : hostPorts) {
            int colon = hostPort.lastIndexOf(':');
            String host = hostPort.substring(0, colon).toLowerCase();
            int port = Integer.parseInt(hostPort.substring(colon + 1));
            if (overTls) {
                learnedWithoutTls.reportedOverTls(host, port);
            }
            else {
                learnedWithoutTls.reportedWithoutTls(host, port);
            }
        }
    }

    protected void tryToConnect(NatsUri cur, NatsUri resolved, long now) {
        clearCurrentServer();
        connectingServer = cur; // the origin of discovered servers in the initial INFO, before currentServer is set

        try {
            Duration connectTimeout = options.getConnectionTimeout();
            boolean trace = options.isTraceConnection();
            long end = now + connectTimeout.toNanos();
            timeCheck(end, "starting connection attempt");

            statusLock.lock();
            try {
                if (this.connecting) {
                    return;
                }
                this.connecting = true;
                statusChanged.signalAll();
            }
            finally {
                statusLock.unlock();
            }

            // Create a new future for the DataPort, the reader/writer will use this
            // to wait for the connect/failure.
            this.dataPortFuture = new CompletableFuture<>();

            // Make sure the reader and writer are stopped
            long timeoutNanos = timeCheck(end, "waiting for reader");
            if (reader.isRunning()) {
                this.reader.stop().get(timeoutNanos, TimeUnit.NANOSECONDS);
            }
            timeoutNanos = timeCheck(end, "waiting for writer");
            if (writer.isRunning()) {
                this.writer.stop().get(timeoutNanos, TimeUnit.NANOSECONDS);
            }

            timeCheck(end, "cleaning pong queue");
            cleanUpPongQueue();

            timeoutNanos = timeCheck(end, "connecting data port");
            // TLS is read here, when the server is dialed, since setServers can turn it on after the server was handed
            // out: from then on nothing is dialed in plaintext, and a ws:// server, never upgraded, fails its attempt
            SSLContext tls = tlsContextForAttempt();
            String rejection = rejectionReason(cur);
            if (rejection != null) {
                throw new IOException("The server " + cur.toRedactedString() + " is not dialed: " + rejection);
            }
            // the reader and writer of the connection before have stopped: an INFO handled from here on came on the
            // transport of this attempt
            attemptTlsContext = tls;
            DataPort newDataPort = this.options.buildDataPort();
            if (tls != null && options.getSslContext() == null && !(newDataPort instanceof SocketDataPort)) {
                // Only a SocketDataPort is given the context that a url from the pool turned TLS on with. Another port
                // finds no context in the options and could return from upgradeToSecure without securing anything,
                // after which CONNECT would go out in plaintext. The attempt fails before anything is dialed
                throw new IOException("A tls:// or wss:// url from the server pool turned TLS on for this connection,"
                    + " but its data port, " + newDataPort.getClass().getName() + ", is not a SocketDataPort and"
                    + " cannot be given the SSL context; set an SSLContext in the options");
            }
            // ADR-40, connection timeout: the data port's connect, which covers the TCP connect, a wss TLS handshake,
            // the WebSocket upgrade and the name resolution of the non-resolving modes, runs on the executor under
            // the attempt's remaining time. At the deadline the attempt fails and the port is force-closed, which
            // also unblocks a handshake or upgrade that hangs. close() force-closes the port of an attempt in progress
            attemptDataPort = newDataPort;
            long portTimeoutNanos = timeoutNanos;
            Future<?> portConnect = executor.submit(() -> {
                newDataPort.connect(this, resolved, cur, portTimeoutNanos);
                return null;
            });
            try {
                portConnect.get(timeoutNanos, TimeUnit.NANOSECONDS);
            }
            catch (TimeoutException e) {
                portConnect.cancel(true);
                forceCloseQuietly(newDataPort);
                throw new TimeoutException("connection timed out");
            }
            catch (ExecutionException e) {
                forceCloseQuietly(newDataPort);
                throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
            }

            // Notify any threads waiting on the sockets
            this.dataPort = newDataPort;
            this.dataPortFuture.complete(this.dataPort);

            // Wait for the INFO message manually.
            // All other traffic will use the reader and writer
            // TLS First, don't read info until after upgrade
            // ---
            // Also this task does not have any exception catching
            // Since it is submitted as an async task, the future
            // will be aware of any exception thrown, and the future.get()
            // will throw an ExecutionException which is handled futher down
            // ---
            // TLS after INFO: the INFO is read in plaintext and the TLS upgrade follows.
            // ADR-40 limits what that INFO may do, see readInitialInfo and handleInfo.
            boolean tlsAfterInfo = tls != null && !options.isTlsFirst() && !resolved.isWebsocket();
            Callable<Object> connectTask = () -> {
                if (!options.isTlsFirst()) {
                    readInitialInfo(tlsAfterInfo);
                    checkVersionRequirements();
                }
                long start = NatsSystemClock.nanoTime();
                upgradeToSecureIfNeeded(resolved);
                if (trace && tls != null) {
                    // If the time appears too long, it might be related to
                    // https://github.com/nats-io/nats.java#linux-platform-note
                    timeTraceLogger.trace("TLS upgrade took: %.3f (s)",
                        ((double) (NatsSystemClock.nanoTime() - start)) / NANOS_PER_SECOND);
                }
                if (options.isTlsFirst()) {
                    readInitialInfo(false);
                    checkVersionRequirements();
                }
                return null;
            };

            timeoutNanos = timeCheck(end, "reading info, version and upgrading to secure if necessary");
            Future<Object> future = connectExecutor.submit(connectTask);
            try {
                future.get(timeoutNanos, TimeUnit.NANOSECONDS);
            }
            finally {
                future.cancel(true);
            }

            // start the reader and writer after we secured the connection, if necessary
            timeCheck(end, "starting reader");
            this.reader.preload(infoTrailingBytes); // bytes read past the INFO line, if any, are parsed first
            infoTrailingBytes = null;
            this.reader.start(this.dataPortFuture);
            timeCheck(end, "starting writer");
            this.writer.start(this.dataPortFuture);

            // ADR-40, TLS: a failure another thread recorded during the upgrade or the INFO ends the attempt before
            // CONNECT, and with it any credential, is written
            throwIfAttemptFailed();
            timeCheck(end, "sending connect message");
            this.sendConnect(resolved);

            timeoutNanos = timeCheck(end, "sending initial ping");
            // ADR-40, sources of discovered servers: on TLS after INFO the discovered servers come from the INFOs
            // received inside TLS. nats-server 2.12 and later answer the first PING with PONG followed by such an
            // INFO, so wait for it before reporting connected, on a timer of its own. Before 2.12 that INFO comes
            // only when the cluster changes, so there is nothing to wait for.
            boolean waitForInfoAfterPong = tlsAfterInfo && !options.isIgnoreDiscoveredServers()
                && getServerInfo().isSameOrNewerThanVersion("2.12.0");
            CompletableFuture<Void> waitingFor = waitForInfoAfterPong ? new CompletableFuture<>() : null;
            this.infoAfterPong = waitingFor;
            Future<Boolean> pongFuture = sendPing();

            // a failure that landed before the PING was queued, such as the server closing after a -ERR, ends the
            // attempt now; one that lands later answers the PING through handleCommunicationIssue
            throwIfAttemptFailed();

            if (pongFuture != null) {
                pongFuture.get(timeoutNanos, TimeUnit.NANOSECONDS);
            }

            if (waitingFor != null) {
                long waitStart = NatsSystemClock.nanoTime();
                try {
                    waitingFor.get(options.getConnectionTimeout().toNanos(), TimeUnit.NANOSECONDS);
                }
                catch (TimeoutException e) {
                    // report connected without it; the INFO is applied when it arrives
                }
                finally {
                    this.infoAfterPong = null;
                    end += NatsSystemClock.nanoTime() - waitStart; // the wait does not count against the attempt
                }
            }

            if (pingTask == null) {
                timeCheck(end, "starting ping and cleanup timers");
                long pingMillis = this.options.getPingInterval().toMillis();

                if (pingMillis > 0) {
                    pingTask = new ScheduledTask(scheduledExecutor, pingMillis, () -> {
                        if (isConnected() && !isClosing()) {
                            try {
                                softPing(); // The timer always uses the standard queue
                            }
                            catch (Exception e) {
                                // it's running in a thread, there is no point throwing here
                            }
                        }
                    });
                }

                long cleanMillis = this.options.getRequestCleanupInterval().toMillis();

                if (cleanMillis > 0) {
                    cleanupTask = new ScheduledTask(scheduledExecutor, cleanMillis, () -> cleanResponses(false));
                }
            }

            // Set connected status
            timeCheck(end, "updating status to connected");
            statusLock.lock();
            try {
                this.connecting = false;

                if (this.exceptionDuringConnectChange != null) {
                    throw this.exceptionDuringConnectChange;
                }

                this.currentServer = cur;
                this.serverAuthErrors.clear(); // reset on successful connection
                updateStatus(Status.CONNECTED); // will signal status change, we also signal in finally
            }
            finally {
                statusLock.unlock();
            }
            timeTraceLogger.trace("status updated");
        }
        catch (Exception exp) {
            processException(exp);
            // the connect task's own failure, unwrapped from the ExecutionException of its future, is the cause of the
            // exception a failed connect throws. When the server sent an error during the attempt, that error is the
            // failure and the read error that followed it is the cause (ADR-40, malformed input: a -ERR after which
            // the server closed the connection fails the attempt with the server's error)
            Throwable failure = exp instanceof ExecutionException && exp.getCause() != null ? exp.getCause() : exp;
            String serverError = connectError.get();
            connectFailure = serverError == null ? failure
                : new IOException("The server ended the attempt with an error: " + Encoding.quote(serverError), failure);
            try {
                // allow force reconnect since this is pretty exceptional,
                // a connection failure while trying to connect
                this.closeSocket(false, true);
            }
            catch (InterruptedException e) {
                processException(e);
                Thread.currentThread().interrupt();
            }
        }
        finally {
            attemptDataPort = null;
            statusLock.lock();
            try {
                this.connecting = false;
                statusChanged.signalAll();
            }
            finally {
                statusLock.unlock();
            }
        }
    }

    // the failure another thread recorded for the attempt in progress, through handleCommunicationIssue, thrown so
    // that the attempt ends where it is checked
    private void throwIfAttemptFailed() throws Exception {
        statusLock.lock();
        try {
            if (this.exceptionDuringConnectChange != null) {
                throw this.exceptionDuringConnectChange;
            }
        }
        finally {
            statusLock.unlock();
        }
    }

    private static void forceCloseQuietly(DataPort port) {
        try {
            port.forceClose();
        }
        catch (IOException ignore) {
            // the port is being abandoned
        }
    }

    protected void clearCurrentServer() {
        if (currentServer != null) {
            lastServer = currentServer;
        }
        currentServer = null;
    }

    protected void checkVersionRequirements() throws IOException {
        Options opts = getOptions();
        ServerInfo info = getServerInfo();

        if (opts.isNoEcho() && info.getProtocolVersion() < 1) {
            throw new IOException("Server does not support no echo.");
        }
    }

    protected void upgradeToSecureIfNeeded(NatsUri nuri) throws IOException {
        // When already communicating over "https" websocket, do NOT try to upgrade to secure.
        if (!nuri.isWebsocket()) {
            if (options.isTlsFirst()) {
                dataPort.upgradeToSecure();
            }
            else {
                // server    | the attempt      | result
                // --------- | ---------------- | --------
                // required  | does not use TLS | mismatch
                // available | does not use TLS | ok
                // neither   | does not use TLS | ok
                // required  | uses TLS         | ok
                // available | uses TLS         | ok
                // neither   | uses TLS         | mismatch
                // The attempt uses TLS when the connection does: with the context of the options, or since a
                // tls:// or wss:// url from the server pool turned TLS on.
                // A mismatch fails the attempt like any other failure: it is reported, the next server is tried,
                // and the usual reconnect rules apply.
                ServerInfo serverInfo = getServerInfo();
                if (attemptTlsContext != null) {
                    if (!serverInfo.isTLSRequired() && !serverInfo.isTLSAvailable()) {
                        throw new IOException("SSL connection wanted by client.");
                    }
                    dataPort.upgradeToSecure();
                }
                else if (serverInfo.isTLSRequired()) {
                    throw new IOException("SSL required by server.");
                }
            }
        }
    }

    // Called from reader/writer thread
    protected void handleCommunicationIssue(Exception io) {
        boolean drainLoss = false;
        // If we are connecting or disconnecting, note exception and leave
        statusLock.lock();
        try {
            if (this.connecting || this.disconnecting || this.status == Status.CLOSED) {
                this.exceptionDuringConnectChange = io;
                CompletableFuture<Void> waitingFor = infoAfterPong;
                if (waitingFor != null) {
                    waitingFor.completeExceptionally(io); // the connection was lost during the wait, the attempt fails
                }
                if (this.connecting) {
                    // the attempt's PING is answered by this failure: the attempt ends now, with the failure, instead
                    // of waiting out its budget for a PONG that cannot come (ADR-40, a -ERR after which the server
                    // closed the connection fails the attempt with the server's error)
                    for (CompletableFuture<Boolean> pong : pongQueue) {
                        pong.completeExceptionally(io);
                    }
                }
                return;
            }

            // A connection lost during a drain is not reconnected, as in the other NATS clients. Publishing stops at
            // once, so a handler's publish throws instead of being queued on a dead connection; the socket is closed;
            // the connection stays open, DISCONNECTED, while the drain hands the messages its consumers already
            // received to the application, and then the drain closes it (see drain). Leaving the loss out, as this
            // method once did for a draining connection, kept the connection CONNECTED over a dead socket.
            if (isDraining()) {
                if (this.status != Status.CONNECTED) {
                    return; // lost already, or the reconnect of a drain called while reconnecting is in progress
                }
                drainLoss = true;
                this.lostDuringDrain = true;
                this.blockPublishForDrain.set(true);
                statusChanged.signalAll(); // the initial flush of the drain may be waiting for a connection
            }
        }
        finally {
            statusLock.unlock();
        }

        processException(io);
        if (currentServer != null) {
            serverPool.connectFailed(currentServer);
        }

        // Spawn a thread so we don't have timing issues with
        // waiting on read/write threads
        final boolean reconnect = !drainLoss;
        executor.submit(() -> {
            CompletableFuture<Void> run = claimRun();
            if (run != null) {
                try {
                    // any issue that brings us here is pretty serious
                    // so we are comfortable forcing the close
                    runClaimed(run, () -> this.closeSocket(reconnect, true));
                }
                catch (InterruptedException e) {
                    processException(e);
                    Thread.currentThread().interrupt();
                }
            }
        });
    }

    // Close socket is called when another connect attempt is possible
    // Close is called when the connection should shut down, period
    protected void closeSocket(boolean tryReconnectIfConnected, boolean forceClose) throws InterruptedException {
        // Ensure we close the socket exclusively within one thread.
        closeSocketLock.lock();
        try {
            boolean wasConnected;
            statusLock.lock();
            try {
                if (isDisconnectingOrClosed()) {
                    waitForDisconnectOrClose(this.options.getConnectionTimeout());
                    return;
                }
                this.disconnecting = true;
                this.exceptionDuringConnectChange = null;
                wasConnected = (this.status == Status.CONNECTED);

                // Update the status before tearing the socket down, not after. closeSocketImpl
                // clears the current server as its first act and can then block for as long as
                // the reader and writer stop timeouts allow, so updating afterwards leaves a
                // window where the connection reports CONNECTED with a null connected url.
                // This is also the order forceReconnectImpl already uses.
                updateStatus(Status.DISCONNECTED);

                statusChanged.signalAll();
            }
            finally {
                statusLock.unlock();
            }

            closeSocketImpl(forceClose);

            statusLock.lock();
            try {
                this.exceptionDuringConnectChange = null; // Ignore IOExceptions during closeSocketImpl()
                this.disconnecting = false;
                statusChanged.signalAll();
            }
            finally {
                statusLock.unlock();
            }

            if (isClosing()) { // isClosing() means we are in the close method or were asked to be
                close(false, false); // not close(), which does nothing while the connection drains
            }
            else if (wasConnected && tryReconnectIfConnected) {
                reconnectImpl(); // call the impl here otherwise the tryingToConnect guard will block the behavior
            }
        }
        finally {
            closeSocketLock.unlock();
        }
    }

    // Close socket is called when another connect attempt is possible
    // Close is called when the connection should shut down, period

    /**
     * {@inheritDoc}
     */
    @Override
    public void close() throws InterruptedException {
        this.close(true, false);
    }

    // This method was originally built assuming there might be multiple paths to this method,
    // but it turns out there isn't. Not refactoring the code though, hence the warning suppression
    @SuppressWarnings("SameParameterValue")
    protected void close(boolean checkDrainStatus, boolean forceClose) throws InterruptedException {
        statusLock.lock();
        try {
            if (checkDrainStatus && this.isDraining()) {
                waitForDisconnectOrClose(this.options.getConnectionTimeout());
                return;
            }

            this.closing = true;// We were asked to close, so do it
            if (isDisconnectingOrClosed()) {
                waitForDisconnectOrClose(this.options.getConnectionTimeout());
                return;
            }
            else {
                this.disconnecting = true;
                this.exceptionDuringConnectChange = null;
                statusChanged.signalAll();
            }
        }
        finally {
            statusLock.unlock();
        }

        // Stop the reconnect wait timer after we stop the writer/reader (only if we are
        // really closing, not on errors)
        if (this.reconnectWaiter != null) {
            this.reconnectWaiter.cancel(true);
        }

        closeSocketImpl(forceClose);

        this.dispatchers.forEach((nuid, d) -> d.stop(false));

        this.subscribers.forEach((sid, sub) -> sub.invalidate());

        this.dispatchers.clear();
        this.subscribers.clear();

        if (pingTask != null) {
            pingTask.shutdown();
            pingTask = null;
        }
        if (cleanupTask != null) {
            cleanupTask.shutdown();
            cleanupTask = null;
        }

        cleanResponses(true);

        cleanUpPongQueue();

        statusLock.lock();
        try {
            updateStatus(Status.CLOSED); // will signal, we also signal when we stop disconnecting

            /*
             * if (exceptionDuringConnectChange != null) {
             * processException(exceptionDuringConnectChange); exceptionDuringConnectChange
             * = null; }
             */
        }
        finally {
            statusLock.unlock();
        }

        // a run in progress ends with the connection closed, and its waiters are released now rather than when the run
        // gets to its end. The executor the client creates never queues a task, but an executor of the user's can hold
        // a forced reconnect that has not started, for as long as it likes, or drop it on shutdown: its future
        // completes here either way
        CompletableFuture<Void> run;
        runLock.lock();
        try {
            run = runFuture;
        }
        finally {
            runLock.unlock();
        }
        if (run != null) {
            run.completeExceptionally(new IOException("The connection is closed."));
        }

        callbackExecutor = null;
        executor = null;
        lookups.clear(); // a lookup still running removes nothing and nobody waits for it
        connectExecutor = null;
        readerExecutor = null;
        writerExecutor = null;
        scheduledExecutor = null;
        options.shutdownExecutors();

        statusLock.lock();
        try {
            this.disconnecting = false;
            statusChanged.signalAll();
        }
        finally {
            statusLock.unlock();
        }
    }

    // these *ExecutorIsClosed() are only used for tests
    protected boolean callbackExecutorIsClosed() { return callbackExecutor == null; }
    protected boolean executorIsClosed() { return executor == null; }
    protected boolean connectExecutorIsClosed() { return connectExecutor == null; }
    protected boolean readerExecutorIsClosed() { return readerExecutor == null; }
    protected boolean writerExecutorIsClosed() { return writerExecutor == null; }
    protected boolean scheduledExecutorIsClosed() { return scheduledExecutor == null; }

    // Should only be called from closeSocket or close
    protected void closeSocketImpl(boolean forceClose) {
        clearCurrentServer();

        // Signal both to stop.
        final Future<Boolean> readStop = this.reader.stop();
        final Future<Boolean> writeStop = this.writer.stop();

        // Now wait until they both stop before closing the socket.
        try {
            readStop.get(1, TimeUnit.SECONDS);
        }
        catch (Exception ex) {
            //
        }
        try {
            writeStop.get(1, TimeUnit.SECONDS);
        }
        catch (Exception ex) {
            //
        }

        // Close and reset the current data port and future
        if (dataPortFuture != null) {
            dataPortFuture.cancel(true);
            dataPortFuture = null;
        }

        // Close the current socket and cancel anyone waiting for it
        try {
            if (dataPort != null) {
                if (forceClose) {
                    dataPort.forceClose();
                }
                else {
                    dataPort.close();
                }
            }

        }
        catch (IOException ex) {
            processException(ex);
        }

        // an attempt in progress holds its own port until it completes; closing it ends the attempt
        DataPort attempt = attemptDataPort;
        if (attempt != null && attempt != dataPort) {
            forceCloseQuietly(attempt);
        }
        cleanUpPongQueue();

        try {
            this.reader.stop().get(10, TimeUnit.SECONDS);
        }
        catch (Exception ex) {
            processException(ex);
        }
        try {
            this.writer.stop().get(10, TimeUnit.SECONDS);
        }
        catch (Exception ex) {
            processException(ex);
        }
    }

    protected void cleanUpPongQueue() {
        Future<Boolean> b;
        while ((b = pongQueue.poll()) != null) {
            b.cancel(true);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void publish(@NonNull String subject, byte @Nullable [] body) {
        publishInternal(subject, null, null, body, false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void publish(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body) {
        publishInternal(subject, null, headers, body, false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void publish(@NonNull String subject, @Nullable String replyTo, byte @Nullable [] body) {
        publishInternal(subject, replyTo, null, body, false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void publish(@NonNull String subject, @Nullable String replyTo, @Nullable Headers headers, byte @Nullable [] body) {
        publishInternal(subject, replyTo, headers, body, false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void publish(@NonNull Message message) {
        Validator.validateNotNull(message, "Message");
        publishInternal(message.getSubject(), message.getReplyTo(), message.getHeaders(), message.getData(), false);
    }

    protected void publishInternal(@NonNull String subject, @Nullable String replyTo, @Nullable Headers headers, byte @Nullable [] data, boolean flushImmediatelyAfterPublish) {
        subject = subjectValidate(subject, true);
        replyTo = replyValidate(replyTo);
        NatsPublishableMessage npm = new NatsPublishableMessage(subject, replyTo, headers, data, flushImmediatelyAfterPublish);
        if (npm.hasHeaders && !serverInfo.get().isHeadersSupported()) {
            throw new IllegalArgumentException("Headers are not supported by the server, version: " + serverInfo.get().getVersion());
        }

        if (isClosed()) {
            throw new IllegalStateException("Connection is Closed");
        }
        else if (blockPublishForDrain.get()) {
            throw new IllegalStateException("Connection is Draining"); // Ok to publish while waiting on subs
        }

        if ((status == Status.RECONNECTING || status == Status.DISCONNECTED)
            && !this.writer.canQueueDuringReconnect(npm)) {
            throw new IllegalStateException(
                "Unable to queue any more messages during reconnect, max buffer is " + options.getReconnectBufferSize());
        }

        queueOutgoing(npm);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public Subscription subscribe(@NonNull String subject) {
        subjectValidate(subject, true);
        return createSubscription(subject, null, null, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public Subscription subscribe(@NonNull String subject, @NonNull String queueName) {
        subjectValidate(subject, true);
        Validator.validateQueueName(queueName, true);
        return createSubscription(subject, queueName, null, null);
    }

    protected void invalidate(NatsSubscription sub) {
        remove(sub);
        sub.invalidate();
    }

    protected void remove(NatsSubscription sub) {
        CharSequence sid = sub.getSID();
        subscribers.remove(sid);

        if (sub.getNatsDispatcher() != null) {
            sub.getNatsDispatcher().remove(sub);
        }
    }

    protected void unsubscribe(NatsSubscription sub, int after) {
        if (isClosed()) { // last chance, usually sub will catch this
            throw new IllegalStateException("Connection is Closed");
        }

        if (after <= 0) {
            this.invalidate(sub); // Will clean it up
        }
        else {
            sub.setUnsubLimit(after);

            if (sub.reachedUnsubLimit()) {
                sub.invalidate();
            }
        }

        if (!isConnected()) {
            return; // We will set up sub on reconnect or ignore
        }

        sendUnsub(sub, after);
    }

    protected void sendUnsub(@NonNull NatsSubscription sub, int after) {
        ByteArrayBuilder bab =
            new ByteArrayBuilder().append(UNSUB_SP_BYTES).append(sub.getSID());
        if (after > 0) {
            bab.append(SP).append(after);
        }
        queueOutgoing(new ProtocolMessage(bab, true));
    }

    // Assumes the null/empty checks were handled elsewhere
    @NonNull
    protected NatsSubscription createSubscription(@NonNull String subject,
                                        @Nullable String queueName,
                                        @Nullable NatsDispatcher dispatcher,
                                        @Nullable NatsSubscriptionFactory factory) {
        if (isClosed()) {
            throw new IllegalStateException("Connection is Closed");
        }
        else if (isDraining() && (dispatcher == null || dispatcher != this.inboxDispatcher.get())) {
            throw new IllegalStateException("Connection is Draining");
        }

        NatsSubscription sub;
        String sid = getNextSid();

        if (factory == null) {
            sub = new NatsSubscription(sid, subject, queueName, this, dispatcher);
        }
        else {
            sub = factory.createNatsSubscription(sid, subject, queueName, this, dispatcher);
        }
        subscribers.put(sid, sub);

        sendSubscriptionMessage(sid, subject, queueName, false);
        return sub;
    }

    protected String getNextSid() {
        return Long.toString(nextSid.getAndIncrement());
    }

    protected String reSubscribe(NatsSubscription sub, String subject, String queueName) {
        String sid = getNextSid();
        sendSubscriptionMessage(sid, subject, queueName, false);
        subscribers.put(sid, sub);
        return sid;
    }

    protected void sendSubscriptionMessage(String sid, String subject, String queueName, boolean treatAsInternal) {
        if (!isConnected()) {
            return; // We will set up sub on reconnect or ignore
        }

        ByteArrayBuilder bab = new ByteArrayBuilder(UTF_8).append(SUB_SP_BYTES).append(subject);
        if (queueName != null) {
            bab.append(SP).append(queueName);
        }
        bab.append(SP).append(sid);

        // setting this to filter on stop.
        // if it's an "internal" message, it won't be filtered
        // if it's a normal message, the subscription will already be registered
        // and therefore will be re-subscribed after a stop anyway
        ProtocolMessage subMsg = new ProtocolMessage(bab, true);
        if (treatAsInternal) {
            queueInternalOutgoing(subMsg);
        }
        else {
            queueOutgoing(subMsg);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public String createInbox() {
        return options.getInboxPrefix() + nuid.next();
    }

    protected int getRespInboxLength() {
        return options.getInboxPrefix().length() + 22 + 1; // 22 for nuid, 1 for .
    }

    protected String createResponseInbox(String inbox) {
        // Substring gets rid of the * [trailing]
        return inbox.substring(0, getRespInboxLength()) + nuid.next();
    }

    // If the inbox is long enough, pull out the end part, otherwise, just use the
    // full thing
    protected String getResponseToken(String responseInbox) {
        int len = getRespInboxLength();
        if (responseInbox.length() <= len) {
            return responseInbox;
        }
        return responseInbox.substring(len);
    }

    protected void cleanResponses(boolean closing) {
        ArrayList<String> toRemove = new ArrayList<>();
        boolean wasInterrupted = false;

        for (Map.Entry<String, NatsRequestCompletableFuture> entry : responsesAwaiting.entrySet()) {
            boolean remove = false;
            NatsRequestCompletableFuture future = entry.getValue();
            if (future.hasExceededTimeout()) {
                remove = true;
                future.cancelTimedOut();
            }
            else if (closing) {
                remove = true;
                future.cancelClosing();
            }
            else if (future.isDone()) {
                // done should have already been removed, not sure if
                // this even needs checking, but it won't hurt
                remove = true;
                try {
                    future.get();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    // We might have collected some entries already, but were interrupted.
                    // Break out so we finish as quick as possible,
                    // cleanResponses will be called again anyway
                    wasInterrupted = true;
                    break;
                }
                catch (Throwable ignore) {
                }
            }

            if (remove) {
                toRemove.add(entry.getKey());
                statistics.decrementOutstandingRequests();
            }
        }

        for (String key : toRemove) {
            responsesAwaiting.remove(key);
        }

        if (advancedTracking && !wasInterrupted) {
            toRemove.clear(); // we can reuse this but it needs to be cleared
            for (Map.Entry<String, NatsRequestCompletableFuture> entry : responsesRespondedTo.entrySet()) {
                NatsRequestCompletableFuture future = entry.getValue();
                if (future.hasExceededTimeout()) {
                    toRemove.add(entry.getKey());
                    future.cancelTimedOut();
                }
            }

            for (String token : toRemove) {
                responsesRespondedTo.remove(token);
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public Message request(@NonNull String subject, byte @Nullable [] body, @Nullable Duration timeout) throws InterruptedException {
        return requestInternal(subject, null, body, timeout, cancelAction, forceFlushOnRequest);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public Message request(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body, @Nullable Duration timeout) throws InterruptedException {
        return requestInternal(subject, headers, body, timeout, cancelAction, forceFlushOnRequest);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public Message request(@NonNull Message message, @Nullable Duration timeout) throws InterruptedException {
        Validator.validateNotNull(message, "Message");
        return requestInternal(message.getSubject(), message.getHeaders(), message.getData(), timeout, cancelAction, forceFlushOnRequest);
    }

    @Nullable
    protected Message requestInternal(@NonNull String subject,
                            @Nullable Headers headers,
                            byte @Nullable [] data,
                            @Nullable Duration timeout,
                            @NonNull CancelAction cancelAction,
                            boolean flushImmediatelyAfterPublish) throws InterruptedException
    {
        NatsRequestCompletableFuture incoming = requestFutureInternal(subject, headers, data, timeout, cancelAction, flushImmediatelyAfterPublish);

        long timeoutNanos = timeout == null ? getOptions().getConnectionTimeout().toNanos() : timeout.toNanos();

        if (options.advancedRequestBehavior()) {
            // getLastError() is connection-level and persists; capture it before the request and attribute
            // a server error to this failure only if it changed (a new -ERR arrived during the request).
            String lastErrorBefore = getLastError();
            Throwable cause;
            try {
                return incoming.get(timeoutNanos, TimeUnit.NANOSECONDS);
            }
            catch (TimeoutException | CancellationException e) {
                cause = e;
            }
            catch (ExecutionException e) {
                // unwrap: carry the underlying cause, not the ExecutionException wrapper, so it is consistent
                // with the TimeoutException/CancellationException caught directly above (see RequestFailureMessage.getCause)
                cause = e.getCause();
            }
            String lastErrorNow = getLastError();
            String serverError = lastErrorNow != null && !lastErrorNow.equals(lastErrorBefore) ? lastErrorNow : null;
            return new RequestFailureMessage(incoming, cause, getStatus(), serverError);
        }

        try {
            return incoming.get(timeoutNanos, TimeUnit.NANOSECONDS);
        }
        catch (TimeoutException | ExecutionException | CancellationException e) {
            return null;
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Message> request(@NonNull String subject, byte @Nullable [] body) {
        return requestFutureInternal(subject, null, body, null, cancelAction, forceFlushOnRequest);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Message> request(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body) {
        return requestFutureInternal(subject, headers, body, null, cancelAction, forceFlushOnRequest);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Message> requestWithTimeout(@NonNull String subject, byte @Nullable [] body, @Nullable Duration timeout) {
        return requestFutureInternal(subject, null, body, timeout, cancelAction, forceFlushOnRequest);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Message> requestWithTimeout(@NonNull String subject, @Nullable Headers headers, byte @Nullable [] body, Duration timeout) {
        return requestFutureInternal(subject, headers, body, timeout, cancelAction, forceFlushOnRequest);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Message> requestWithTimeout(@NonNull Message message, @Nullable Duration timeout) {
        Validator.validateNotNull(message, "Message");
        return requestFutureInternal(message.getSubject(), message.getHeaders(), message.getData(), timeout, cancelAction, forceFlushOnRequest);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Message> request(@NonNull Message message) {
        Validator.validateNotNull(message, "Message");
        return requestFutureInternal(message.getSubject(), message.getHeaders(), message.getData(), null, cancelAction, forceFlushOnRequest);
    }

    @NonNull
    protected NatsRequestCompletableFuture requestFutureInternal(@NonNull String subject,
                                                     @Nullable Headers headers,
                                                     byte @Nullable [] body,
                                                     @Nullable Duration futureTimeout,
                                                     @NonNull CancelAction cancelAction,
                                                     boolean flushImmediatelyAfterPublish) {
        subject = subjectValidate(subject, true);
        if (isClosed()) {
            throw new IllegalStateException("Connection is Closed");
        }
        else if (isDraining()) {
            throw new IllegalStateException("Connection is Draining");
        }

        if (inboxDispatcher.get() == null) {
            inboxDispatcherLock.lock();
            try {
                if (inboxDispatcher.get() == null) {
                    NatsDispatcher d = dispatcherFactory.createDispatcher(this, this::deliverReply);

                    // Ensure the dispatcher is started before publishing messages
                    String id = this.nuid.next();
                    this.dispatchers.put(id, d);
                    d.start(id);
                    d.subscribe(this.mainInbox);
                    inboxDispatcher.set(d);
                }
            }
            finally {
                inboxDispatcherLock.unlock();
            }
        }

        boolean oldStyle = options.isOldRequestStyle();
        String responseInbox = oldStyle ? createInbox() : createResponseInbox(this.mainInbox);
        String responseToken = getResponseToken(responseInbox);
        NatsRequestCompletableFuture future =
            new NatsRequestCompletableFuture(cancelAction,
                futureTimeout == null ? options.getRequestCleanupInterval() : futureTimeout, options.useTimeoutException());

        if (!oldStyle) {
            responsesAwaiting.put(responseToken, future);
        }
        statistics.incrementOutstandingRequests();

        if (oldStyle) {
            NatsDispatcher dispatcher = this.inboxDispatcher.get();
            NatsSubscription sub = dispatcher.subscribeReturningSubscription(responseInbox);
            dispatcher.unsubscribe(responseInbox, 1);
            // Unsubscribe when future is cancelled:
            future.whenComplete((msg, exception) -> {
                if (exception instanceof CancellationException) {
                    dispatcher.unsubscribe(responseInbox);
                }
            });
            responsesAwaiting.put(sub.getSID(), future);
        }

        publishInternal(subject, responseInbox, headers, body, flushImmediatelyAfterPublish);
        statistics.incrementRequestsSent();

        return future;
    }

    protected void deliverReply(Message msg) {
        boolean oldStyle = options.isOldRequestStyle();
        String subject = msg.getSubject();
        String token = getResponseToken(subject);
        String key = oldStyle ? msg.getSID() : token;
        NatsRequestCompletableFuture f = responsesAwaiting.remove(key);
        if (f != null) {
            if (advancedTracking) {
                responsesRespondedTo.put(key, f);
            }
            statistics.decrementOutstandingRequests();
            if (msg.isStatusMessage() && msg.getStatus().getCode() == 503) {
                switch (f.getCancelAction()) {
                    case COMPLETE:
                        f.complete(msg);
                        break;
                    case REPORT:
                        f.completeExceptionally(new JetStreamStatusException(msg.getStatus()));
                        break;
                    case CANCEL:
                    default:
                        f.cancel(true);
                }
            }
            else {
                f.complete(msg);
            }
            statistics.incrementRepliesReceived();
        }
        else if (!oldStyle && !subject.startsWith(mainInbox)) {
            if (advancedTracking) {
                if (responsesRespondedTo.get(key) != null) {
                    statistics.incrementDuplicateRepliesReceived();
                }
                else {
                    statistics.incrementOrphanRepliesReceived();
                }
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    @NonNull
    public Dispatcher createDispatcher() {
        return createDispatcher(null);
    }

    /**
     * {@inheritDoc}
     */
    @NonNull
    public Dispatcher createDispatcher(@Nullable MessageHandler handler) {
        if (isClosed()) {
            throw new IllegalStateException("Connection is Closed");
        }
        else if (isDraining()) {
            throw new IllegalStateException("Connection is Draining");
        }

        NatsDispatcher dispatcher = dispatcherFactory.createDispatcher(this, handler);
        String id = this.nuid.next();
        this.dispatchers.put(id, dispatcher);
        dispatcher.start(id);
        return dispatcher;
    }

    /**
     * {@inheritDoc}
     */
    public void closeDispatcher(@NonNull Dispatcher d) {
        if (isClosed()) {
            throw new IllegalStateException("Connection is Closed");
        }
        else if (!(d instanceof NatsDispatcher)) {
            throw new IllegalArgumentException("Connection can only manage its own dispatchers");
        }

        NatsDispatcher nd = (NatsDispatcher) d;

        if (nd.isDraining()) {
            return; // No op while draining
        }

        if (!this.dispatchers.containsKey(nd.getId())) {
            throw new IllegalArgumentException("Dispatcher is already closed.");
        }

        cleanupDispatcher(nd);
    }

    protected void cleanupDispatcher(NatsDispatcher nd) {
        nd.stop(true);
        this.dispatchers.remove(nd.getId());
    }

    protected Map<String, Dispatcher> getDispatchers() {
        return Collections.unmodifiableMap(dispatchers);
    }

    /**
     * {@inheritDoc}
     */
    public void addConnectionListener(@NonNull ConnectionListener connectionListener) {
        connectionListeners.add(connectionListener);
    }

    /**
     * {@inheritDoc}
     */
    public void removeConnectionListener(@NonNull ConnectionListener connectionListener) {
        connectionListeners.remove(connectionListener);
    }

    /**
     * {@inheritDoc}
     */
    public void flush(@Nullable Duration timeout) throws TimeoutException, InterruptedException {
        Instant start = Instant.now();
        waitForConnectOrClose(timeout);

        if (isClosed()) {
            throw new TimeoutException("Attempted to flush while closed");
        }

        if (timeout == null || timeout.isNegative()) {
            timeout = Duration.ZERO;
        }

        Instant now = Instant.now();
        Duration waitTime = Duration.between(start, now);

        if (!timeout.equals(Duration.ZERO) && waitTime.compareTo(timeout) >= 0) {
            throw new TimeoutException("Timeout out waiting for connection before flush.");
        }

        try {
            Future<Boolean> waitForIt = sendPing();

            if (waitForIt == null) { // error in the send ping code
                return;
            }

            long nanos = timeout.toNanos();

            if (nanos > 0) {

                nanos -= waitTime.toNanos();

                if (nanos <= 0) {
                    nanos = 1; // let the future timeout if it isn't resolved
                }

                waitForIt.get(nanos, TimeUnit.NANOSECONDS);
            }
            else {
                waitForIt.get();
            }

            this.statistics.incrementFlushCounter();
        }
        catch (ExecutionException | CancellationException e) {
            throw new TimeoutException(e.toString());
        }
    }

    protected void sendConnect(NatsUri nuri) throws IOException {
        try {
            ServerInfo info = this.serverInfo.get();
            // This is changed - we used to use info.isAuthRequired(), but are changing it to
            // better match older versions of the server. It may change again in the future.
            CharBuffer connectOptions = options.buildProtocolConnectOptionsString(nuri, true, info.getNonce(),
                attemptTlsContext != null);
            ByteArrayBuilder bab =
                new ByteArrayBuilder(OP_CONNECT_SP_LEN + connectOptions.limit(), UTF_8)
                    .append(CONNECT_SP_BYTES).append(connectOptions);
            queueInternalOutgoing(new ProtocolMessage(bab, false));
        }
        catch (Exception exp) {
            throw new IOException("Error sending connect string", exp);
        }
    }

    protected CompletableFuture<Boolean> sendPing() {
        return this.sendPing(true);
    }

    protected void softPing() {
        this.sendPing(false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public Duration RTT() throws IOException {
        if (!isConnected()) {
            throw new IOException("Must be connected to do RTT.");
        }

        long timeout = options.getConnectionTimeout().toMillis();
        CompletableFuture<Boolean> pongFuture = new CompletableFuture<>();
        pongQueue.add(pongFuture);
        try {
            long time = NatsSystemClock.nanoTime();
            boolean queued;
            try {
                queued = writer.queue(new ProtocolMessage(PING_PROTO));
            }
            catch (RuntimeException e) {
                pongQueue.remove(pongFuture);
                throw e;
            }
            if (!queued) {
                pongQueue.remove(pongFuture);
                throw new IOException("RTT PING was not queued.");
            }
            pongFuture.get(timeout, TimeUnit.MILLISECONDS);
            return Duration.ofNanos(NatsSystemClock.nanoTime() - time);
        }
        catch (ExecutionException e) {
            throw new IOException(e.getCause());
        }
        catch (TimeoutException e) {
            throw new IOException(e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    // Send a ping request and push a pong future on the queue.
    // Futures are completed in order, keep this one if a thread wants to wait
    // for a specific pong. Note, if no pong returns, the wait will not return
    // without setting a timeout.
    @Nullable
    protected CompletableFuture<Boolean> sendPing(boolean treatAsInternal) {
        if (!isConnectedOrConnecting()) {
            CompletableFuture<Boolean> retVal = new CompletableFuture<>();
            retVal.complete(Boolean.FALSE);
            return retVal;
        }

        if (!treatAsInternal && !this.needPing.get()) {
            CompletableFuture<Boolean> retVal = new CompletableFuture<>();
            retVal.complete(Boolean.TRUE);
            this.needPing.set(true);
            return retVal;
        }

        int max = options.getMaxPingsOut();
        if (max > 0 && pongQueue.size() + 1 > max) {
            handleCommunicationIssue(new IllegalStateException("Max outgoing Ping count exceeded."));
            return null;
        }

        CompletableFuture<Boolean> pongFuture = new CompletableFuture<>();
        pongQueue.add(pongFuture);

        // a future left in the queue without its PING sent would be completed by the next PONG,
        // consuming the one a live waiter (a flush) is owed, so it is removed if the PING is not queued
        ProtocolMessage ping = new ProtocolMessage(PING_PROTO);
        boolean queued;
        try {
            queued = treatAsInternal ? writer.queueInternalMessage(ping) : writer.queue(ping);
        }
        catch (RuntimeException e) {
            pongQueue.remove(pongFuture);
            throw e;
        }
        if (!queued) {
            // interrupted, or discarded because the outgoing queue is full
            pongQueue.remove(pongFuture);
            if (!treatAsInternal) {
                makeCallback(() -> options.getErrorListener().messageDiscarded(this, ping));
            }
            pongFuture.completeExceptionally(new IllegalStateException("PING was not queued."));
            return pongFuture;
        }

        this.needPing.set(true);
        this.statistics.incrementPingCount();
        return pongFuture;
    }

    // This is a minor speed / memory enhancement.
    // We can't reuse the same instance of any NatsMessage b/c of the "NatsMessage next" state,
    // but it is safe to share the data bytes and the size since those fields are just being read
    // This constructor "ProtocolMessage(ProtocolMessage pm)" shares the data and size
    // reducing allocation of data for something that is often created and used.
    // These static instances are the ones that are used for copying in sendPing and sendPong
    protected static final ProtocolMessage PING_PROTO = new ProtocolMessage(OP_PING_BYTES, true);
    protected static final ProtocolMessage PONG_PROTO = new ProtocolMessage(OP_PONG_BYTES, true);

    protected void sendPong() {
        queueInternalOutgoing(new ProtocolMessage(PONG_PROTO));
    }

    // Called by the reader
    protected void handlePong() {
        CompletableFuture<Boolean> pongFuture = pongQueue.pollFirst();
        if (pongFuture != null) {
            pongFuture.complete(Boolean.TRUE);
        }
    }

    /**
     * Read the INFO line the server sends first and handle it.
     * @param tlsUpgradeFollows true when the INFO is read in plaintext and a TLS upgrade follows. ADR-40 then limits
     *                          what the INFO may do, see {@link #handleInfo(String)}, and bytes received after the
     *                          INFO line fail the attempt as a TLS handshake failure instead of being acted on.
     * @throws IOException when the INFO cannot be read
     */
    protected void readInitialInfo(boolean tlsUpgradeFollows) throws IOException {
        byte[] readBuffer = new byte[options.getBufferSize()];
        ByteBuffer protocolBuffer = ByteBuffer.allocate(options.getBufferSize());
        boolean gotCRLF = false;
        boolean gotCR = false;
        byte[] trailingBytes = null; // bytes that arrived after the INFO line in the same read

        while (!gotCRLF) {
            int read = this.dataPort.read(readBuffer, 0, readBuffer.length);

            if (read < 0) {
                break;
            }

            int i = 0;
            while (i < read) {
                byte b = readBuffer[i++];

                if (gotCR) {
                    if (b != LF) {
                        throw new IOException("Missed LF after CR waiting for INFO.");
                    }
                    if (i < read) {
                        trailingBytes = Arrays.copyOfRange(readBuffer, i, read);
                    }
                    gotCRLF = true;
                    break;
                }

                if (b == CR) {
                    gotCR = true;
                }
                else {
                    if (!protocolBuffer.hasRemaining()) {
                        protocolBuffer = enlargeBuffer(protocolBuffer); // just double it
                    }
                    protocolBuffer.put(b);
                }
            }
        }

        if (!gotCRLF) {
            throw new IOException("Failed to read initial info message.");
        }

        protocolBuffer.flip();

        String infoJson = UTF_8.decode(protocolBuffer).toString();
        infoJson = infoJson.trim();
        String[] msg = infoJson.split("\\s");
        String op = msg[0].toUpperCase();

        if (!OP_INFO.equals(op)) {
            throw new IOException("Received non-info initial message.");
        }

        if (trailingBytes != null && tlsUpgradeFollows) {
            // ADR-40, standard TLS: the client must not act on any byte received after the INFO line when a TLS
            // upgrade follows. Fail the attempt at once, as a TLS handshake failure that quotes the server's line
            // as untrusted text.
            throw new IOException("TLS handshake failed, the server sent data after INFO and before the handshake. Untrusted text from the server: " + quoteUntrusted(trailingBytes));
        }

        infoBeforeTlsUpgrade = tlsUpgradeFollows;
        try {
            handleInfo(infoJson);
        }
        finally {
            infoBeforeTlsUpgrade = false;
        }
        infoTrailingBytes = trailingBytes; // on a plaintext connection, or inside TLS first, the reader parses them
    }

    /**
     * Quote the first line of text received from a server that is not yet trusted, see
     * {@link Encoding#quoteFirstLine(byte[])}.
     */
    static String quoteUntrusted(byte[] bytes) {
        return Encoding.quoteFirstLine(bytes);
    }

    protected void handleInfo(String infoJson) {
        ServerInfo serverInfo;
        try {
            serverInfo = new ServerInfo(infoJson);
        }
        catch (IllegalArgumentException e) {
            // ADR-40, malformed input: on an established connection an INFO that does not parse is skipped and
            // reported, and the connection stays up. During an attempt it fails the attempt, as every error inside an
            // attempt does: the exception goes up through readInitialInfo, or through the reader's parse error
            Status status = this.status;
            if (status == Status.CONNECTING || status == Status.RECONNECTING) {
                throw e;
            }
            processException(new IllegalArgumentException("An INFO from the server does not parse and was skipped: " + Encoding.quote(infoJson), e));
            return;
        }
        this.serverInfo.set(serverInfo);

        if (infoBeforeTlsUpgrade) {
            // ADR-40, sources of discovered servers: the INFO read in plaintext before a TLS upgrade serves this
            // attempt only, for its nonce, limits, version and tls flags. Its connect_urls and its lame duck flag
            // are not used, whether the handshake then succeeds or fails. Discovered servers come from the INFOs
            // received inside TLS, the first of which nats-server 2.12 and later send after the first PONG.
            return;
        }

        List<String> urls = serverInfo.getConnectURLs();
        if (!urls.isEmpty()) {
            // ADR-40, the form of a connect_urls entry: the pool is handed host:port entries only, so a custom pool is
            // covered as well. User info is dropped. An entry that carries a scheme, that does not parse as host:port,
            // or whose port is out of range is skipped and reported; the other entries are still used. A connection
            // that ignores discovered servers is not told about entries it would not use; the pool still receives the
            // list, since a custom pool honors that option itself
            boolean report = !options.isIgnoreDiscoveredServers();
            NatsUri origin = currentServer == null ? connectingServer : currentServer;
            // The name a discovered server is verified against: while the connection uses TLS, with the name check on,
            // a discovered ip address is verified against the name it inherits from the server that reported it, over
            // any number of hops.
            // When there is no name to inherit, and neither tlsServerName nor tlsVerifyDiscoveredByIp is set, the
            // client must not connect to it over TLS: the entry is skipped and reported, naming the two settings
            boolean ipNeedsName = isTlsOn() && options.isTlsVerifyHostname()
                && options.getTlsServerName() == null && !options.isTlsVerifyDiscoveredByIp()
                && (origin == null || origin.tlsHostToInherit() == null);
            List<String> hostPorts = new ArrayList<>(urls.size());
            for (String entry : urls) {
                String hostPort;
                String reason;
                try {
                    hostPort = NatsUri.discoveredHostPort(entry);
                    reason = ipNeedsName && NatsUri.isIpAddress(hostPort.substring(0, hostPort.lastIndexOf(':')))
                        ? DISCOVERED_IP_HAS_NO_NAME : null;
                }
                catch (URISyntaxException e) {
                    hostPort = null;
                    reason = e.getReason();
                }
                if (reason == null) {
                    hostPorts.add(hostPort);
                }
                else if (report) {
                    String why = reason;
                    makeCallback(() -> options.getErrorListener().discoveredServerSkipped(this, entry, why));
                }
            }
            // the INFO came on the transport of the attempt that made the connection, or of the attempt in progress
            recordDiscovered(hostPorts, attemptTlsContext != null);
            if (serverPool.acceptDiscoveredUrls(hostPorts, origin)) {
                processConnectionEvent(Events.DISCOVERED_SERVERS, hostPorts.toString());
            }
        }

        if (serverInfo.isLameDuckMode()) {
            processConnectionEvent(Events.LAME_DUCK, uriDetail(currentServer));
        }

        CompletableFuture<Void> waitingFor = infoAfterPong;
        if (waitingFor != null) {
            waitingFor.complete(null); // the attempt waited for this INFO, it can report connected now
        }
    }

    protected void validatePayloadAndControlLineSizes(NatsMessage msg) {
        if (options.clientSideLimitChecks()) {
            if (getMaxPayload() > 0 && msg.getPayloadSize() > getMaxPayload()) {
                throw new IllegalArgumentException(
                    "Message payload size exceed server configuration " + msg.getPayloadSize() + " vs " + this.getMaxPayload());
            }
            if (msg.getControlLineLength() > this.options.getMaxControlLine()) {
                throw new IllegalArgumentException("Control line is too long");
            }
        }
    }

    protected void queueOutgoing(NatsMessage msg) {
        validatePayloadAndControlLineSizes(msg);
        if (!writer.queue(msg)) {
            makeCallback(() -> options.getErrorListener().messageDiscarded(this, msg));
        }
    }

    protected void queueInternalOutgoing(NatsMessage msg) {
        validatePayloadAndControlLineSizes(msg);
        this.writer.queueInternalMessage(msg);
    }

    protected void deliverMessage(NatsMessage msg) {
        this.needPing.set(false);
        this.statistics.incrementIn(msg.getSizeInBytes());

        NatsSubscription sub = subscribers.get(msg.getSID());

        if (sub != null) {
            msg.setSubscription(sub);

            NatsDispatcher d = sub.getNatsDispatcher();
            NatsConsumer c = (d == null) ? sub : d;
            // the only read of the queue reference on this path - q is what is judged below
            // and q is what is pushed to, so nothing can change underneath the decision
            ConsumerMessageQueue q = ((d == null) ? sub.getMessageQueue() : d.getMessageQueue());
            NatsConsumer.DeliverabilityState ds = c.getDeliverabilityState(q);

            switch (ds) {
                case AVAILABLE:
                    c.markNotSlow();
                    // beforeQueueProcessor returns true if the message is allowed to be queued
                    if (sub.getBeforeQueueProcessor().apply(msg)) {
                        q.push(msg);
                    }
                    break;
                case FULL:
                    // Drop the message and count it
                    this.statistics.incrementDroppedCount();
                    c.incrementDroppedCount();

                    // Notify the first time
                    if (!c.isMarkedSlow()) {
                        c.markSlow();
                        processSlowConsumer(c);
                    }
                    break;
                case NOT_AVAILABLE:
                    // not marking slow, but message is dropped
                    this.statistics.incrementDroppedCount();
                    c.incrementDroppedCount();
                    break;
            }
        }
//        else {
//            // Drop messages we don't have a subscriber for (could be extras on an
//            // auto-unsub for example)
//        }
    }

    protected void processOK() {
        this.statistics.incrementOkCount();
    }

    protected void makeCallback(Runnable callback) {
        if (callbackExecutor != null) {
            try {
                callbackExecutor.execute(() -> {
                    try {
                        callback.run();
                    }
                    catch (Exception ex) {
                        statistics.incrementExceptionCount();
                    }
                });
            }
            catch (RejectedExecutionException re) {
                // Timing with shutdown probably, let it go
            }
        }
    }

    protected void processSlowConsumer(Consumer consumer) {
        makeCallback(() -> options.getErrorListener().slowConsumerDetected(this, consumer));
    }

    protected void processException(Exception exp) {
        this.statistics.incrementExceptionCount();
        makeCallback(() -> options.getErrorListener().exceptionOccurred(this, exp));
    }

    protected void processError(String errorText) {
        this.statistics.incrementErrCount();

        String err = emptyAsNull(errorText);
        this.lastError.set(err);
        this.connectError.set(err); // even if this isn't during connection, save it just in case

        // If we get an authentication error, save it
        if (this.isAuthenticationError(errorText) && currentServer != null) {
            this.serverAuthErrors.put(currentServer, errorText);
        }

        makeCallback(() -> options.getErrorListener().errorOccurred(this, errorText));
    }

    protected interface ErrorListenerCaller {
        void call(Connection conn, ErrorListener el);
    }

    protected void notifyErrorListener(ErrorListenerCaller elc) {
        makeCallback(() -> elc.call(this, options.getErrorListener()));
    }

    // The detail of an event names servers with their credentials hidden, as every error and trace line does:
    // a listener or a log must not receive the password of the url.
    protected String uriDetail(NatsUri uri) {
        return uri == null ? null : uri.toRedactedString();
    }

    protected String uriDetail(NatsUri uri, NatsUri hostOrlast) {
        if (uri != null) {
            if (hostOrlast == null || uri.equals(hostOrlast)) {
                return uri.toRedactedString();
            }
            return uri.toRedactedString() + " [" + hostOrlast.toRedactedString() + "]";
        }
        return hostOrlast == null ? null : hostOrlast.toRedactedString();
    }

    protected static String redacted(Collection<NatsUri> uris) {
        StringBuilder sb = new StringBuilder("[");
        for (NatsUri uri : uris) {
            if (sb.length() > 1) {
                sb.append(", ");
            }
            sb.append(uri.toRedactedString());
        }
        return sb.append(']').toString();
    }

    protected void processConnectionEvent(Events type, String uriDetails) {
        long time = System.currentTimeMillis();
        for (ConnectionListener listener : connectionListeners) {
            makeCallback(() -> listener.connectionEvent(this, type, time, uriDetails));
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public ServerInfo getServerInfo() {
        return serverInfo.get();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public InetAddress getClientInetAddress() {
        try {
            ServerInfo si = getServerInfo();
            return si == ServerInfo.EMPTY_INFO ? null : NatsInetAddress.getByName(si.getClientIp());
        }
        catch (Exception e) {
            return null;
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public Options getOptions() {
        return this.options;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public Statistics getStatistics() {
        return this.statistics;
    }

    protected StatisticsCollector getStatisticsCollector() {
        return this.statistics;
    }

    protected DataPort getDataPort() {
        return this.dataPort;
    }

    // Used for testing
    protected int getConsumerCount() {
        return this.subscribers.size() + this.dispatchers.size();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public long getMaxPayload() {
        ServerInfo info = this.serverInfo.get();

        if (info == null) {
            return -1;
        }

        return info.getMaxPayload();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public Collection<String> getServers() {
        return serverPool.getServerList();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void setServers(@NonNull Collection<String> servers) {
        // every check runs before the pool is called, so a refused call leaves the pool and the TLS state alone
        if (isClosing() || isClosed()) {
            throw new IllegalStateException("Connection is Closed");
        }
        if (servers == null) {
            throw new IllegalArgumentException("The servers cannot be null");
        }
        // parsed as Options.Builder.servers parses them, except that a blank entry is skipped, where the options refuse
        // one of whitespace only; the error names the url with its credentials hidden, as strictly as a url that does
        // not parse calls for
        List<NatsUri> parsed = new ArrayList<>();
        boolean asksForTls = false;
        for (String server : servers) {
            if (server == null || server.trim().isEmpty()) {
                continue;
            }
            String url = server.trim();
            try {
                NatsUri nuri = new NatsUri(url);
                if (!parsed.contains(nuri)) {
                    parsed.add(nuri);
                    asksForTls |= asksForTls(nuri.getScheme());
                }
            }
            catch (URISyntaxException e) {
                String redacted = NatsUri.redactUnparseable(url);
                throw new IllegalArgumentException(e.getReason() + ": " + redacted,
                    new URISyntaxException(redacted, e.getReason()));
            }
        }
        if (parsed.isEmpty()) {
            throw new IllegalArgumentException("No servers were given: every entry is null or blank");
        }

        // The checks against the TLS state, the replacement and the TLS change are one step under serverLock, which
        // the connect loops hold to take a server and check it
        serverLock.lock();
        try {
            boolean tlsOn = isTlsOn();
            for (NatsUri nuri : parsed) {
                String scheme = nuri.getScheme();
                if (WEBSOCKET_PROTOCOL.equals(scheme) && (tlsOn || asksForTls)) {
                    throw new IllegalArgumentException("The server " + nuri.toRedactedString() + " is a plain"
                        + " websocket, which is never upgraded to TLS, and "
                        + (tlsOn ? "the connection uses TLS" : "a tls:// or wss:// url among the servers turns TLS on")
                        + ". Use wss:// for that server.");
                }
                if (OPENTLS_PROTOCOL.equals(scheme) && tlsContext == null) {
                    throw new IllegalArgumentException("The server " + nuri.toRedactedString() + " is an opentls://"
                        + " url, and the connection has no SSL context: a url never creates the trust-all one. Set"
                        + " opentls() in the options, or provide an SSLContext.");
                }
            }
            Set<String> hosts = new HashSet<>(optionHosts);
            for (NatsUri nuri : parsed) {
                hosts.add(nuri.getHost().toLowerCase());
            }
            // the pool first: one that throws, as a pool that does not implement the method does, leaves the trusted
            // hosts and the TLS state as they were
            serverPool.replaceServers(parsed);
            configuredHosts = Collections.unmodifiableSet(hosts);
            if (asksForTls) {
                turnTlsOn(); // a tls:// or wss:// url of the new list turns TLS on, for good
            }
        }
        finally {
            serverLock.unlock();
        }
    }

    // the name lookups in flight, one per server: a lookup the connection gave up on stays here until it returns, and
    // a later attempt for the same server waits on it instead of starting another. See resolveHostBounded
    private final ConcurrentHashMap<NatsUri, Future<List<NatsUri>>> lookups = new ConcurrentHashMap<>();

    // ADR-40, connection timeout: the name lookup is outside the attempt's budget and bounded by a timer of its own,
    // the connection timeout. InetAddress has no timeout and ignores interrupts, so the lookup runs on the executor,
    // and a lookup that does not finish in time, that fails or that cannot be started throws: the callers count it as
    // a failed attempt of that server, instead of holding the connect or the reconnect for as long as the resolver
    // takes. The lookup itself goes on: it keeps its executor thread until the resolver returns, and it stays in
    // lookups until then, so the next attempt for the same server, in the next round, waits on it with a timer of its
    // own rather than submitting another. One thread per unresolved server, not one per round; the entry leaves the
    // map when the lookup completes, however it completes
    protected List<NatsUri> resolveHostBounded(NatsUri nuri) throws InterruptedException, IOException {
        if (nuri.hostIsIpAddress() || nuri.isWebsocket() || !options.hostnameResolveMode().resolve) {
            return resolveHost(nuri); // no lookup here: the data port resolves, under the attempt's budget
        }
        Future<List<NatsUri>> lookup;
        try {
            lookup = lookups.computeIfAbsent(nuri, server -> {
                CompletableFuture<List<NatsUri>> result = new CompletableFuture<>();
                executor.submit(() -> {
                    try {
                        result.complete(resolveHost(server));
                    }
                    catch (Throwable t) {
                        result.completeExceptionally(t);
                    }
                    finally {
                        lookups.remove(server, result);
                    }
                });
                return result;
            });
        }
        catch (RuntimeException e) {
            // rejected by the executor, or the executor is gone because the connection closed; nothing was mapped
            throw new IOException("The name lookup of " + nuri.getHost() + " could not be started", e);
        }
        try {
            return lookup.get(options.getConnectionTimeout().toNanos(), TimeUnit.NANOSECONDS);
        }
        catch (TimeoutException e) {
            throw new IOException("The name lookup of " + nuri.getHost() + " did not finish within the connection timeout", e);
        }
        catch (ExecutionException e) {
            throw new IOException("The name lookup of " + nuri.getHost() + " failed", e.getCause());
        }
    }

    protected List<NatsUri> resolveHost(NatsUri nuri) {
        // 1. If the nuri host is not already an ip address
        //      -and- the nuri is not for websocket
        //      -and- the HostnameResolveMode is Resolve
        //    let the pool resolve it.
        HostnameResolveMode resolveMode = options.hostnameResolveMode();
        List<NatsUri> results = new ArrayList<>();
        if (!nuri.hostIsIpAddress()
            && !nuri.isWebsocket()
            && resolveMode.resolve)
        {
            List<String> ips = serverPool.resolveHostToIps(
                nuri.getHost(), resolveMode.maxOneResult, resolveMode.includeIPV6);
            if (ips != null) {
                for (String ip : ips) {
                    try {
                        results.add(nuri.reHost(ip));
                    }
                    catch (URISyntaxException u) {
                        // ??? should never happen
                        throw new RuntimeException(u);
                    }
                }
            }
        }

        // 2. If there were no results,
        //    - host was already an ip address
        //    - host was for websocket
        //    - hostnameResolveMode did not want to be resolved
        //    - pool returned nothing
        //    - resolving failed...
        //    so the list just becomes the original host.
        if (results.isEmpty()) {
            results.add(nuri);
        }
        return results;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public String getConnectedUrl() {
        return currentServer == null ? null : currentServer.toString();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public String getConnectedUrlRedacted() {
        NatsUri current = currentServer;
        return current == null ? null : current.toRedactedString();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public Status getStatus() {
        return this.status;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public String getLastError() {
        return lastError.get();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void clearLastError() {
        lastError.set(null);
    }

    protected ExecutorService getExecutor() {
        return executor;
    }

    protected ExecutorService getReaderExecutor() {
        return readerExecutor;
    }

    protected ExecutorService getWriterExecutor() {
        return writerExecutor;
    }

    protected ScheduledExecutorService getScheduledExecutor() {
        return scheduledExecutor;
    }

    protected void updateStatus(Status newStatus) {
        updateStatus(newStatus, uriDetail(currentServer == null ? lastServer : currentServer));
    }

    protected void updateStatus(Status newStatus, NatsUri resolvedUri, NatsUri hostUri) {
        updateStatus(newStatus, uriDetail(resolvedUri, hostUri));
    }

    protected void updateStatus(Status newStatus, String uriDetail) {
        Status oldStatus;
        statusLock.lock();
        try {
            oldStatus = this.status;
            if (oldStatus == Status.CLOSED || newStatus == oldStatus) {
                return;
            }
            this.status = newStatus;
            statusChanged.signalAll();
        } finally {
            statusLock.unlock();
        }

        if (newStatus == Status.DISCONNECTED) {
            processConnectionEvent(Events.DISCONNECTED, uriDetail);
        }
        else if (newStatus == Status.CLOSED) {
            processConnectionEvent(Events.CLOSED, uriDetail);
        }
        else if (oldStatus == Status.RECONNECTING && newStatus == Status.CONNECTED) {
            processConnectionEvent(Events.RECONNECTED, uriDetail);
        }
        else if (newStatus == Status.CONNECTED) {
            processConnectionEvent(Events.CONNECTED, uriDetail);
        }
    }

    protected boolean isClosing() {
        return this.closing;
    }

    protected boolean isClosed() {
        return this.status == Status.CLOSED;
    }

    protected boolean isConnected() {
        return this.status == Status.CONNECTED;
    }

    protected boolean isDisconnected() {
        return this.status == Status.DISCONNECTED;
    }

    protected boolean isConnectedOrConnecting() {
        statusLock.lock();
        try {
            return this.status == Status.CONNECTED || this.connecting;
        } finally {
            statusLock.unlock();
        }
    }

    protected boolean isDisconnectingOrClosed() {
        statusLock.lock();
        try {
            return this.status == Status.CLOSED || this.disconnecting;
        } finally {
            statusLock.unlock();
        }
    }

    protected boolean isDisconnecting() {
        statusLock.lock();
        try {
            return this.disconnecting;
        } finally {
            statusLock.unlock();
        }
    }

    protected void waitForDisconnectOrClose(Duration timeout) throws InterruptedException {
        waitWhile(timeout, (Void) -> this.isDisconnecting() && !this.isClosed() );
    }

    protected void waitForConnectOrClose(Duration timeout) throws InterruptedException {
        waitWhile(timeout, (Void) -> !this.isConnected() && !this.isClosed());
    }

    protected void waitWhile(Duration timeout, Predicate<Void> waitWhileTrue) throws InterruptedException {
        statusLock.lock();
        try {
            long currentWaitNanos = (timeout != null) ? timeout.toNanos() : -1;
            long start = NatsSystemClock.nanoTime();
            while (currentWaitNanos >= 0 && waitWhileTrue.test(null)) {
                if (currentWaitNanos > 0) {
                    if (statusChanged.await(currentWaitNanos, TimeUnit.NANOSECONDS) && !waitWhileTrue.test(null)) {
                        break;
                    }
                    long now = NatsSystemClock.nanoTime();
                    currentWaitNanos = currentWaitNanos - (now - start);
                    start = now;

                    if (currentWaitNanos <= 0) {
                        break;
                    }
                }
                else {
                    statusChanged.await();
                }
            }
        }
        finally {
            statusLock.unlock();
        }
    }

    protected void invokeReconnectDelayHandler(long totalRounds) {
        long currentWaitNanos = 0;

        ReconnectDelayHandler handler = options.getReconnectDelayHandler();
        if (handler == null) {
            Duration dur = options.getReconnectWait();
            if (dur != null) {
                currentWaitNanos = dur.toNanos();
                dur = serverPool.hasSecureServer() ? options.getReconnectJitterTls() : options.getReconnectJitter();
                if (dur != null && dur.toNanos() > 0) {
                    // a jitter of zero means no jitter; nextLong rejects a bound of zero
                    currentWaitNanos += ThreadLocalRandom.current().nextLong(dur.toNanos());
                }
            }
        }
        else {
            Duration waitTime = handler.getWaitTime(totalRounds);
            if (waitTime != null) {
                currentWaitNanos = waitNanos(waitTime);
            }
        }
        waitToReconnect(currentWaitNanos);
    }

    // A wait a handler gave, in nanoseconds: one too long to count in them, about 292 years or more, is the longest
    // there is, rather than an ArithmeticException on the thread that reconnects
    private static long waitNanos(Duration wait) {
        try {
            return wait.toNanos();
        }
        catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    // Waits before the next attempt of a reconnect. Closing the connection ends the wait, and a forceReconnect call cuts
    // it short
    private void waitToReconnect(long currentWaitNanos) {
        // a forceReconnect call made during the run completed the waiter already, or completes it during the wait
        CompletableFuture<Boolean> waiter = this.reconnectWaiter;
        long start = NatsSystemClock.nanoTime();
        while (currentWaitNanos > 0 && !isDisconnectingOrClosed() && !isConnected() && !waiter.isDone()) {
            try {
                waiter.get(currentWaitNanos, TimeUnit.NANOSECONDS);
            }
            catch (InterruptedException e) {
                // the interrupt is kept, and the wait stops: waiting again would throw at once, round after round
                Thread.currentThread().interrupt();
                break;
            }
            catch (Exception exp) {
                // the time is up, or close() cancelled the waiter: the loop decides
            }
            long now = NatsSystemClock.nanoTime();
            currentWaitNanos = currentWaitNanos - (now - start);
            start = now;
        }

        if (waiter.isDone()) {
            // a call cuts one wait short: the next wait waits again
            runLock.lock();
            try {
                if (reconnectWaiter == waiter) {
                    reconnectWaiter = new CompletableFuture<>();
                }
            }
            finally {
                runLock.unlock();
            }
        }
    }

    // The wait between rounds keeps an interrupt of the thread that runs the reconnect. Without this the attempts would
    // go on with every later wait skipped. The reconnect ends instead, as an interrupt during a name lookup ends it: on
    // the executor such an interrupt comes from its shutdown, and on a connect with reconnect on connect, from its
    // caller
    private static void throwIfInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException("Interrupted while waiting to reconnect.");
        }
    }

    protected ByteBuffer enlargeBuffer(ByteBuffer buffer) {
        int current = buffer.capacity();
        int newSize = current * 2;
        ByteBuffer newBuffer = ByteBuffer.allocate(newSize);
        buffer.flip();
        newBuffer.put(buffer);
        return newBuffer;
    }

    // For testing
    protected NatsConnectionReader getReader() {
        return this.reader;
    }

    // For testing
    protected NatsConnectionWriter getWriter() {
        return this.writer;
    }

    // For testing
    protected Future<DataPort> getDataPortFuture() {
        return this.dataPortFuture;
    }

    protected boolean isDraining() {
        return this.draining.get() != null;
    }

    protected boolean isDrained() {
        CompletableFuture<Boolean> tracker = this.draining.get();

        try {
            if (tracker != null && tracker.getNow(false)) {
                return true;
            }
        } catch (Exception e) {
            // These indicate the tracker was cancelled/timed out
        }

        return false;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public CompletableFuture<Boolean> drain(@Nullable Duration timeout) throws TimeoutException, InterruptedException {

        if (isClosing() || isClosed()) {
            throw new IllegalStateException("A connection can't be drained during close.");
        }

        // one budget for the whole drain, counted from this call, worked out before the drain starts
        final long startNanos = NatsSystemClock.nanoTime();
        final long budgetNanos = drainBudgetNanos(timeout);

        this.statusLock.lock();
        try {
            if (isDraining()) {
                return this.draining.get();
            }
            this.draining.set(new CompletableFuture<>());
        } finally {
            this.statusLock.unlock();
        }

        final CompletableFuture<Boolean> tracker = this.draining.get();
        try {
            startDrain(tracker, startNanos, budgetNanos);
        }
        catch (Throwable t) {
            // Whatever ends the drain before its background task takes over, from the UNSUBs to the submit of that
            // task, closes the connection and completes the future with false: a later drain() call, and a
            // subscription's or dispatcher's drain() during this one, returned that future, so it must not be left open
            abortDrain(tracker, t);
            throw t;
        }
        return tracker;
    }

    // The steps of a drain from the UNSUBs to the background task that waits for the consumers, closes the connection
    // and completes the future. drain() closes the connection and completes the future when this throws.
    private void startDrain(CompletableFuture<Boolean> tracker, long startNanos, long budgetNanos)
        throws TimeoutException, InterruptedException
    {
        // Don't include subscribers with dispatchers
        HashSet<NatsSubscription> pureSubscribers = new HashSet<>(this.subscribers.values());
        pureSubscribers.removeIf((s) -> s.getDispatcher() != null);

        final HashSet<NatsConsumer> consumers = new HashSet<>();
        consumers.addAll(pureSubscribers);
        consumers.addAll(this.dispatchers.values());

        NatsDispatcher inboxer = this.inboxDispatcher.get();

        if (inboxer != null) {
            consumers.add(inboxer);
        }

        // Stop the consumers NOW so that when this method returns they are blocked
        consumers.forEach((cons) -> {
            cons.markDraining(tracker);
            cons.sendUnsubForDrain();
        });

        // Flush and wait up to the timeout, if this fails, let the caller know
        if (!flushForDrain(startNanos, budgetNanos, true)) {
            throw new TimeoutException("The initial flush of the drain did not complete.");
        }

        consumers.forEach(NatsConsumer::markUnsubedForDrain);

        // Wait for the timeout or all consumers are drained. A connection lost meanwhile is not reconnected
        // (handleCommunicationIssue): no message arrives any more, and the consumers hand over what they already
        // received, so this wait goes on. A connection that closes ends the drain.
        executor.submit(() -> {
            boolean drained = false;
            try {
                while (!isClosed() && !Thread.interrupted() && drainTimeLeftNanos(startNanos, budgetNanos) > 0) {
                    consumers.removeIf(NatsConsumer::isDrained);
                    if (consumers.isEmpty()) {
                        break;
                    }
                    //noinspection BusyWait
                    Thread.sleep(1); // Sleep 1 milli
                }

                // Stop publishing
                this.blockPublishForDrain.set(true);

                // One last flush, so what the handlers published has reached the server before the close.
                // Only a drain whose consumers all drained and whose last flush completed reports true.
                if (consumers.isEmpty()) {
                    drained = flushForDrain(startNanos, budgetNanos, false);
                    if (!drained) {
                        this.processException(new TimeoutException("The last flush of the drain did not complete."));
                    }
                }
            } catch (InterruptedException e) {
                this.processException(e);
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                this.processException(e);
            } finally {
                try {
                    this.close(false, false); // close the connection after the last flush
                } catch (InterruptedException e) {
                    processException(e);
                    Thread.currentThread().interrupt();
                } finally {
                    tracker.complete(drained);
                }
            }
        });
    }

    // Ends a drain that failed before its background task took over: closes the connection and completes the future with
    // false. A failure of the close is added to the drain's failure, which the caller still gets.
    private void abortDrain(CompletableFuture<Boolean> tracker, Throwable failure) {
        try {
            this.close(false, false);
        }
        catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            failure.addSuppressed(e);
        }
        finally {
            tracker.complete(false);
        }
    }

    // The budget of a drain in nanoseconds, -1 when it has no limit: a timeout that is null, zero or negative, and one
    // too long to count in nanoseconds, which is over 292 years
    private static long drainBudgetNanos(@Nullable Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            return -1;
        }
        try {
            return timeout.toNanos();
        }
        catch (ArithmeticException e) {
            return -1;
        }
    }

    // The time left of a drain's budget, Long.MAX_VALUE when the drain has no limit (budgetNanos -1), 0 when it is spent
    private static long drainTimeLeftNanos(long startNanos, long budgetNanos) {
        if (budgetNanos < 0) {
            return Long.MAX_VALUE;
        }
        return Math.max(0, budgetNanos - (NatsSystemClock.nanoTime() - startNanos));
    }

    // how long the wait for the PONG of a drain's flush goes between looks at whether the connection was lost
    private static final long DRAIN_PONG_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    // A drain's flush: one attempt within the drain's budget, true only when the PONG of its PING arrived. It fails when
    // the PING was not sent, when the connection is lost or closes before the PONG, and when the budget is spent.
    // Only the initial flush waits for a connection (waitForConnection), for a drain called while the connection
    // reconnects; a loss during the drain ends that wait, as no reconnect follows it. The last flush does not wait: a
    // drain whose connection was lost cannot complete it.
    // flush(Duration) is not used: it returns as if flushed when the PING was not sent.
    private boolean flushForDrain(long startNanos, long budgetNanos, boolean waitForConnection) throws InterruptedException {
        if (waitForConnection) {
            long left = drainTimeLeftNanos(startNanos, budgetNanos);
            if (left == 0) {
                return false;
            }
            // Duration.ZERO waits without limit
            waitWhile(left == Long.MAX_VALUE ? Duration.ZERO : Duration.ofNanos(left),
                (Void) -> !this.isConnected() && !this.isClosed() && !this.lostDuringDrain);
        }
        if (lostDuringDrain || !isConnected()) {
            return false;
        }

        CompletableFuture<Boolean> pong = sendPing();
        if (pong == null) {
            return false; // too many PINGs outstanding: sendPing reported it as a communication issue
        }
        while (true) {
            long left = drainTimeLeftNanos(startNanos, budgetNanos);
            try {
                if (Boolean.TRUE.equals(pong.get(Math.min(left, DRAIN_PONG_CHECK_NANOS), TimeUnit.NANOSECONDS))) {
                    this.statistics.incrementFlushCounter();
                    return true;
                }
                return false; // the connection was down when the PING was to be sent
            }
            catch (TimeoutException e) {
                // No PONG yet. A loss cancels the PONG when the socket is closed; the flag also ends the wait when that
                // close was left to a reconnect that was still finishing (handleCommunicationIssue).
                if (left == 0 || lostDuringDrain || isClosed()) {
                    return false;
                }
            }
            catch (CancellationException | ExecutionException e) {
                return false; // the connection was lost before the PONG, or the PING was not queued
            }
        }
    }

    // The errors that count toward the authorization abort; the javadoc of Options.Builder.ignoreAuthErrorAbort names
    // them, so a change here changes that sentence too
    protected boolean isAuthenticationError(String err) {
        if (err == null) {
            return false;
        }
        err = err.toLowerCase();
        return err.startsWith("user authentication")
            || err.contains("authorization violation")
            || err.startsWith("account authentication expired");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void flushBuffer() throws IOException {
        if (!isConnected()) {
            throw new IllegalStateException("Connection is not active.");
        }
        writer.flushBuffer();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull public StreamContext getStreamContext(@NonNull String streamName) throws IOException, JetStreamApiException {
        Validator.validateStreamName(streamName, true);
        ensureNotClosing();
        return new NatsStreamContext(streamName, null, this, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public StreamContext getStreamContext(@NonNull String streamName, @Nullable JetStreamOptions options) throws IOException, JetStreamApiException {
        Validator.validateStreamName(streamName, true);
        ensureNotClosing();
        return new NatsStreamContext(streamName, null, this, options);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public ConsumerContext getConsumerContext(@NonNull String streamName, @NonNull String consumerName) throws IOException, JetStreamApiException {
        return getStreamContext(streamName).getConsumerContext(consumerName);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public ConsumerContext getConsumerContext(@NonNull String streamName, @NonNull String consumerName, @Nullable JetStreamOptions options) throws IOException, JetStreamApiException {
        return getStreamContext(streamName, options).getConsumerContext(consumerName);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public JetStream jetStream() throws IOException {
        return jetStream(null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public JetStream jetStream(JetStreamOptions options) throws IOException {
        ensureNotClosing();
        return new NatsJetStream(this, options);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public JetStreamManagement jetStreamManagement() throws IOException {
        return jetStreamManagement(null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public JetStreamManagement jetStreamManagement(JetStreamOptions options) throws IOException {
        ensureNotClosing();
        return new NatsJetStreamManagement(this, options);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public KeyValue keyValue(@NonNull String bucketName) throws IOException {
        return keyValue(bucketName, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public KeyValue keyValue(@NonNull String bucketName, @Nullable KeyValueOptions options) throws IOException {
        Validator.validateBucketName(bucketName, true);
        ensureNotClosing();
        return new NatsKeyValue(bucketName, this, options, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public KeyValueManagement keyValueManagement() throws IOException {
        return keyValueManagement(null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public KeyValueManagement keyValueManagement(@Nullable KeyValueOptions options) throws IOException {
        ensureNotClosing();
        return new NatsKeyValueManagement(this, options, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public ObjectStore objectStore(@NonNull String bucketName) throws IOException {
        return objectStore(bucketName, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public ObjectStore objectStore(@NonNull String bucketName, @Nullable ObjectStoreOptions options) throws IOException {
        Validator.validateBucketName(bucketName, true);
        ensureNotClosing();
        return new NatsObjectStore(bucketName, this, options, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public ObjectStoreManagement objectStoreManagement() throws IOException {
        ensureNotClosing();
        return new NatsObjectStoreManagement(this, null, null);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @NonNull
    public ObjectStoreManagement objectStoreManagement(@Nullable ObjectStoreOptions options) throws IOException {
        ensureNotClosing();
        return new NatsObjectStoreManagement(this, options, null);
    }

    protected void ensureNotClosing() throws IOException {
        if (isClosing() || isClosed()) {
            throw new IOException("A JetStream context can't be established during close.");
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public long outgoingPendingMessageCount() {
        // Deliberately not under closeSocketLock: that lock is held for the whole reconnect.
        // writer is assigned once, in the constructor, and nothing reassigns it (it is protected,
        // not final, for custom Connection implementations), so there is no reference to guard.
        return writer.outgoingPendingMessageCount();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public long outgoingPendingBytes() {
        // Deliberately not under closeSocketLock, see outgoingPendingMessageCount.
        return writer.outgoingPendingBytes();
    }
}
