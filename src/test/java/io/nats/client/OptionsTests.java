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

package io.nats.client;

import io.nats.client.ConnectionListener.Events;
import io.nats.client.impl.*;
import io.nats.client.support.HttpRequest;
import io.nats.client.support.NatsUri;
import io.nats.client.support.ssl.SslTestingHelper;
import io.nats.client.utils.CloseOnUpgradeAttempt;
import io.nats.client.utils.CoverageServerPool;
import io.nats.client.utils.ResourceUtils;
import io.nats.client.support.SSLUtils;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static io.nats.client.Options.*;
import static io.nats.client.support.Encoding.base64UrlEncodeToString;
import static io.nats.client.support.NatsConstants.DEFAULT_PORT;
import static org.junit.jupiter.api.Assertions.*;

public class OptionsTests {

    public static final String URL_PROTO_HOST_PORT_8080 = "nats://localhost:8080";
    public static final String URL_PROTO_HOST_PORT_8081 = "nats://localhost:8081";
    public static final String URL_HOST_PORT_8081 = "localhost:8081";

    @Test
    public void testClientVersion() {
        assertFalse(Nats.CLIENT_VERSION.isEmpty());
        // Either running in an IDE (no generated properties file) or a proper semver x.y.z
        boolean isDevelopment = Nats.CLIENT_VERSION.equals("development");
        boolean isSemVer = Nats.CLIENT_VERSION.indexOf(".") != Nats.CLIENT_VERSION.lastIndexOf(".");
        assertTrue(isDevelopment || isSemVer);
    }

    @Test
    public void testDefaultOptions() {
        Options o = new Options.Builder().build();
        _testDefaultOptions(o);
        _testDefaultOptions(new Options.Builder(o).build());
    }

    private static void _testDefaultOptions(Options o) {
        assertEquals(1, o.getServers().size(), "default one server");
        assertEquals(1, o.getUnprocessedServers().size(), "default one server");
        assertEquals(Options.DEFAULT_URL, o.getServers().toArray()[0].toString(), "default url");

        assertEquals(Collections.emptyList(), o.getHttpRequestInterceptors(), "default http request interceptors");
        assertEquals(Options.DEFAULT_DATA_PORT_TYPE, o.getDataPortType(), "default data port type");

        assertFalse(o.isVerbose(), "default verbose");
        assertFalse(o.isPedantic(), "default pedantic");
        assertFalse(o.isNoRandomize(), "default norandomize");
        assertFalse(o.isOldRequestStyle(), "default oldstyle");
        assertFalse(o.isNoEcho(), "default noEcho");
        assertFalse(o.isNoHeaders(), "default header support");
        assertFalse(o.isNoNoResponders(), "default no responders support");
        assertEquals(Options.DEFAULT_DISCARD_MESSAGES_WHEN_OUTGOING_QUEUE_FULL, o.isDiscardMessagesWhenOutgoingQueueFull(),
            "default discard messages when outgoing queue full");

        assertNull(o.getUsernameChars(), "default username");
        assertNull(o.getPasswordChars(), "default password");
        assertNull(o.getTokenChars(), "default token");
        assertNull(o.getConnectionName(), "default connection name");

        assertNull(o.getSslContext(), "default ssl context");

        assertEquals(Options.DEFAULT_MAX_RECONNECT, o.getMaxReconnect(), "default max reconnect");
        assertEquals(Options.DEFAULT_MAX_PINGS_OUT, o.getMaxPingsOut(), "default ping max");
        assertEquals(Options.DEFAULT_RECONNECT_BUF_SIZE, o.getReconnectBufferSize(), "default reconnect buffer size");
        assertEquals(DEFAULT_MAX_MESSAGES_IN_OUTGOING_QUEUE, o.getMaxMessagesInOutgoingQueue(),
            "default max messages in outgoing queue");

        assertEquals(Options.DEFAULT_RECONNECT_WAIT, o.getReconnectWait(), "default reconnect wait");
        assertEquals(Options.DEFAULT_CONNECTION_TIMEOUT, o.getConnectionTimeout(), "default connection timeout");
        assertEquals(DEFAULT_PING_INTERVAL, o.getPingInterval(), "default ping interval");
        assertEquals(Options.DEFAULT_REQUEST_CLEANUP_INTERVAL, o.getRequestCleanupInterval(),
            "default cleanup interval");

        assertInstanceOf(ErrorListenerLoggerImpl.class, o.getErrorListener(), "error listener");
        assertNull(o.getConnectionListener(), "disconnect listener");
        assertNull(o.getStatisticsCollector(), "statistics collector");
        assertFalse(o.isOldRequestStyle(), "default oldstyle");
        assertFalse(o.isEnableFastFallback(), "fast fallback");

        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());
    }

    @Test
    public void testOldStyle() {
        Options o = new Options.Builder().build();
        assertFalse(o.isOldRequestStyle(), "default oldstyle");
        //noinspection deprecation
        o.setOldRequestStyle(true);
        assertTrue(o.isOldRequestStyle(), "true oldstyle");
        //noinspection deprecation
        o.setOldRequestStyle(false);
        assertFalse(o.isOldRequestStyle(), "false oldstyle");
    }

    @Test
    public void testChainedBooleanOptions() {
        Options o = new Options.Builder().verbose().pedantic().noRandomize()
            .noEcho().oldRequestStyle().noHeaders().noNoResponders()
            .discardMessagesWhenOutgoingQueueFull()
            .build();
        _testChainedBooleanOptions(o);
        _testChainedBooleanOptions(new Options.Builder(o).build());
    }

    private static void _testChainedBooleanOptions(Options o) {
        assertNull(o.getUsernameChars(), "default username");
        assertTrue(o.isVerbose(), "chained verbose");
        assertTrue(o.isPedantic(), "chained pedantic");
        assertTrue(o.isNoRandomize(), "chained norandomize");
        assertTrue(o.isOldRequestStyle(), "chained oldstyle");
        assertTrue(o.isNoEcho(), "chained noecho");
        assertTrue(o.isNoHeaders(), "chained no headers");
        assertTrue(o.isNoNoResponders(), "chained no noResponders");
        assertTrue(o.isDiscardMessagesWhenOutgoingQueueFull(), "chained discard messages when outgoing queue full");
    }

    @Test
    public void testAdvancedRequestBehavior() {
        // default
        assertFalse(new Options.Builder().build().advancedRequestBehavior(), "default advancedRequestBehavior");

        // builder method + copy constructor
        Options o = new Options.Builder().advancedRequestBehavior().build();
        assertTrue(o.advancedRequestBehavior(), "chained advancedRequestBehavior");
        assertTrue(new Options.Builder(o).build().advancedRequestBehavior(), "copied advancedRequestBehavior");

        // environment property
        Properties props = new Properties();
        props.setProperty(Options.PROP_ADVANCED_REQUEST_BEHAVIOR, "true");
        assertTrue(new Options.Builder(props).build().advancedRequestBehavior(), "property advancedRequestBehavior");
    }

    @Test
    public void testChainedStringOptions() {
        Options o = new Options.Builder().userInfo("hello".toCharArray(), "world".toCharArray()).connectionName("name").build();
        _testChainedStringOptions(o);
        _testChainedStringOptions(new Options.Builder(o).build());
    }

    private static void _testChainedStringOptions(Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertArrayEquals("hello".toCharArray(), o.getUsernameChars(), "chained username");
        assertArrayEquals("world".toCharArray(), o.getPasswordChars(), "chained password");
        assertEquals("name", o.getConnectionName(), "chained connection name");
    }

    @Test
    public void testChainedSecure() throws Exception {
        SSLContext ctx = SslTestingHelper.createTestSSLContext();
        SSLContext.setDefault(ctx);
        Options o = new Options.Builder().secure().build();
        _testChainedSecure(ctx, o);
        _testChainedSecure(ctx, new Options.Builder(o).build());
    }

    private static void _testChainedSecure(SSLContext ctx, Options o) {
        assertEquals(ctx, o.getSslContext(), "chained context");
    }

    @Test
    public void testChainedSSLOptions() throws Exception {
        SSLContext ctx = SslTestingHelper.createTestSSLContext();
        Options o = new Options.Builder().sslContext(ctx).build();
        _testChainedSSLOptions(ctx, o);
        _testChainedSSLOptions(ctx, new Options.Builder(o).build());
    }

    private static void _testChainedSSLOptions(SSLContext ctx, Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertEquals(ctx, o.getSslContext(), "chained context");
    }

    @Test
    public void testChainedIntOptions() {
        Options o = new Options.Builder().maxReconnects(100).maxPingsOut(200).reconnectBufferSize(300)
            .maxControlLine(400)
            .maxMessagesInOutgoingQueue(500)
            .build();
        _testChainedIntOptions(o);
        _testChainedIntOptions(new Options.Builder(o).build());
    }

    private static void _testChainedIntOptions(Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertEquals(100, o.getMaxReconnect(), "chained max reconnect");
        assertEquals(200, o.getMaxPingsOut(), "chained ping max");
        assertEquals(300, o.getReconnectBufferSize(), "chained reconnect buffer size");
        assertEquals(400, o.getMaxControlLine(), "chained max control line");
        assertEquals(500, o.getMaxMessagesInOutgoingQueue(), "chained max messages in outgoing queue");
    }

    @Test
    public void testChainedDurationOptions() {
        Options o = new Options.Builder().reconnectWait(Duration.ofMillis(101))
            .connectionTimeout(Duration.ofMillis(202)).pingInterval(Duration.ofMillis(303))
            .requestCleanupInterval(Duration.ofMillis(404))
            .reconnectJitter(Duration.ofMillis(505))
            .reconnectJitterTls(Duration.ofMillis(606))
            .build();
        _testChainedDurationOptions(o);
        _testChainedDurationOptions(new Options.Builder(o).build());
    }

    private static void _testChainedDurationOptions(Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertEquals(Duration.ofMillis(101), o.getReconnectWait(), "chained reconnect wait");
        assertEquals(Duration.ofMillis(202), o.getConnectionTimeout(), "chained connection timeout");
        assertEquals(Duration.ofMillis(303), o.getPingInterval(), "chained ping interval");
        assertEquals(Duration.ofMillis(404), o.getRequestCleanupInterval(), "chained cleanup interval");
        assertEquals(Duration.ofMillis(505), o.getReconnectJitter(), "chained reconnect jitter");
        assertEquals(Duration.ofMillis(606), o.getReconnectJitterTls(), "chained cleanup jitter tls");
    }

    @Test
    public void testHttpRequestInterceptors() {
        java.util.function.Consumer<HttpRequest> interceptor1 = req -> {
            req.getHeaders().add("Test1", "Header");
        };
        java.util.function.Consumer<HttpRequest> interceptor2 = req -> {
            req.getHeaders().add("Test2", "Header");
        };
        Options o = new Options.Builder()
            .httpRequestInterceptor(interceptor1)
            .httpRequestInterceptor(interceptor2)
            .build();
        assertEquals(o.getHttpRequestInterceptors(), Arrays.asList(interceptor1, interceptor2));

        o = new Options.Builder()
            .httpRequestInterceptors(Arrays.asList(interceptor2, interceptor1))
            .build();
        assertEquals(o.getHttpRequestInterceptors(), Arrays.asList(interceptor2, interceptor1));
    }

    @Test
    public void testDurationProperties() {
        // test millis
        Properties props = new Properties();
        props.setProperty(Options.PROP_RECONNECT_WAIT, "" + (15 * MINUTE));
        props.setProperty(Options.PROP_RECONNECT_JITTER, "" + (2 * DAY + 3 * HOUR + 4 * MINUTE));
        props.setProperty(Options.PROP_RECONNECT_JITTER_TLS, "" + DAY);
        props.setProperty(Options.PROP_CONNECTION_TIMEOUT, "42000");
        props.setProperty(Options.PROP_SOCKET_WRITE_TIMEOUT, "42123");
        props.setProperty(Options.PROP_PING_INTERVAL, "20345");
        props.setProperty(Options.PROP_CLEANUP_INTERVAL, "" + (10 * HOUR));
        _testDurationProperties(new Options.Builder(props).build());

        // test duration strings
        props = new Properties();
        props.setProperty(Options.PROP_RECONNECT_WAIT, "PT15M");
        props.setProperty(Options.PROP_RECONNECT_JITTER, "P2DT3H4M");
        props.setProperty(Options.PROP_RECONNECT_JITTER_TLS, "P1D");
        props.setProperty(Options.PROP_CONNECTION_TIMEOUT, "PT42S");
        props.setProperty(Options.PROP_SOCKET_WRITE_TIMEOUT, "PT42.123S");
        props.setProperty(Options.PROP_PING_INTERVAL, "PT20.345S");
        props.setProperty(Options.PROP_CLEANUP_INTERVAL, "PT10H");
        _testDurationProperties(new Options.Builder(props).build());

        // test negative value gives default
        props = new Properties();
        props.setProperty(Options.PROP_RECONNECT_WAIT, "-1");
        Options o = new Options.Builder(props).build();
        assertEquals(2000, o.getReconnectWait().toMillis());

        // test parse error
        Properties px1 = new Properties();
        px1.setProperty(Options.PROP_RECONNECT_WAIT, "A");
        assertThrows(NumberFormatException.class, () -> new Options.Builder(px1).build());
    }

    private static final long MINUTE = 1000 * 60;
    private static final long HOUR = MINUTE * 60;
    private static final long DAY = HOUR * 24;

    private static void _testDurationProperties(Options o) {
        assertEquals(15 * MINUTE, o.getReconnectWait().toMillis());
        assertEquals(2 * DAY + 3 * HOUR + 4 * MINUTE, o.getReconnectJitter().toMillis());
        assertEquals(DAY, o.getReconnectJitterTls().toMillis());
        assertEquals(42000, o.getConnectionTimeout().toMillis());
        assertEquals(42123, o.getSocketWriteTimeout().toMillis());
        assertEquals(20345, o.getPingInterval().toMillis());
        assertEquals(10 * HOUR, o.getRequestCleanupInterval().toMillis());
    }

    @Test
    public void testPropertiesDoNotOverrideWithDefaultIfNotSupplied() {
        Options o = new Options.Builder().build();
        _testDefaultNotOverridden(o);

        Properties props = new Properties();
        o = new Options.Builder(props).build();
        _testDefaultNotOverridden(o);

        o = new Options.Builder()
            .properties(setIgnoredValues(props))
            .build();
        _testDefaultNotOverridden(o);

        props = new Properties();
        o = new Options.Builder()
            .maxReconnects(42)
            .reconnectBufferSize(43)
            .socketReadTimeoutMillis(44)
            .socketSoLinger(45)
            .receiveBufferSize(46)
            .sendBufferSize(47)
            .maxControlLine(48)
            .maxPingsOut(49)
            .maxMessagesInOutgoingQueue(50)
            .reconnectWait(Duration.ofMillis(73))
            .reconnectJitter(Duration.ofMillis(74))
            .reconnectJitterTls(Duration.ofMillis(75))
            .connectionTimeout(Duration.ofMillis(76))
            .socketWriteTimeout(Duration.ofMillis(77))
            .pingInterval(Duration.ofMillis(78))
            .requestCleanupInterval(Duration.ofMillis(79))
            .properties(props)
            .build();
        _testNonDefaultNotOverridden(o);

        o = new Options.Builder(o)
            .properties(setIgnoredValues(props))
            .build();
        _testNonDefaultNotOverridden(o);
    }

    private static Properties setIgnoredValues(Properties props) {
        props.setProperty(PROP_MAX_CONTROL_LINE, "-1");
        props.setProperty(PROP_MAX_MESSAGES_IN_OUTGOING_QUEUE, "-1");
        props.setProperty(PROP_RECONNECT_WAIT, "-1");
        props.setProperty(PROP_RECONNECT_JITTER, "-1");
        props.setProperty(PROP_RECONNECT_JITTER_TLS, "-1");
        props.setProperty(PROP_CONNECTION_TIMEOUT, "-1");
        props.setProperty(PROP_SOCKET_WRITE_TIMEOUT, "-1");
        props.setProperty(PROP_PING_INTERVAL, "-1");
        props.setProperty(PROP_CLEANUP_INTERVAL, "-1");
        return props;
    }

    private static void _testNonDefaultNotOverridden(Options o) {
        assertEquals(42, o.getMaxReconnect());
        assertEquals(43, o.getReconnectBufferSize());
        assertEquals(44, o.getSocketReadTimeoutMillis());
        assertEquals(45, o.getSocketSoLinger());
        assertEquals(46, o.getReceiveBufferSize());
        assertEquals(47, o.getSendBufferSize());
        assertEquals(48, o.getMaxControlLine());
        assertEquals(49, o.getMaxPingsOut());
        assertEquals(50, o.getMaxMessagesInOutgoingQueue());
        assertEquals(Duration.ofMillis(73), o.getReconnectWait());
        assertEquals(Duration.ofMillis(74), o.getReconnectJitter());
        assertEquals(Duration.ofMillis(75), o.getReconnectJitterTls());
        assertEquals(Duration.ofMillis(76), o.getConnectionTimeout());
        assertEquals(Duration.ofMillis(77), o.getSocketWriteTimeout());
        assertEquals(Duration.ofMillis(78), o.getPingInterval());
        assertEquals(Duration.ofMillis(79), o.getRequestCleanupInterval());
    }

    private static void _testDefaultNotOverridden(Options o) {
        assertEquals(DEFAULT_MAX_RECONNECT, o.getMaxReconnect());
        assertEquals(DEFAULT_RECONNECT_BUF_SIZE, o.getReconnectBufferSize());
        assertEquals(0, o.getSocketReadTimeoutMillis());
        assertEquals(-1, o.getSocketSoLinger());
        assertEquals(-1, o.getReceiveBufferSize());
        assertEquals(-1, o.getSendBufferSize());
        assertEquals(DEFAULT_MAX_RECONNECT, o.getMaxReconnect());
        assertEquals(DEFAULT_MAX_CONTROL_LINE, o.getMaxControlLine());
        assertEquals(DEFAULT_MAX_PINGS_OUT, o.getMaxPingsOut());
        assertEquals(DEFAULT_MAX_MESSAGES_IN_OUTGOING_QUEUE, o.getMaxMessagesInOutgoingQueue());
        assertEquals(DEFAULT_RECONNECT_WAIT, o.getReconnectWait());
        assertEquals(DEFAULT_RECONNECT_JITTER, o.getReconnectJitter());
        assertEquals(DEFAULT_RECONNECT_JITTER_TLS, o.getReconnectJitterTls());
        assertEquals(DEFAULT_CONNECTION_TIMEOUT, o.getConnectionTimeout());
        assertEquals(DEFAULT_SOCKET_WRITE_TIMEOUT, o.getSocketWriteTimeout());
        assertEquals(DEFAULT_PING_INTERVAL, o.getPingInterval());
        assertEquals(DEFAULT_REQUEST_CLEANUP_INTERVAL, o.getRequestCleanupInterval());
    }

    @Test
    public void testPropertiesBooleanBuilder() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_VERBOSE, "true");
        props.setProperty(Options.PROP_PEDANTIC, "true");
        props.setProperty(Options.PROP_NORANDOMIZE, "true");
        props.setProperty(Options.PROP_USE_OLD_REQUEST_STYLE, "true");
        props.setProperty(Options.PROP_OPENTLS, "true");
        props.setProperty(Options.PROP_NO_ECHO, "true");
        props.setProperty(Options.PROP_DISCARD_MESSAGES_WHEN_OUTGOING_QUEUE_FULL, "true");

        Options o = new Options.Builder(props).build();
        _testPropertiesBooleanBuilder(o);
        _testPropertiesBooleanBuilder(new Options.Builder(o).build());
    }

    private static void _testPropertiesBooleanBuilder(Options o) {
        assertNull(o.getUsernameChars(), "default username chars");
        assertTrue(o.isVerbose(), "property verbose");
        assertTrue(o.isPedantic(), "property pedantic");
        assertTrue(o.isNoRandomize(), "property norandomize");
        assertTrue(o.isOldRequestStyle(), "property oldstyle");
        assertTrue(o.isNoEcho(), "property noecho");
        assertTrue(o.isDiscardMessagesWhenOutgoingQueueFull(), "property discard messages when outgoing queue full");
        assertNotNull(o.getSslContext(), "property opentls");
    }

    @Test
    public void testPropertiesStringOptions() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_USERNAME, "hello");
        props.setProperty(Options.PROP_PASSWORD, "world");
        props.setProperty(Options.PROP_CONNECTION_NAME, "name");

        Options o = new Options.Builder(props).build();
        _testPropertiesStringOptions(o);
        _testPropertiesStringOptions(new Options.Builder(o).build());

        // COVERAGE
        props.setProperty(Options.PROP_CONNECTION_NAME, "");
        new Options.Builder(props).build();

        props.remove(Options.PROP_CONNECTION_NAME);
        new Options.Builder(props).build();
    }

    private static void _testPropertiesStringOptions(Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertArrayEquals("hello".toCharArray(), o.getUsernameChars(), "property username");
        assertArrayEquals("world".toCharArray(), o.getPasswordChars(), "property password");
        assertEquals("name", o.getConnectionName(), "property connection name");
    }

    @Test
    public void testPropertiesSSLOptions() throws Exception {
        // don't use default for tests, issues with forcing algorithm exception in other tests break it
        SSLContext.setDefault(SslTestingHelper.createTestSSLContext());
        Properties props = new Properties();
        props.setProperty(Options.PROP_SECURE, "true");

        Options o = new Options.Builder(props).build();
        _testPropertiesSSLOptions(o);
        _testPropertiesSSLOptions(new Options.Builder(o).build());
    }

    private static void _testPropertiesSSLOptions(Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertNotNull(o.getSslContext(), "property context");
    }

    @Test
    public void testSupportUTF8Subjects() {
        Options o = new Options.Builder().build();
        assertFalse(o.supportUTF8Subjects());

        o = new Options.Builder().supportUTF8Subjects().build();
        assertTrue(o.supportUTF8Subjects());

        Properties props = new Properties();
        props.setProperty(Options.PROP_UTF8_SUBJECTS, "true");
        o = new Options.Builder(props).build();
        assertTrue(o.supportUTF8Subjects());
    }

    @Test
    public void testBuilderCoverageOptions() {
        Options o = new Options.Builder().build();
        assertTrue(o.clientSideLimitChecks());
        assertNull(o.getServerPool()); // there is a default provider

        o = new Options.Builder().clientSideLimitChecks(true).build();
        assertTrue(o.clientSideLimitChecks());
        o = new Options.Builder()
            .clientSideLimitChecks(false)
            .serverPool(new NatsServerPool())
            .build();
        assertFalse(o.clientSideLimitChecks());
        assertNotNull(o.getServerPool());
    }

    @Test
    public void testProperties() throws Exception {
        Properties props = new Properties();

        // stringProperty
        props.setProperty(Options.PROP_CONNECTION_NAME, "name");

        // stringProperty builds an auth handler
        props.setProperty(Options.PROP_CREDENTIAL_PATH, "src/test/resources/jwt_nkey/test.creds");

        // charArrayProperty
        props.setProperty(Options.PROP_USERNAME, "user");

        // intProperty
        props.setProperty(Options.PROP_MAX_RECONNECT, "10");

        // intGtEqZeroProperty
        props.setProperty(Options.PROP_MAX_MESSAGES_IN_OUTGOING_QUEUE, "11");

        // longProperty
        props.setProperty(Options.PROP_RECONNECT_BUF_SIZE, "2999999999");

        // durationProperty
        props.setProperty(Options.PROP_PING_INTERVAL, "1000");

        // classnameProperty
        props.setProperty(Options.PROP_SERVERS_POOL_IMPLEMENTATION_CLASS, "io.nats.client.utils.CoverageServerPool");

        Options o = new Options.Builder(props).build();
        _testProperties(o);

        props = new Properties();
        props.load(ResourceUtils.resourceAsInputStream("options_coverage_with_prefix.properties"));
        o = new Options.Builder(props).build();
        _testProperties(o);

        props = new Properties();
        props.load(ResourceUtils.resourceAsInputStream("options_coverage_with_prefix_underscore.properties"));
        o = new Options.Builder(props).build();
        _testProperties(o);

        props = new Properties();
        props.load(ResourceUtils.resourceAsInputStream("options_coverage_without_prefix.properties"));
        o = new Options.Builder(props).build();
        _testProperties(o);

        props = new Properties();
        props.load(ResourceUtils.resourceAsInputStream("options_coverage_without_prefix_underscore.properties"));
        o = new Options.Builder(props).build();
        _testProperties(o);

        String propertiesFilePath = null;
        try {
            propertiesFilePath = createTempPropertiesFile(props);
            o = new Options.Builder(propertiesFilePath).build();
            _testProperties(o);
        }
        finally {
            ResourceUtils.deleteFileOrFolder(propertiesFilePath);
        }

        // intGtEqZeroProperty not gt zero gives default
        props.setProperty(Options.PROP_MAX_MESSAGES_IN_OUTGOING_QUEUE, "-1");
        o = new Options.Builder(props).build();
        assertEquals(DEFAULT_MAX_MESSAGES_IN_OUTGOING_QUEUE, o.getMaxMessagesInOutgoingQueue());

        // last one wins
        props.setProperty(Options.PROP_MAX_MESSAGES_IN_OUTGOING_QUEUE, "500");
        o = new Options.Builder(props)
            .maxMessagesInOutgoingQueue(1000)
            .build();
        assertEquals(1000, o.getMaxMessagesInOutgoingQueue());

        o = new Options.Builder()
            .maxMessagesInOutgoingQueue(1000)
            .properties(props)
            .build();
        assertEquals(500, o.getMaxMessagesInOutgoingQueue());
    }

    public static String createTempPropertiesFile(Properties props) throws IOException {
        File f = File.createTempFile("jnats", ".properties");
        BufferedWriter writer = new BufferedWriter(new FileWriter(f));
        for (String key : props.stringPropertyNames()) {
            writer.write(key + "=" + props.getProperty(key) + System.lineSeparator());
        }
        writer.flush();
        writer.close();
        return f.getAbsolutePath();
    }

    private static void _testProperties(Options o) {
        assertEquals("name", o.getConnectionName());
        assertNotNull(o.getUsernameChars());
        assertEquals("user", new String(o.getUsernameChars()));
        assertEquals(10, o.getMaxReconnect());
        assertEquals(11, o.getMaxMessagesInOutgoingQueue());
        assertEquals(2999999999L, o.getReconnectBufferSize());
        assertEquals(1000, o.getPingInterval().toMillis());
        assertNotNull(o.getAuthHandler());
        assertNotNull(o.getServerPool());
        assertInstanceOf(CoverageServerPool.class, o.getServerPool());
    }

    @Test
    public void testPropertiesCoverageOptions() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_SECURE, "false");
        props.setProperty(Options.PROP_OPENTLS, "false");
        props.setProperty(Options.PROP_NO_HEADERS, "true");
        props.setProperty(Options.PROP_NO_NORESPONDERS, "true");
        props.setProperty(Options.PROP_RECONNECT_JITTER, "1000");
        props.setProperty(Options.PROP_RECONNECT_JITTER_TLS, "2000");
        props.setProperty(Options.PROP_CLIENT_SIDE_LIMIT_CHECKS, "true"); // deprecated
        props.setProperty(Options.PROP_IGNORE_DISCOVERED_SERVERS, "true");
        props.setProperty(Options.PROP_NO_RESOLVE_HOSTNAMES, "true");
        props.setProperty(PROP_FORCE_FLUSH_ON_REQUEST, "false");

        Options o = new Options.Builder(props).build();
        _testPropertiesCoverageOptions(o);
        _testPropertiesCoverageOptions(new Options.Builder(o).build());
    }

    private static void _testPropertiesCoverageOptions(Options o) {
        assertNull(o.getSslContext());
        assertTrue(o.isNoHeaders());
        assertTrue(o.isNoNoResponders());
        assertTrue(o.clientSideLimitChecks());
        assertTrue(o.isIgnoreDiscoveredServers());
        assertTrue(o.isNoResolveHostnames());
        assertFalse(o.forceFlushOnRequest());
    }

    @Test
    public void testPropertyIntOptions() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_MAX_RECONNECT, "100");
        props.setProperty(Options.PROP_MAX_PINGS, "200");
        props.setProperty(Options.PROP_RECONNECT_BUF_SIZE, "300");
        props.setProperty(Options.PROP_MAX_CONTROL_LINE, "400");
        props.setProperty(Options.PROP_MAX_MESSAGES_IN_OUTGOING_QUEUE, "500");

        Options o = new Options.Builder(props).build();
        _testPropertyIntOptions(o);
        _testPropertyIntOptions(new Options.Builder(o).build());
    }

    private static void _testPropertyIntOptions(Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertEquals(100, o.getMaxReconnect(), "property max reconnect");
        assertEquals(200, o.getMaxPingsOut(), "property ping max");
        assertEquals(300, o.getReconnectBufferSize(), "property reconnect buffer size");
        assertEquals(400, o.getMaxControlLine(), "property max control line");
        assertEquals(500, o.getMaxMessagesInOutgoingQueue(), "property max messages in outgoing queue");
    }

    @Test
    public void testDefaultPropertyIntOptions() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_RECONNECT_WAIT, "-1");
        props.setProperty(Options.PROP_RECONNECT_JITTER, "-1");
        props.setProperty(Options.PROP_RECONNECT_JITTER_TLS, "-1");
        props.setProperty(Options.PROP_CONNECTION_TIMEOUT, "-1");
        props.setProperty(Options.PROP_PING_INTERVAL, "-1");
        props.setProperty(Options.PROP_CLEANUP_INTERVAL, "-1");
        props.setProperty(Options.PROP_MAX_CONTROL_LINE, "-1");
        props.setProperty(Options.PROP_MAX_MESSAGES_IN_OUTGOING_QUEUE, "-1");

        Options o = new Options.Builder(props).build();
        _testDefaultPropertyIntOptions(o);
        _testDefaultPropertyIntOptions(new Options.Builder(o).build());
    }

    private static void _testDefaultPropertyIntOptions(Options o) {
        assertEquals(Options.DEFAULT_MAX_CONTROL_LINE, o.getMaxControlLine(), "default max control line");
        assertEquals(Options.DEFAULT_RECONNECT_WAIT, o.getReconnectWait(), "default reconnect wait");
        assertEquals(Options.DEFAULT_CONNECTION_TIMEOUT, o.getConnectionTimeout(), "default connection timeout");
        assertEquals(DEFAULT_PING_INTERVAL, o.getPingInterval(), "default ping interval");
        assertEquals(Options.DEFAULT_REQUEST_CLEANUP_INTERVAL, o.getRequestCleanupInterval(),
            "default cleanup interval");
        assertEquals(DEFAULT_MAX_MESSAGES_IN_OUTGOING_QUEUE, o.getMaxMessagesInOutgoingQueue(),
            "default max messages in outgoing queue");
    }

    @Test
    public void testPropertyDurationOptions() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_RECONNECT_WAIT, "101");
        props.setProperty(Options.PROP_CONNECTION_TIMEOUT, "202");
        props.setProperty(Options.PROP_PING_INTERVAL, "303");
        props.setProperty(Options.PROP_CLEANUP_INTERVAL, "404");
        props.setProperty(Options.PROP_RECONNECT_JITTER, "505");
        props.setProperty(Options.PROP_RECONNECT_JITTER_TLS, "606");

        Options o = new Options.Builder(props).build();
        _testPropertyDurationOptions(o);
        _testPropertyDurationOptions(new Options.Builder(o).build());
    }

    private static void _testPropertyDurationOptions(Options o) {
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertEquals(Duration.ofMillis(101), o.getReconnectWait(), "property reconnect wait");
        assertEquals(Duration.ofMillis(202), o.getConnectionTimeout(), "property connection timeout");
        assertEquals(Duration.ofMillis(303), o.getPingInterval(), "property ping interval");
        assertEquals(Duration.ofMillis(404), o.getRequestCleanupInterval(), "property cleanup interval");
        assertEquals(Duration.ofMillis(505), o.getReconnectJitter(), "property reconnect jitter");
        assertEquals(Duration.ofMillis(606), o.getReconnectJitterTls(), "property reconnect jitter tls");
    }

    @Test
    public void testPropertiesSubjectValidationType() {
        Properties props = new Properties();
        Options o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());

        props.clear();
        props.setProperty(Options.PROP_NO_SUBJECT_VALIDATION, "false");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());

        props.clear();
        props.setProperty(Options.PROP_STRICT_SUBJECT_VALIDATION, "false");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());

        props.clear();
        props.setProperty(Options.PROP_NO_SUBJECT_VALIDATION, "true");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.None, o.subjectValidationType());

        props.clear();
        props.setProperty(Options.PROP_STRICT_SUBJECT_VALIDATION, "true");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Strict, o.subjectValidationType());

        // PROP_SUBJECT_VALIDATION_TYPE — case-insensitive enum name match for each value
        props.clear();
        props.setProperty(Options.PROP_SUBJECT_VALIDATION_TYPE, "None");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.None, o.subjectValidationType());

        props.clear();
        props.setProperty(Options.PROP_SUBJECT_VALIDATION_TYPE, "lenient");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());

        props.clear();
        props.setProperty(Options.PROP_SUBJECT_VALIDATION_TYPE, "STRICT");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Strict, o.subjectValidationType());

        // Unrecognized value falls back to Lenient
        props.clear();
        props.setProperty(Options.PROP_SUBJECT_VALIDATION_TYPE, "garbage");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());

        // PROP_SUBJECT_VALIDATION_TYPE is processed last, so it wins over the legacy booleans
        props.clear();
        props.setProperty(Options.PROP_NO_SUBJECT_VALIDATION, "true");
        props.setProperty(Options.PROP_SUBJECT_VALIDATION_TYPE, "Strict");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.Strict, o.subjectValidationType());

        props.clear();
        props.setProperty(Options.PROP_STRICT_SUBJECT_VALIDATION, "true");
        props.setProperty(Options.PROP_SUBJECT_VALIDATION_TYPE, "None");
        o = new Options.Builder(props).build();
        assertEquals(SubjectValidationType.None, o.subjectValidationType());

        // SubjectValidationType.get direct coverage
        assertEquals(SubjectValidationType.None, SubjectValidationType.get("none"));
        assertEquals(SubjectValidationType.Lenient, SubjectValidationType.get("Lenient"));
        assertEquals(SubjectValidationType.Strict, SubjectValidationType.get("STRICT"));
        assertEquals(SubjectValidationType.Lenient, SubjectValidationType.get(null));
        assertEquals(SubjectValidationType.Lenient, SubjectValidationType.get("garbage"));

        o = new Options.Builder().build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());

        o = new Options.Builder().noSubjectValidation().build();
        assertEquals(SubjectValidationType.None, o.subjectValidationType());

        o = new Options.Builder().strictSubjectValidation().build();
        assertEquals(SubjectValidationType.Strict, o.subjectValidationType());

        // Builder.subjectValidationType — all three values plus null reset
        o = new Options.Builder().subjectValidationType(SubjectValidationType.None).build();
        assertEquals(SubjectValidationType.None, o.subjectValidationType());

        o = new Options.Builder().subjectValidationType(SubjectValidationType.Lenient).build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());

        o = new Options.Builder().subjectValidationType(SubjectValidationType.Strict).build();
        assertEquals(SubjectValidationType.Strict, o.subjectValidationType());

        // null resets to Lenient
        o = new Options.Builder().subjectValidationType(SubjectValidationType.Strict)
            .subjectValidationType(null).build();
        assertEquals(SubjectValidationType.Lenient, o.subjectValidationType());
    }

    @Test
    public void testReconnectDelayBehavior() {
        // default
        Options o = new Options.Builder().build();
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, o.reconnectDelayBehavior());

        // builder set explicitly
        o = new Options.Builder().reconnectDelayBehavior(ReconnectDelayBehavior.BeforeSubsequentRounds).build();
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, o.reconnectDelayBehavior());

        o = new Options.Builder().reconnectDelayBehavior(ReconnectDelayBehavior.BeforeAllRounds).build();
        assertEquals(ReconnectDelayBehavior.BeforeAllRounds, o.reconnectDelayBehavior());

        // null resets to BeforeSubsequentRounds (default)
        o = new Options.Builder().reconnectDelayBehavior(ReconnectDelayBehavior.BeforeAllRounds)
            .reconnectDelayBehavior(null).build();
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, o.reconnectDelayBehavior());

        // via properties — case-insensitive enum name match
        Properties props = new Properties();
        o = new Options.Builder(props).build();
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, o.reconnectDelayBehavior());

        props.clear();
        props.setProperty(Options.PROP_RECONNECT_DELAY_BEHAVIOR, "BeforeSubsequentRounds");
        o = new Options.Builder(props).build();
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, o.reconnectDelayBehavior());

        props.clear();
        props.setProperty(Options.PROP_RECONNECT_DELAY_BEHAVIOR, "BeforeAllRounds");
        o = new Options.Builder(props).build();
        assertEquals(ReconnectDelayBehavior.BeforeAllRounds, o.reconnectDelayBehavior());

        props.clear();
        props.setProperty(Options.PROP_RECONNECT_DELAY_BEHAVIOR, "beforeallrounds");
        o = new Options.Builder(props).build();
        assertEquals(ReconnectDelayBehavior.BeforeAllRounds, o.reconnectDelayBehavior());

        props.clear();
        props.setProperty(Options.PROP_RECONNECT_DELAY_BEHAVIOR, "BEFOREALLROUNDS");
        o = new Options.Builder(props).build();
        assertEquals(ReconnectDelayBehavior.BeforeAllRounds, o.reconnectDelayBehavior());

        // unrecognized value falls back to BeforeSubsequentRounds (default)
        props.clear();
        props.setProperty(Options.PROP_RECONNECT_DELAY_BEHAVIOR, "garbage");
        o = new Options.Builder(props).build();
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, o.reconnectDelayBehavior());

        // ReconnectDelayBehavior.get direct coverage
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, ReconnectDelayBehavior.get("beforesubsequentrounds"));
        assertEquals(ReconnectDelayBehavior.BeforeAllRounds, ReconnectDelayBehavior.get("BEFOREALLROUNDS"));
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, ReconnectDelayBehavior.get(null));
        assertEquals(ReconnectDelayBehavior.BeforeSubsequentRounds, ReconnectDelayBehavior.get("garbage"));
    }

    @Test
    public void testPropertyErrorListener() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_ERROR_LISTENER, ListenerForTesting.class.getCanonicalName());

        Options o = new Options.Builder(props).build();
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertNotNull(o.getErrorListener(), "property error listener");

        o.getErrorListener().errorOccurred(null, "bad subject");
        assertEquals(1, ((ListenerForTesting) o.getErrorListener()).getCount(), "property error listener class");
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testPropertyConnectionListeners() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_CONNECTION_CB, ListenerForTesting.class.getCanonicalName());

        Options o = new Options.Builder(props).build();
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertNotNull(o.getConnectionListener(), "property connection listener");

        o.getConnectionListener().connectionEvent(null, Events.DISCONNECTED);
        o.getConnectionListener().connectionEvent(null, Events.RECONNECTED);
        o.getConnectionListener().connectionEvent(null, Events.CLOSED);

        assertEquals(3, ((ListenerForTesting) o.getConnectionListener()).getCount(), "property connect listener class");
    }

    @Test
    public void testPropertyStatisticsCollector() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_STATISTICS_COLLECTOR, CoverageStatisticsCollector.class.getCanonicalName());

        Options o = new Options.Builder(props).build();
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type

        StatisticsCollector stats = o.getStatisticsCollector();
        assertNotNull(stats);

        stats.incrementOut(42);
        assertEquals(1, stats.getOutMsgs());
        assertEquals(42, stats.getOutBytes());
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testStatisticsCoverage() {
        validateStatisticsCollector(new NatsStatistics());

        StatisticsCollector stats = new NoOpStatistics();
        stats.setAdvancedTracking(true);
        stats.incrementPingCount();
        stats.incrementReconnects();
        stats.incrementDroppedCount();
        stats.incrementOkCount();
        stats.incrementErrCount();
        stats.incrementExceptionCount();
        stats.incrementRequestsSent();
        stats.incrementRepliesReceived();
        stats.incrementDuplicateRepliesReceived();
        stats.incrementOrphanRepliesReceived();
        stats.incrementInMsgs();
        stats.incrementOutMsgs();
        stats.incrementInBytes(42);
        stats.incrementOutBytes(73);
        stats.incrementIn(42);
        stats.incrementOut(73);
        stats.incrementFlushCounter();
        stats.incrementOutstandingRequests();
        stats.decrementOutstandingRequests();
        stats.registerRead(142);
        stats.registerWrite(173);
        validateStatisticsCollector(stats);
    }

    private static void validateStatisticsCollector(StatisticsCollector stats) {
        assertEquals(0, stats.getPings());
        assertEquals(0, stats.getReconnects());
        assertEquals(0, stats.getDroppedCount());
        assertEquals(0, stats.getOKs());
        assertEquals(0, stats.getErrs());
        assertEquals(0, stats.getExceptions());
        assertEquals(0, stats.getRequestsSent());
        assertEquals(0, stats.getRepliesReceived());
        assertEquals(0, stats.getDuplicateRepliesReceived());
        assertEquals(0, stats.getOrphanRepliesReceived());
        assertEquals(0, stats.getInMsgs());
        assertEquals(0, stats.getOutMsgs());
        assertEquals(0, stats.getInBytes());
        assertEquals(0, stats.getOutBytes());
        assertEquals(0, stats.getFlushCounter());
        assertEquals(0, stats.getOutstandingRequests());
    }

    @Test
    public void testChainOverridesProperties() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_TOKEN, "token");
        props.setProperty(Options.PROP_CONNECTION_NAME, "name");

        Options o = new Options.Builder(props).connectionName("newname").build();
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type
        assertArrayEquals("token".toCharArray(), o.getTokenChars(), "property token");
        assertEquals("newname", o.getConnectionName(), "property connection name");
    }

    @Test
    public void testDefaultConnectOptions() {
        Options o = new Options.Builder().build();
        String expected = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
            + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"echo\":true,\"headers\":true,\"no_responders\":true}";
        assertEquals(expected, o.buildProtocolConnectOptionsString("nats://localhost:4222", false, null).toString(), "default connect options");
    }

    @Test
    public void testNonDefaultConnectOptions() {
        Options o = new Options.Builder().noNoResponders().noHeaders().noEcho().pedantic().verbose().build();
        String expected = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
            + ",\"protocol\":1,\"verbose\":true,\"pedantic\":true,\"tls_required\":false,\"echo\":false,\"headers\":false,\"no_responders\":false}";
        assertEquals(expected, o.buildProtocolConnectOptionsString("nats://localhost:4222", false, null).toString(), "non default connect options");
    }

    @Test
    public void testConnectOptionsWithNameAndContext() throws Exception {
        SSLContext ctx = SslTestingHelper.createTestSSLContext();
        Options o = new Options.Builder().sslContext(ctx).connectionName("c1").build();
        String expected = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\",\"name\":\"c1\""
            + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":true,\"echo\":true,\"headers\":true,\"no_responders\":true}";
        assertEquals(expected, o.buildProtocolConnectOptionsString("nats://localhost:4222", false, null).toString(), "default connect options");
    }

    @Test
    public void testConnectOptionsWithTheTlsOfTheConnection() throws Exception {
        // a connection can use TLS without a context in its options, when a url from its server pool turned TLS on,
        // so it says whether it requires TLS; the overloads without the flag take it from the options
        NatsUri uri = new NatsUri("nats://localhost:4222");
        Options plain = new Options.Builder().build();
        Options secure = new Options.Builder().sslContext(SslTestingHelper.createTestSSLContext()).build();
        assertTrue(plain.buildProtocolConnectOptionsString(uri, false, null).toString().contains("\"tls_required\":false"));
        assertTrue(plain.buildProtocolConnectOptionsString(uri, false, null, true).toString().contains("\"tls_required\":true"));
        assertTrue(secure.buildProtocolConnectOptionsString(uri, false, null).toString().contains("\"tls_required\":true"));
        assertTrue(secure.buildProtocolConnectOptionsString(uri, false, null, false).toString().contains("\"tls_required\":false"));
        assertEquals(plain.buildProtocolConnectOptionsString(uri, true, null).toString(),
            plain.buildProtocolConnectOptionsString(uri, true, null, false).toString());
    }

    @Test
    public void testAuthConnectOptions() {
        Options o = new Options.Builder().userInfo("hello".toCharArray(), "world".toCharArray()).build();
        String expectedNoAuth = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
            + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"echo\":true,\"headers\":true,\"no_responders\":true}";
        String expectedWithAuth = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
            + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"echo\":true,\"headers\":true,\"no_responders\":true"
            + ",\"user\":\"hello\",\"pass\":\"world\"}";
        assertEquals(expectedNoAuth, o.buildProtocolConnectOptionsString("nats://localhost:4222", false, null).toString(), "no auth connect options");
        assertEquals(expectedWithAuth, o.buildProtocolConnectOptionsString("nats://localhost:4222", true, null).toString(), "auth connect options");
    }
    /*
    expected: <{"lang":"java","version":"2.8.0","protocol":1,"verbose":false,"pedantic":false,"tls_required":false,"echo":true}>
    but was: <{"lang":"java","version":"2.8.0","protocol":1,"verbose":false,"pedantic":false,"tls_required":false,"echo":true,"headers":true}>
     */

    @Test
    public void testNKeyConnectOptions() throws Exception {
        AuthHandlerForTesting th = new AuthHandlerForTesting();
        byte[] nonce = "abcdefg".getBytes(StandardCharsets.UTF_8);
        String sig = base64UrlEncodeToString(th.sign(nonce));

        Options o = new Options.Builder().authHandler(th).build();
        String expectedNoAuth = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
            + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"echo\":true,\"headers\":true,\"no_responders\":true}";
        String expectedWithAuth = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
            + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"echo\":true,\"headers\":true"
            + ",\"no_responders\":true,\"nkey\":\""+new String(th.getID())+"\",\"sig\":\""+sig+"\",\"jwt\":\"\"}";
        assertEquals(expectedNoAuth, o.buildProtocolConnectOptionsString("nats://localhost:4222", false, nonce).toString(), "no auth connect options");
        assertEquals(expectedWithAuth, o.buildProtocolConnectOptionsString("nats://localhost:4222", true, nonce).toString(), "auth connect options");
    }

    // Test for auth handler from nkey, option JWT and user info
    @Test
    public void testNKeyJWTAndUserInfoOptions() throws Exception {
        // "jwt" is encoded from:
        // Header:    {"alg":"HS256"}
        // Payload:   {"jti":"","iat":2000000000,"iss":"","name":"user_jwt","sub":"","nats":{"pub":{"deny":[">"]},
        //            "sub":{"deny":[">"]},"subs":-1,"data":-1,"payload":-1,"type":"user","version":2}}
        String jwt = "eyJhbGciOiJIUzI1NiJ9.eyJqdGkiOiIiLCJpYXQiOjIwMDAwMDAwMDAsImlzcyI6IiIsIm5hbWUiOiJ1c2VyX2p3"
                + "dCIsInN1YiI6IiIsIm5hdHMiOnsicHViIjp7ImRlbnkiOlsiPiJdfSwic3ViIjp7ImRlbnkiOlsiPiJdfSwic3VicyI6LTEsImRh"
                + "dGEiOi0xLCJwYXlsb2FkIjotMSwidHlwZSI6InVzZXIiLCJ2ZXJzaW9uIjoyfX0";
        NKey nkey = NKey.createUser(null);
        String username = "username";
        String password = "password";
        AuthHandlerForTesting th = new AuthHandlerForTesting(nkey, jwt.toCharArray());
        byte[] nonce = "abcdefg".getBytes(StandardCharsets.UTF_8);
        String sig = Base64.getUrlEncoder().withoutPadding().encodeToString(th.sign(nonce));

        // Assert that no auth and user info is given
        Options options = new Options.Builder().authHandler(th)
                .userInfo(username.toCharArray(), password.toCharArray()).build();
        String expectedWithoutAuth = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
                + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"echo\":true,"
                + "\"headers\":true,\"no_responders\":true}";
        String actualWithoutAuth = options
                .buildProtocolConnectOptionsString("nats://localhost:4222", false, nonce).toString();
        assertEquals(expectedWithoutAuth, actualWithoutAuth);

        // Assert that auth and user info is given via options
        String expectedWithAuth = "{\"lang\":\"java\",\"version\":\"" + Nats.CLIENT_VERSION + "\""
                + ",\"protocol\":1,\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"echo\":true,"
                + "\"headers\":true,\"no_responders\":true,\"nkey\":\"" + new String(th.getID()) + "\",\"sig\":\""
                + sig + "\",\"jwt\":\"" + jwt + "\",\"user\":\"" + username + "\",\"pass\":\"" + password + "\"}";
        String actualWithAuthInOptions = options
                .buildProtocolConnectOptionsString("nats://localhost:4222", true, nonce).toString();
        assertEquals(expectedWithAuth, actualWithAuthInOptions);

        // Assert that auth is given via options and user info is given via server URI
        Options optionsWithoutUserInfo = new Options.Builder().authHandler(th).build();
        String serverUriWithAuth = "nats://" + username + ":" + password + "@localhost:4222";
        String actualWithAuthInServerUri = optionsWithoutUserInfo
                .buildProtocolConnectOptionsString(serverUriWithAuth, true, nonce).toString();
        assertEquals(expectedWithAuth, actualWithAuthInServerUri);
    }


    @Test
    public void testDefaultDataPort() {
        Options o = new Options.Builder().socketWriteTimeout(null).build();
        DataPort dataPort = o.buildDataPort();
        assertNotNull(dataPort);
        assertEquals(Options.DEFAULT_DATA_PORT_TYPE, dataPort.getClass().getCanonicalName(), "old default dataPort");

        o = new Options.Builder().build();
        dataPort = o.buildDataPort();
        assertNotNull(dataPort);
        assertEquals(SocketDataPortWithWriteTimeout.class.getCanonicalName(), dataPort.getClass().getCanonicalName(), "new default dataPort");
    }

    @Test
    public void testPropertyDataPortType() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_DATA_PORT_TYPE, CloseOnUpgradeAttempt.class.getCanonicalName());

        Options o = new Options.Builder(props).build();
        assertFalse(o.isVerbose(), "default verbose"); // One from a different type

        assertEquals(CloseOnUpgradeAttempt.class.getCanonicalName(), o.buildDataPort().getClass().getCanonicalName(),
            "property data port class");
    }

    @Test
    public void testJetStreamProperties() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_INBOX_PREFIX, "custom-inbox-no-dot");
        Options o = new Options.Builder(props).build();
        assertEquals("custom-inbox-no-dot.", o.getInboxPrefix());

        props.setProperty(Options.PROP_INBOX_PREFIX, "custom-inbox-ends-dot.");
        o = new Options.Builder(props).build();
        assertEquals("custom-inbox-ends-dot.", o.getInboxPrefix());
    }

    @Test
    public void testUserPassInURL() {
        String serverURI = "nats://derek:password@localhost:2222";
        Options o = new Options.Builder().server(serverURI).build();

        String connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertTrue(connectString.contains("\"user\":\"derek\""));
        assertTrue(connectString.contains("\"pass\":\"password\""));
        assertFalse(connectString.contains("\"token\":"));
    }

    @Test
    public void testTokenInURL() {
        String serverURI = "nats://alberto@localhost:2222";
        Options o = new Options.Builder().server(serverURI).build();

        String connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertTrue(connectString.contains("\"auth_token\":\"alberto\""));
        assertFalse(connectString.contains("\"user\":"));
        assertFalse(connectString.contains("\"pass\":"));
    }

    @Test
    public void testTokenIsJsonEncodedInConnectOptions() {
        // a token with a quote and a backslash, from the options and from the url, is written as valid JSON
        String token = "to\"k\\en";
        String expected = "\"auth_token\":\"to\\\"k\\\\en\"";
        Options o = new Options.Builder().token(token.toCharArray()).build();
        String connectString = o.buildProtocolConnectOptionsString("nats://localhost:2222", true, null).toString();
        assertTrue(connectString.contains(expected), connectString);

        String serverURI = "nats://to%22k%5Cen@localhost:2222";
        o = new Options.Builder().server(serverURI).build();
        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertTrue(connectString.contains(expected), connectString);
    }

    @Test
    public void testUrlCredentialsReplaceAnNkeyFromTheOptions() throws Exception {
        // credentials in the url being dialed replace an nkey-only auth handler, as nats.go does
        AuthHandlerForTesting th = new AuthHandlerForTesting();
        byte[] nonce = "abcdefg".getBytes(StandardCharsets.UTF_8);
        Options o = new Options.Builder().authHandler(th).build();

        String connectString = o.buildProtocolConnectOptionsString("nats://derek:password@localhost:4222", true, nonce).toString();
        assertTrue(connectString.contains("\"user\":\"derek\""), connectString);
        assertTrue(connectString.contains("\"pass\":\"password\""), connectString);
        assertFalse(connectString.contains("\"nkey\""), connectString);
        assertFalse(connectString.contains("\"sig\""), connectString);
        assertFalse(connectString.contains("\"jwt\""), connectString);

        connectString = o.buildProtocolConnectOptionsString("nats://alberto@localhost:4222", true, nonce).toString();
        assertTrue(connectString.contains("\"auth_token\":\"alberto\""), connectString);
        assertFalse(connectString.contains("\"nkey\""), connectString);

        // without credentials in the url the nkey is sent
        connectString = o.buildProtocolConnectOptionsString("nats://localhost:4222", true, nonce).toString();
        assertTrue(connectString.contains("\"nkey\":\"" + new String(th.getID()) + "\""), connectString);

        // a JWT is still sent, with its nkey and signature, next to the url credentials
        AuthHandlerForTesting jwtHandler = new AuthHandlerForTesting(NKey.createUser(null), "jwt".toCharArray());
        o = new Options.Builder().authHandler(jwtHandler).build();
        connectString = o.buildProtocolConnectOptionsString("nats://derek:password@localhost:4222", true, nonce).toString();
        assertTrue(connectString.contains("\"jwt\":\"jwt\""), connectString);
        assertTrue(connectString.contains("\"nkey\":\"" + new String(jwtHandler.getID()) + "\""), connectString);
        assertTrue(connectString.contains("\"user\":\"derek\""), connectString);
    }

    @Test
    public void testInheritedUserInfoInConnectOptions() throws URISyntaxException {
        Options o = new Options.Builder().build();

        // a discovered server with inherited user info is sent those credentials
        NatsUri discovered = new NatsUri("nats://localhost:4222").withInheritedUserInfo("derek:password");
        String connectString = o.buildProtocolConnectOptionsString(discovered, true, null).toString();
        assertTrue(connectString.contains("\"user\":\"derek\""), connectString);
        assertTrue(connectString.contains("\"pass\":\"password\""), connectString);

        // an inherited token
        connectString = o.buildProtocolConnectOptionsString(discovered.withInheritedUserInfo("alberto"), true, null).toString();
        assertTrue(connectString.contains("\"auth_token\":\"alberto\""), connectString);

        // the uri's own user info wins over inherited user info
        NatsUri own = new NatsUri("nats://own:ownpass@localhost:4222").withInheritedUserInfo("derek:password");
        connectString = o.buildProtocolConnectOptionsString(own, true, null).toString();
        assertTrue(connectString.contains("\"user\":\"own\""), connectString);
        assertFalse(connectString.contains("derek"), connectString);

        // inherited user info wins over the options; the options are the fallback when there is none
        o = new Options.Builder().userInfo("optuser", "optpass").build();
        connectString = o.buildProtocolConnectOptionsString(discovered, true, null).toString();
        assertTrue(connectString.contains("\"user\":\"derek\""), connectString);
        connectString = o.buildProtocolConnectOptionsString(new NatsUri("nats://localhost:4222"), true, null).toString();
        assertTrue(connectString.contains("\"user\":\"optuser\""), connectString);
    }

    @Test
    public void testTlsFirstAsksForTls() throws Exception {
        SSLContext ctx = SslTestingHelper.createTestSSLContext();
        SSLContext originalDefault = SSLContext.getDefault();
        try {
            SSLContext.setDefault(ctx);

            // tls first without any other tls setting selects the default context, the same as secure()
            Options o = new Options.Builder().tlsFirst().build();
            assertTrue(o.isTlsFirst());
            assertTrue(o.isTLSRequired());
            assertEquals(ctx, o.getSslContext());

            // a context from another setting is kept
            SSLContext supplied = SslTestingHelper.createTestSSLContext();
            o = new Options.Builder().tlsFirst().sslContext(supplied).build();
            assertEquals(supplied, o.getSslContext());
            o = new Options.Builder().tlsFirst().opentls().build();
            assertNotNull(o.getSslContext());
            assertNotEquals(ctx, o.getSslContext());
            o = new Options.Builder().server("opentls://localhost").tlsFirst().build();
            assertNotNull(o.getSslContext());
            assertNotEquals(ctx, o.getSslContext());
        }
        finally {
            SSLContext.setDefault(originalDefault);
        }
    }

    @Test
    public void testTokenSupplier() {
        String serverURI = "nats://localhost:2222";
        Options o = new Options.Builder().build();
        String connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertFalse(connectString.contains("\"auth_token\""));

        //noinspection deprecation
        o = new Options.Builder().token((String)null).build();
        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertFalse(connectString.contains("\"auth_token\""));

        //noinspection deprecation
        o = new Options.Builder().token("   ").build();
        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertFalse(connectString.contains("\"auth_token\""));

        o = new Options.Builder().token((char[])null).build();
        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertFalse(connectString.contains("\"auth_token\""));

        o = new Options.Builder().token(new char[0]).build();
        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertFalse(connectString.contains("\"auth_token\""));

        AtomicInteger counter = new AtomicInteger(0);
        Supplier<char[]> tokenSupplier = () -> ("short-lived-token-" + counter.incrementAndGet()).toCharArray();
        o = new Options.Builder().tokenSupplier(tokenSupplier).build();

        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertTrue(connectString.contains("\"auth_token\":\"short-lived-token-1\""));

        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertTrue(connectString.contains("\"auth_token\":\"short-lived-token-2\""));

        Properties properties = new Properties();
        properties.setProperty(PROP_TOKEN_SUPPLIER, TestingDynamicTokenSupplier.class.getCanonicalName());
        o = new Options.Builder().properties(properties).build();

        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertTrue(connectString.contains("\"auth_token\":\"dynamic-token-1\""));

        connectString = o.buildProtocolConnectOptionsString(serverURI, true, null).toString();
        assertTrue(connectString.contains("\"auth_token\":\"dynamic-token-2\""));
    }

    @Test
    public void testThrowOnNoOpts() {
        assertThrows(IllegalArgumentException.class, () -> new Options.Builder((Options) null));
    }

    @Test
    public void testThrowOnNoProps() {
        assertThrows(IllegalArgumentException.class, () -> new Options.Builder((Properties) null));
    }

    @Test
    public void testServerInProperties() {
        Properties props = new Properties();
        props.setProperty(Options.PROP_URL, URL_PROTO_HOST_PORT_8080);
        assertServersAndUnprocessed(false, new Options.Builder(props).build());
    }

    @Test
    public void testServersInProperties() {
        Properties props = new Properties();
        String urls = URL_PROTO_HOST_PORT_8080 + ", " + URL_HOST_PORT_8081;
        props.setProperty(Options.PROP_SERVERS, urls);
        assertServersAndUnprocessed(true, new Options.Builder(props).build());
    }

    @Test
    public void testServers() {
        String[] serverUrls = {URL_PROTO_HOST_PORT_8080, URL_HOST_PORT_8081};
        Options options = new Options.Builder().servers(serverUrls).build();
        assertServersAndUnprocessed(true, options);
    }

    @Test
    public void testServersWithCommas() {
        String serverURLs = URL_PROTO_HOST_PORT_8080 + "," + URL_HOST_PORT_8081;
        assertServersAndUnprocessed(true, new Options.Builder().server(serverURLs).build());
    }

    @Test
    public void testEmptyAndNullStringsInServers() {
        String[] serverUrls = {"", null, URL_PROTO_HOST_PORT_8080, URL_HOST_PORT_8081};
        assertServersAndUnprocessed(true, new Options.Builder().servers(serverUrls).build());
    }

    private void assertServersAndUnprocessed(boolean two, Options o) {
        Collection<URI> servers = o.getServers();
        URI[] serverArray = servers.toArray(new URI[0]);
        List<String> un = o.getUnprocessedServers();

        int size = two ? 2 : 1;
        assertEquals(size, serverArray.length);
        assertEquals(size, un.size());

        assertEquals(URL_PROTO_HOST_PORT_8080, serverArray[0].toString(), "property server");
        assertEquals(URL_PROTO_HOST_PORT_8080, un.get(0), "unprocessed server");

        if (two) {
            assertEquals(URL_PROTO_HOST_PORT_8081, serverArray[1].toString(), "property server");
            assertEquals(URL_HOST_PORT_8081, un.get(1), "unprocessed server");
            assertEquals(URL_PROTO_HOST_PORT_8080 + "," + URL_PROTO_HOST_PORT_8081, NatsUri.join(",", o.getNatsServerUris())); // coverage
        }
    }

    @Test
    public void testBadClassInPropertyConnectionListeners() {
        assertThrows(IllegalArgumentException.class, () -> {
            Properties props = new Properties();
            props.setProperty(Options.PROP_CONNECTION_CB, "foo");
            new Options.Builder(props);
        });
    }

    @Test
    public void testBadClassInPropertyStatisticsCollector() {
        assertThrows(IllegalArgumentException.class, () -> {
            Properties props = new Properties();
            props.setProperty(Options.PROP_STATISTICS_COLLECTOR, "foo");
            new Options.Builder(props);
        });
    }

    @Test
    public void testTokenAndUserThrows() {
        assertThrows(IllegalStateException.class,
            () -> new Options.Builder().token("foo".toCharArray()).userInfo("foo".toCharArray(), "bar".toCharArray()).build());
    }

    @Test
    public void testThrowOnBadServerURI() {
        assertThrows(IllegalArgumentException.class,
            () -> new Options.Builder().server("foo:/bar\\:blammer").build());
    }

    @Test
    public void testThrowOnBadServersURI() {
        assertThrows(IllegalArgumentException.class, () -> {
            String[] serverUrls = {URL_PROTO_HOST_PORT_8080, "foo:/bar\\:blammer"};
            new Options.Builder().servers(serverUrls).build();
        });
    }

    @Test
    public void testSetExecutor() {
        ExecutorService exec = Executors.newCachedThreadPool();
        Options options = new Options.Builder().executor(exec).build();
        assertEquals(exec, options.getExecutor());
    }

    @Test
    public void testDefaultExecutor() throws Exception {
        Options options = new Options.Builder().connectionName("test").build();
        Future<String> future = options.getExecutor().submit(() -> Thread.currentThread().getName());
        String name = future.get(5, TimeUnit.SECONDS);
        assertTrue(name.startsWith("test"));

        options = new Options.Builder().build();
        future = options.getExecutor().submit(() -> Thread.currentThread().getName());
        name = future.get(5, TimeUnit.SECONDS);
        assertTrue(name.startsWith(Options.DEFAULT_THREAD_NAME_PREFIX));
    }

    @Test
    public void testCallbackExecutor() throws ExecutionException, InterruptedException, TimeoutException {
        ThreadFactory threadFactory = r -> new Thread(r, "test");
        Options options = new Options.Builder()
                .callbackThreadFactory(threadFactory)
                .build();
        Future<?> callbackFuture = options.getCallbackExecutor().submit(() -> {
            assertEquals("test", Thread.currentThread().getName());
        });
        callbackFuture.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testConnectExecutor() throws ExecutionException, InterruptedException, TimeoutException {
        ThreadFactory threadFactory = r -> new Thread(r, "test");
        Options options = new Options.Builder()
                .connectThreadFactory(threadFactory)
                .build();
        Future<?> connectFuture = options.getConnectExecutor().submit(() -> {
            assertEquals("test", Thread.currentThread().getName());
        });
        connectFuture.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testReaderExecutor() throws ExecutionException, InterruptedException, TimeoutException {
        ThreadFactory threadFactory = r -> new Thread(r, "test");
        Options options = new Options.Builder()
                .readerThreadFactory(threadFactory)
                .build();
        Future<?> readerFuture = options.getReaderExecutor().submit(() -> {
            assertEquals("test", Thread.currentThread().getName());
        });
        readerFuture.get(5, TimeUnit.SECONDS);

        // copy constructor preserves the factory
        Options copy = new Options.Builder(options).build();
        Future<?> copyFuture = copy.getReaderExecutor().submit(() -> {
            assertEquals("test", Thread.currentThread().getName());
        });
        copyFuture.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testWriterExecutor() throws ExecutionException, InterruptedException, TimeoutException {
        ThreadFactory threadFactory = r -> new Thread(r, "test");
        Options options = new Options.Builder()
                .writerThreadFactory(threadFactory)
                .build();
        Future<?> writerFuture = options.getWriterExecutor().submit(() -> {
            assertEquals("test", Thread.currentThread().getName());
        });
        writerFuture.get(5, TimeUnit.SECONDS);

        // copy constructor preserves the factory
        Options copy = new Options.Builder(options).build();
        Future<?> copyFuture = copy.getWriterExecutor().submit(() -> {
            assertEquals("test", Thread.currentThread().getName());
        });
        copyFuture.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testReaderExecutorService() {
        ExecutorService es = Executors.newCachedThreadPool(r -> new Thread(r, "test"));
        try {
            Options options = new Options.Builder().readerExecutor(es).build();
            // a user supplied executor is used as-is and is not internal (the caller owns its lifecycle)
            assertSame(es, options.getReaderExecutor());
            assertFalse(options.readerExecutorIsInternal());

            // copy constructor preserves the user supplied executor
            Options copy = new Options.Builder(options).build();
            assertSame(es, copy.getReaderExecutor());
            assertFalse(copy.readerExecutorIsInternal());
        }
        finally {
            es.shutdownNow();
        }
    }

    @Test
    public void testWriterExecutorService() {
        ExecutorService es = Executors.newCachedThreadPool(r -> new Thread(r, "test"));
        try {
            Options options = new Options.Builder().writerExecutor(es).build();
            // a user supplied executor is used as-is and is not internal (the caller owns its lifecycle)
            assertSame(es, options.getWriterExecutor());
            assertFalse(options.writerExecutorIsInternal());

            // copy constructor preserves the user supplied executor
            Options copy = new Options.Builder(options).build();
            assertSame(es, copy.getWriterExecutor());
            assertFalse(copy.writerExecutorIsInternal());
        }
        finally {
            es.shutdownNow();
        }
    }

    String[] schemes = new String[]   { "NATS", "unk",  "tls",  "opentls",  "ws",   "wss", "nats"};
    boolean[] secures = new boolean[] { false,  false,  true,   true,       false,  true,  false};
    boolean[] wses = new boolean[]    { false,  false,  false,  false,      true,   true,  false};
    String[] hosts = new String[]     { "host", "1.2.3.4", "[1:2:3:4:5:6:7:8]", null, "nats"};
    boolean[] ips = new boolean[]     { false,  true,      true,           false, false};
    Integer[] ports = new Integer[]   {1122, null};
    String[] userInfos = new String[] {null, "u:p"};

    @Test
    public void testNatsUriUpperCaseSchemeKeepsTheRestOfTheUrl() throws URISyntaxException {
        // only the scheme is lower cased; user info and host that happen to contain the scheme are untouched
        NatsUri nuri = new NatsUri("NATS://NATSUSER:pw@localhost:4222");
        assertEquals("nats", nuri.getScheme());
        assertEquals("NATSUSER:pw", nuri.getUserInfo());
        assertEquals("nats://NATSUSER:pw@localhost:4222", nuri.toString());

        nuri = new NatsUri("TLS://TLSHOST");
        assertEquals("tls", nuri.getScheme());
        assertEquals("TLSHOST", nuri.getHost());
        assertTrue(nuri.isSecure());
    }

    @Test
    public void testNatsUriInheritedUserInfo() throws URISyntaxException {
        NatsUri plain = new NatsUri("nats://localhost:4222");
        assertNull(plain.getInheritedUserInfo());
        assertNull(plain.getConnectUserInfo());

        NatsUri inherited = plain.withInheritedUserInfo("derek:password");
        assertEquals("derek:password", inherited.getInheritedUserInfo());
        assertEquals("derek:password", inherited.getConnectUserInfo());
        // not part of the uri, its string form, equality or hash code
        assertNull(inherited.getUserInfo());
        assertEquals(plain.toString(), inherited.toString());
        assertEquals(plain, inherited);
        assertEquals(plain.hashCode(), inherited.hashCode());

        // the uri's own user info comes first
        NatsUri own = new NatsUri("nats://own:ownpass@localhost:4222").withInheritedUserInfo("derek:password");
        assertEquals("own:ownpass", own.getConnectUserInfo());

        // survives rehosting and a tls host, and can be cleared
        assertEquals("derek:password", inherited.reHost("127.0.0.1").getInheritedUserInfo());
        assertEquals("derek:password", inherited.withTlsHost("localhost").getInheritedUserInfo());
        assertNull(inherited.withInheritedUserInfo(null).getInheritedUserInfo());
    }

    @Test
    public void testNatsUri() throws URISyntaxException {
        for (int e = 0; e < schemes.length; e++) {
            _testNatsUri(e, null);
            if (e > 1) {
                _testNatsUri(-e, schemes[e]);
            }
        }

        //noinspection DataFlowIssue // NatsUri constructor parameters are annotated as @NonNull
        assertThrows(NullPointerException.class, () -> new NatsUri((String)null));

        // coverage
        //noinspection SimplifiableAssertion,ConstantValue
        assertFalse(new NatsUri(Options.DEFAULT_URL).equals(null));
        //noinspection SimplifiableAssertion
        assertFalse(new NatsUri(Options.DEFAULT_URL).equals(new Object()));
    }

    private void _testNatsUri(int e, String nullScheme) throws URISyntaxException {
        String scheme = e < 0 ? null : schemes[e];
        e = Math.abs(e);
        for (int h = 0; h < hosts.length; h++) {
            String host = hosts[h];
            for (Integer port : ports) {
                for (String userInfo : userInfos) {
                    StringBuilder sb = new StringBuilder();
                    String expectedScheme;
                    if (scheme == null) {
                        expectedScheme = nullScheme;
                    }
                    else {
                        expectedScheme = scheme;
                        sb.append(scheme).append("://");
                    }
                    if (userInfo != null) {
                        sb.append(userInfo).append("@");
                    }
                    if (host != null) {
                        sb.append(host);
                    }
                    int expectedPort;
                    if (port == null) {
                        expectedPort = DEFAULT_PORT;
                    }
                    else {
                        expectedPort = port;
                        sb.append(":").append(port);
                    }
                    if (host == null || "unk".equals(scheme)) {
                        assertThrows(URISyntaxException.class, () -> new NatsUri(sb.toString()));
                    }
                    else {
                        NatsUri uri1 = scheme == null ? new NatsUri(sb.toString(), nullScheme) : new NatsUri(sb.toString());
                        NatsUri uri2 = new NatsUri(uri1.getUri());
                        assertEquals(uri1, uri2);
                        checkCreate(uri1, secures[e], wses[e], ips[h], expectedScheme, host, expectedPort, userInfo);
                        checkCreate(uri2, secures[e], wses[e], ips[h], expectedScheme, host, expectedPort, userInfo);
                    }
                }
            }
        }
    }

    private static void checkCreate(NatsUri uri, boolean secure, boolean ws, boolean ip, String scheme, String host, int port, String userInfo) throws URISyntaxException {
        scheme = scheme.toLowerCase();
        assertEquals(secure, uri.isSecure());
        assertEquals(ws, uri.isWebsocket());
        assertEquals(scheme, uri.getScheme());
        assertEquals(host, uri.getHost());
        assertEquals(port, uri.getPort());
        assertEquals(userInfo, uri.getUserInfo());
        String expectedUri = userInfo == null
            ? scheme + "://" + host + ":" + port
            : scheme + "://" + userInfo + "@" + host + ":" + port;
        assertEquals(expectedUri, uri.toString());
        expectedUri = userInfo == null
            ? scheme + "://rehost:" + port
            : scheme + "://" + userInfo + "@rehost:" + port;
        assertEquals(expectedUri, uri.reHost("rehost").toString());
        assertEquals(ip, uri.hostIsIpAddress());
    }


    @Test
    public void testNatsUriDiscoveredHostPort() throws URISyntaxException {
        // ADR-40, the form of a connect_urls entry. nats-server writes host:port, an IPv6 address in brackets.
        // User info is dropped. An entry with a scheme is not used, not even its host and port. An entry that does
        // not parse as host:port, or whose port is out of range, is not used. Many of the forms are those an audit
        // wrote to confuse a url parser; ServerInfo trims an entry before it gets here, so the forms are untrimmed
        String[][] used = {
            {"h:4222", "h:4222"},
            {"127.0.0.1:4222", "127.0.0.1:4222"},
            {"[::1]:4222", "[::1]:4222"},
            {"[1:2:3:4:5:6:7:8]:4222", "[1:2:3:4:5:6:7:8]:4222"},
            {"[fe80::1%25eth0]:4222", "[fe80::1%25eth0]:4222"},
            {"localhost:4222", "localhost:4222"},
            {"a.b.c.d.e:1", "a.b.c.d.e:1"},
            {"h:65535", "h:65535"},
            {"h:04222", "h:4222"},
            {"h:000001", "h:1"},
            {"Host.Example.COM:1", "Host.Example.COM:1"}, // the host is kept as written
            {"host.:4222", "host.:4222"},
            {"h-1.x:4222", "h-1.x:4222"},
            {"u@h:4222", "h:4222"},
            {"u:p@h:4222", "h:4222"},
            {"@h:4222", "h:4222"},
            {"a@b@h:4222", "h:4222"},
            {"host\u0000@host:4222", "host:4222"},
            // numeric host forms that are not a dotted quad are hostnames in this revision of the ADR
            {"0x7f000001:4222", "0x7f000001:4222"},
            {"2130706433:4222", "2130706433:4222"},
        };
        for (String[] u : used) {
            assertEquals(u[1], NatsUri.discoveredHostPort(u[0]), shown(u[0]));
        }

        String scheme = "the entry carries a scheme";
        String notHostPort = "the entry does not parse as host:port";
        String port = "the port is not between 1 and 65535";
        String[][] skipped = {
            {"nats://h:4222", scheme},
            {"tls://h:4222", scheme},
            {"ws://h:4222", scheme},
            {"wss://h:4222", scheme},
            {"WS://h:4222", scheme},
            {"Nats://h:4222", scheme},
            {"ws://u:p@h:4222", scheme},
            {"ws://127.0.0.1:1@evil.test:2", scheme},
            {"%77s://h:4222", scheme},
            {"w\u0001s://h:4222", scheme},
            {"na\tts://h:4222", scheme},
            {"\u00A0ws://h:4222", scheme},
            {"ws://h:4222/path", scheme},
            {"h", notHostPort},
            {"h:", notHostPort},
            {":4222", notHostPort},
            {"u@:4222", notHostPort},
            {"h:abc", notHostPort},
            {"h:+1", notHostPort},
            {"h:-1", notHostPort},
            {"h:\u0661", notHostPort}, // an Arabic-Indic digit
            {"h:4222\u0000", notHostPort},
            {"h:4222/", notHostPort},
            {"h:4222?", notHostPort},
            {"h:4222#", notHostPort},
            {"h:4222:4223", notHostPort},
            {"h/path:4222", notHostPort},
            {"h?x=1:4222", notHostPort},
            {"h#f:4222", notHostPort},
            {"h :4222", notHostPort},
            {"h_x:4222", notHostPort},
            {"-h:4222", notHostPort},
            {"h-:4222", notHostPort},
            {"h%40x:4222", notHostPort},
            {"\uFEFFh:4222", notHostPort},
            {"::1:4222", notHostPort},
            {"[::1]", notHostPort},
            {"[::1]:x", notHostPort},
            {"[::1]:4222:1", notHostPort},
            {"[]:4222", notHostPort},
            {"[x]:4222", notHostPort},
            {"127.1:4222", notHostPort},
            {"1.2.3:4222", notHostPort},
            {"999.1.1.1:4222", notHostPort},
            {"1.1.1.1.1:4222", notHostPort},
            {"ws:h:4222", notHostPort},
            {"ws:/h:4222", notHostPort},
            {"ws:\t//h:4222", notHostPort},
            {"//h:4222", notHostPort},
            {"///h:4222", notHostPort},
            {"h:0", port},
            {"h:65536", port},
            {"h:99999", port},
            {"h:4294971518", port}, // 65535 + 2^32: not a port by overflow either
        };
        for (String[] k : skipped) {
            URISyntaxException e = assertThrows(URISyntaxException.class, () -> NatsUri.discoveredHostPort(k[0]), shown(k[0]));
            assertEquals(k[1], e.getReason(), shown(k[0]));
            assertEquals(k[0], e.getInput(), shown(k[0]));
        }
    }

    private static String shown(String entry) {
        StringBuilder sb = new StringBuilder();
        for (char c : entry.toCharArray()) {
            if (c < 0x20 || c > 0x7e) {
                sb.append(String.format("\\u%04x", (int) c));
            }
            else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    @Test
    public void testNuriRehost() throws URISyntaxException {
        NatsUri nuri = new NatsUri("nats://host:80");
        assertEquals("nats://rehost:80", nuri.reHost("rehost").toString());
        assertEquals("nats://1.2.3.4:80", nuri.reHost("1.2.3.4").toString());
        assertEquals("nats://[1:2:3:4:5:6:7:8]:80", nuri.reHost("[1:2:3:4:5:6:7:8]").toString());
        assertEquals("nats://[1:2:3:4:5:6:7:8]:80", nuri.reHost("1:2:3:4:5:6:7:8").toString());
    }

    @Test
    public void testReconnectDelayHandler() {
        ReconnectDelayHandler rdh = l -> Duration.ofSeconds(l * 2);

        Options o = new Options.Builder().reconnectDelayHandler(rdh).build();
        ReconnectDelayHandler rdhO = o.getReconnectDelayHandler();

        assertNotNull(rdhO);
        assertEquals(10, rdhO.getWaitTime(5).getSeconds());

        // PROP_RECONNECT_DELAY_HANDLER_CLASS — instantiate by class name
        Properties props = new Properties();
        props.setProperty(Options.PROP_RECONNECT_DELAY_HANDLER_CLASS,
            "io.nats.client.utils.CoverageReconnectDelayHandler");
        o = new Options.Builder(props).build();
        rdhO = o.getReconnectDelayHandler();
        assertNotNull(rdhO);
        assertInstanceOf(io.nats.client.utils.CoverageReconnectDelayHandler.class, rdhO);
        assertEquals(7, rdhO.getWaitTime(7).toMillis());

        // bad classname surfaces as IllegalArgumentException at build time
        Properties badProps = new Properties();
        badProps.setProperty(Options.PROP_RECONNECT_DELAY_HANDLER_CLASS, "does.not.Exist");
        assertThrows(IllegalArgumentException.class, () -> new Options.Builder(badProps).build());
    }

    @Test
    public void testReconnectToServerHandler() {
        ReconnectToServerHandler handler = context -> null;
        Options o = new Options.Builder().reconnectToServerHandler(handler).build();
        assertSame(handler, o.getReconnectToServerHandler());
        assertSame(handler, new Options.Builder(o).build().getReconnectToServerHandler());
        assertNull(new Options.Builder().build().getReconnectToServerHandler());

        // the property loads a handler class, with or without the prefix
        assertEquals("io.nats.client.reconnect.to.server.handler.class", Options.PROP_RECONNECT_TO_SERVER_HANDLER_CLASS);
        for (String key : new String[]{Options.PROP_RECONNECT_TO_SERVER_HANDLER_CLASS, "reconnect.to.server.handler.class"}) {
            Properties props = new Properties();
            props.setProperty(key, "io.nats.client.utils.CoverageReconnectToServerHandler");
            o = new Options.Builder(props).build();
            assertInstanceOf(io.nats.client.utils.CoverageReconnectToServerHandler.class, o.getReconnectToServerHandler());
        }

        Properties badProps = new Properties();
        badProps.setProperty(Options.PROP_RECONNECT_TO_SERVER_HANDLER_CLASS, "does.not.Exist");
        assertThrows(IllegalArgumentException.class, () -> new Options.Builder(badProps).build());
    }

    /** a subclass of the client's pool, public with a public no-arg constructor so that a property can name it */
    public static class CoverageNatsServerPool extends NatsServerPool {
    }

    @Test
    public void testAReconnectToServerHandlerNeedsANatsServerPool() {
        ReconnectToServerHandler handler = context -> null;
        String handlerClass = "io.nats.client.utils.CoverageReconnectToServerHandler";
        String otherPool = "io.nats.client.utils.CoverageServerPool";

        // refused with any other pool, set by the builder, by the properties, or one each way
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> new Options.Builder()
            .reconnectToServerHandler(handler).serverPool(new CoverageServerPool()).build());
        assertEquals("A reconnect-to-server handler needs a server pool that is a NatsServerPool, and " + otherPool
            + " is not. Extend NatsServerPool, or remove the handler and pick the servers in the pool itself.",
            e.getMessage());

        Properties both = new Properties();
        both.setProperty(Options.PROP_RECONNECT_TO_SERVER_HANDLER_CLASS, handlerClass);
        both.setProperty(Options.PROP_SERVERS_POOL_IMPLEMENTATION_CLASS, otherPool);
        assertThrows(IllegalStateException.class, () -> new Options.Builder(both).build());

        Properties poolOnly = new Properties();
        poolOnly.setProperty(Options.PROP_SERVERS_POOL_IMPLEMENTATION_CLASS_PREFERRED, otherPool);
        assertThrows(IllegalStateException.class, () -> new Options.Builder(poolOnly).reconnectToServerHandler(handler).build());

        Properties handlerOnly = new Properties();
        handlerOnly.setProperty(Options.PROP_RECONNECT_TO_SERVER_HANDLER_CLASS, handlerClass);
        assertThrows(IllegalStateException.class, () -> new Options.Builder(handlerOnly)
            .serverPool(new CoverageServerPool()).build());

        // accepted with a NatsServerPool and with a subclass of it, by the builder and by the property
        for (NatsServerPool pool : new NatsServerPool[]{new NatsServerPool(), new CoverageNatsServerPool()}) {
            Options o = new Options.Builder().reconnectToServerHandler(handler).serverPool(pool).build();
            assertSame(pool, o.getServerPool());
            assertSame(handler, o.getReconnectToServerHandler());
            assertSame(pool, new Options.Builder(o).build().getServerPool());

            both.setProperty(Options.PROP_SERVERS_POOL_IMPLEMENTATION_CLASS, pool.getClass().getName());
            o = new Options.Builder(both).build();
            assertEquals(pool.getClass(), o.getServerPool().getClass());
            assertEquals(handlerClass, o.getReconnectToServerHandler().getClass().getName());
        }

        // any pool is fine without a handler
        assertNotNull(new Options.Builder().serverPool(new CoverageServerPool()).build());
    }

    @Test
    public void testInboxPrefixCoverage() {
        Options o = new Options.Builder().inboxPrefix("foo").build();
        assertEquals("foo.", o.getInboxPrefix());
        o = new Options.Builder().inboxPrefix("foo.").build();
        assertEquals("foo.", o.getInboxPrefix());
    }

    @Test
    public void testSslContextIsProvided() throws Exception {
        Options o = new Options.Builder().server("localhost").build();
        assertNull(o.getSslContext());
        o = new Options.Builder().server("ws://localhost").build();
        assertNull(o.getSslContext());
        o = new Options.Builder().server("localhost").build();
        assertNull(o.getSslContext());
        o = new Options.Builder().server("tls://localhost").build();
        assertNotNull(o.getSslContext());
        o = new Options.Builder().server("wss://localhost").build();
        assertNotNull(o.getSslContext());
        o = new Options.Builder().server("opentls://localhost").build();
        assertNotNull(o.getSslContext());
        o = new Options.Builder().server("nats://localhost,tls://localhost").build();
        assertNotNull(o.getSslContext());
        o = new Options.Builder().server("nats://localhost,opentls://localhost").build();
        assertNotNull(o.getSslContext());
        o = new Options.Builder().server("opentls://one,opentls://two").build();
        assertNotNull(o.getSslContext());

        // a bootstrap list cannot mix opentls with tls or wss: one context serves every server
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("tls://localhost,opentls://localhost").build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("opentls://localhost,tls://localhost").build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("wss://localhost,opentls://localhost").build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().servers(new String[]{"nats://a", "tls://b", "opentls://c"}).build());

        // both explicit flags are a mix too, by builder or by properties
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("localhost").secure().opentls().build());
        Properties both = new Properties();
        both.setProperty(Options.PROP_SECURE, "true");
        both.setProperty(Options.PROP_OPENTLS, "true");
        assertThrows(IllegalStateException.class, () -> new Options.Builder(both).build());

        // one explicit choice is not a mix: opentls() with tls urls, secure() with opentls urls, or a provided context
        assertNotNull(new Options.Builder().server("tls://localhost").opentls().build().getSslContext());
        assertNotNull(new Options.Builder().server("opentls://localhost").secure().build().getSslContext());
        assertNotNull(new Options.Builder().server("tls://localhost,opentls://localhost").opentls().build().getSslContext());
        SSLContext ctx = SslTestingHelper.createTestSSLContext();
        assertEquals(ctx, new Options.Builder().server("tls://localhost,opentls://localhost").sslContext(ctx).build().getSslContext());

        // with TLS required, a ws:// server would be reached without TLS: a builder error. nats:// servers are upgraded.
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("wss://a,ws://b").build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("tls://a,ws://b").build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("opentls://a,ws://b").build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("ws://a").secure().build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("ws://a").opentls().build());
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("ws://a").sslContext(ctx).build());
        assertNotNull(new Options.Builder().server("nats://a,tls://b").build().getSslContext());
        assertNotNull(new Options.Builder().server("nats://a").secure().build().getSslContext());
        assertNull(new Options.Builder().server("ws://a,nats://b").build().getSslContext());
    }

    @SuppressWarnings("deprecation")
    @Test
    public void coverageForDeprecated() {
        Options o = new Options.Builder()
            .token("deprecated")
            .build();
        assertEquals("deprecated", o.getToken());
        assertNull(o.getUsername());
        assertNull(o.getPassword());

        o = new Options.Builder()
            .userInfo("user", "pass")
            .build();
        assertEquals("user", o.getUsername());
        assertEquals("pass", o.getPassword());
        assertNull(o.getToken());
    }

    @Test
    public void testHostnameResolveMode() {
        validateHostnameResolveMode(HostnameResolveMode.ResolveToAll, false, false, new Options.Builder().build());
        validateHostnameResolveMode(HostnameResolveMode.ResolveToAll, false, false, new Options.Builder().hostnameResolveMode(HostnameResolveMode.ResolveToAll).build());
        validateHostnameResolveMode(HostnameResolveMode.ResolveToAll, false, false, new Options.Builder().hostnameResolveMode(null).build());
        validateHostnameResolveMode(PROP_HOSTNAME_RESOLVE_MODE, "ResolveToAll", HostnameResolveMode.ResolveToAll, false, false);

        validateHostnameResolveMode(HostnameResolveMode.ResolveToAllIncludeIPV6, false, false, new Options.Builder().hostnameResolveMode(HostnameResolveMode.ResolveToAllIncludeIPV6).build());
        validateHostnameResolveMode(PROP_HOSTNAME_RESOLVE_MODE, "ResolveToAllIncludeIPV6", HostnameResolveMode.ResolveToAllIncludeIPV6, false, false);

        validateHostnameResolveMode(HostnameResolveMode.ResolveToFirstIncludeIPV6, false, false, new Options.Builder().hostnameResolveMode(HostnameResolveMode.ResolveToFirstIncludeIPV6).build());
        validateHostnameResolveMode(PROP_HOSTNAME_RESOLVE_MODE, "ResolveToFirstIncludeIPV6", HostnameResolveMode.ResolveToFirstIncludeIPV6, false, false);

        validateHostnameResolveMode(HostnameResolveMode.ResolveToFirst, false, false, new Options.Builder().hostnameResolveMode(HostnameResolveMode.ResolveToFirst).build());
        validateHostnameResolveMode(PROP_HOSTNAME_RESOLVE_MODE, "ResolveToFirst", HostnameResolveMode.ResolveToFirst, false, false);

        //noinspection deprecation
        validateHostnameResolveMode(HostnameResolveMode.Unresolved, true, false, new Options.Builder().noResolveHostnames().build());
        validateHostnameResolveMode(HostnameResolveMode.Unresolved, true, false, new Options.Builder().hostnameResolveMode(HostnameResolveMode.Unresolved).build());
        validateHostnameResolveMode(PROP_HOSTNAME_RESOLVE_MODE, "Unresolved", HostnameResolveMode.Unresolved, true, false);
        //noinspection deprecation
        validateHostnameResolveMode(PROP_NO_RESOLVE_HOSTNAMES, "true", HostnameResolveMode.Unresolved, true, false);

        //noinspection deprecation
        validateHostnameResolveMode(HostnameResolveMode.HappyEyeballs, false, true, new Options.Builder().enableFastFallback().build());
        validateHostnameResolveMode(HostnameResolveMode.HappyEyeballs, false, true, new Options.Builder().hostnameResolveMode(HostnameResolveMode.HappyEyeballs).build());
        validateHostnameResolveMode(PROP_HOSTNAME_RESOLVE_MODE, "HappyEyeballs", HostnameResolveMode.HappyEyeballs, false, true);
        //noinspection deprecation
        validateHostnameResolveMode(PROP_FAST_FALLBACK, "true", HostnameResolveMode.HappyEyeballs, false, true);

        // these test where multiple properties. Only the PROP_HOSTNAME_RESOLVE_MODE wins
        Properties props = new Properties();
        //noinspection deprecation
        props.setProperty(PROP_FAST_FALLBACK, "true");
        props.setProperty(PROP_HOSTNAME_RESOLVE_MODE, "ResolveToAll");
        Options options = new Options.Builder(props).build();
        assertEquals(HostnameResolveMode.ResolveToAll, options.hostnameResolveMode());
    }

    @Test
    public void testTlsVerifyHostname() {
        assertTrue(new Options.Builder().build().isTlsVerifyHostname());
        assertTrue(new Options.Builder().tlsVerifyHostname(true).build().isTlsVerifyHostname());
        Options options = new Options.Builder().tlsVerifyHostname(false).build();
        assertFalse(options.isTlsVerifyHostname());
        assertFalse(new Options.Builder(options).build().isTlsVerifyHostname());
        Properties props = new Properties();
        props.setProperty(Options.PROP_TLS_VERIFY_HOSTNAME, "true");
        assertTrue(new Options.Builder(props).build().isTlsVerifyHostname());
        props.setProperty(Options.PROP_TLS_VERIFY_HOSTNAME, "false");
        assertFalse(new Options.Builder(props).build().isTlsVerifyHostname());
    }

    @Test
    public void testTlsServerName() throws Exception {
        // ADR-40, certificate verification: the TLS server name of every server. It is a TLS configuration, so it asks
        // for TLS: alone it selects the default context; next to opentls the trust-all context stays; a supplied
        // context stays. Null, empty and blank mean none.
        assertNull(new Options.Builder().build().getTlsServerName());
        assertNull(new Options.Builder().tlsServerName(null).build().getTlsServerName());
        assertNull(new Options.Builder().tlsServerName("").build().getTlsServerName());
        assertNull(new Options.Builder().tlsServerName("  ").build().getTlsServerName());
        assertFalse(new Options.Builder().tlsServerName("  ").build().isTLSRequired());

        Options options = new Options.Builder().tlsServerName(" nats.example.com ").build();
        assertEquals("nats.example.com", options.getTlsServerName());
        assertTrue(options.isTLSRequired());
        assertSame(SSLContext.getDefault(), options.getSslContext());
        assertEquals("nats.example.com", new Options.Builder(options).build().getTlsServerName());

        Properties props = new Properties();
        props.setProperty(Options.PROP_TLS_SERVER_NAME, "x.test");
        Options fromProps = new Options.Builder(props).build();
        assertEquals("x.test", fromProps.getTlsServerName());
        assertTrue(fromProps.isTLSRequired());

        Options open = new Options.Builder().opentls().tlsServerName("x.test").build();
        assertEquals("x.test", open.getTlsServerName());
        assertTrue(open.isTLSRequired());
        assertNotSame(SSLContext.getDefault(), open.getSslContext());

        SSLContext supplied = SSLUtils.createTrustAllTlsContext();
        assertSame(supplied, new Options.Builder().sslContext(supplied).tlsServerName("x.test").build().getSslContext());

        // it asks for TLS, so a ws:// server is refused as under every other setting that asks for TLS
        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("ws://localhost:80").tlsServerName("x.test").build());

        // a hostname, with or without one trailing dot, or an ip address; anything else is a configuration error
        for (String ok : new String[]{"nats", "nats.example.com", "nats.example.com.", "10.0.0.5", "::1", "[::1]", "fe80::1%eth0"}) {
            assertEquals(ok, new Options.Builder().tlsServerName(ok).build().getTlsServerName(), ok);
        }
        for (String bad : new String[]{"nats.example.com:4222", "127.0.0.1:4222", "nats example", "nats/x", "h_x", "-h", "."}) {
            assertThrows(IllegalStateException.class, () -> new Options.Builder().tlsServerName(bad).build(), bad);
        }
    }

    @Test
    public void testBuiltContextsOfferTheHighestTlsVersion() throws Exception {
        // ADR-40, TLS versions: the contexts the client builds are created for TLS, the highest version the JVM
        // supports, so TLS 1.3 is offered where the JVM has it; the floor at TLS 1.2 is set on every connection
        assertEquals("TLS", Options.DEFAULT_SSL_PROTOCOL);
        assertEquals("TLS", SSLUtils.createTrustAllTlsContext().getProtocol());
        assertEquals("TLS", SSLUtils.createSSLContext(null, null, null, null).getProtocol());
    }

    @Test
    public void testNatsUriRedacted() throws URISyntaxException {
        // credentials hidden for logs, events and errors: a password becomes ***, a token as a whole; the rest stays
        String[][] cases = {
            {"nats://u:p@h:4222", "nats://u:***@h:4222"},
            {"nats://token@h:4222", "nats://***@h:4222"},
            {"nats://h:4222", "nats://h:4222"},
            {"nats://al%40ice:p%3Ass@a:4222", "nats://al%40ice:***@a:4222"},
            {"wss://u:p@h:443/path", "wss://u:***@h:443/path"},
            {"tls://u:@h:4222", "tls://u:***@h:4222"},
        };
        for (String[] c : cases) {
            NatsUri nuri = new NatsUri(c[0]);
            assertEquals(c[1], nuri.toRedactedString(), c[0]);
            assertEquals(c[0], nuri.toString(), c[0]); // the string form itself is unchanged
            assertEquals(c[1], NatsUri.redactUrl(c[0]), c[0]);
        }
        // the string is redacted in place, not parsed: the scheme keeps its case, a missing port stays missing, a
        // string that is not a url is left alone unless it has user info in an authority
        assertEquals("NATS://u:***@H", NatsUri.redactUrl("NATS://u:p@H"));
        assertEquals("x://u:***@h/p@th", NatsUri.redactUrl("x://u:p@h/p@th"));
        assertEquals("x://h/p@th", NatsUri.redactUrl("x://h/p@th"));
        // the authority ends at the first of /, ? and #: an @ in a query or fragment is not user info
        assertEquals("nats://host:4222?x=a@b", NatsUri.redactUrl("nats://host:4222?x=a@b"));
        assertEquals("nats://u:***@host:4222?x=a@b", NatsUri.redactUrl("nats://u:p@host:4222?x=a@b"));
        assertEquals("nats://host#f@g", NatsUri.redactUrl("nats://host#f@g"));
        assertEquals("nats://u:***@host#f@g", NatsUri.redactUrl("nats://u:p@host#f@g"));
        assertEquals("nats://u:***@host?q#f@g", NatsUri.redactUrl("nats://u:p@host?q#f@g"));
        assertEquals("not a url", NatsUri.redactUrl("not a url"));
        assertEquals("@", NatsUri.redactUrl("@"));
        assertEquals("x://", NatsUri.redactUrl("x://"));
        // a server url may leave its scheme out: its authority starts at the start of the string
        assertEquals("alice:***@bad host:4222", NatsUri.redactUrl("alice:s3cret@bad host:4222"));
        assertEquals("***@host:4222", NatsUri.redactUrl("token@host:4222"));
        assertEquals("host:4222", NatsUri.redactUrl("host:4222"));
        assertEquals("host:4222/p@th", NatsUri.redactUrl("host:4222/p@th"));
        // a :// further on is not the end of a scheme: a scheme is taken only at the start of the string
        assertEquals("alice:***@bad host:4222/x://y", NatsUri.redactUrl("alice:s3cret@bad host:4222/x://y"));
        assertEquals("nats://u:***@h:4222/x://y", NatsUri.redactUrl("nats://u:p@h:4222/x://y"));
        // a scheme a uri would refuse still ends at its ://: the user info after it is found
        assertEquals("my_scheme://u:***@h:4222", NatsUri.redactUrl("my_scheme://u:secret@h:4222"));
        assertEquals("1nats://u:***@h", NatsUri.redactUrl("1nats://u:secret@h"));
        assertEquals("foo bar://u:***@h", NatsUri.redactUrl("foo bar://u:secret@h"));
        // a server url that does not parse is refused without its credentials in the error or its cause
        IllegalArgumentException bad = assertThrows(IllegalArgumentException.class, () -> new Options.Builder().server("nats://user:secret@bad host:4222"));
        assertFalse(bad.getMessage().contains("secret"), bad.getMessage());
        assertTrue(bad.getMessage().contains("user:***@bad host"), bad.getMessage());
        assertNotNull(bad.getCause());
        assertFalse(String.valueOf(bad.getCause().getMessage()).contains("secret"), bad.getCause().getMessage());
        // and so is one that leaves its scheme out
        bad = assertThrows(IllegalArgumentException.class,
            () -> new Options.Builder().server("alice:s3cret@bad host:4222"));
        assertFalse(bad.getMessage().contains("s3cret"), bad.getMessage());
        assertTrue(bad.getMessage().contains("alice:***@bad host"), bad.getMessage());
        assertNotNull(bad.getCause());
        assertFalse(String.valueOf(bad.getCause().getMessage()).contains("s3cret"), bad.getCause().getMessage());
    }

    @Test
    public void testNatsUriRedactUnparseable() {
        // a url that does not parse is hidden up to its last @: a password may hold a character that ends an authority
        String[][] cases = {
            {"nats://user:abc/def@host:4222", "nats://user:***@host:4222"},
            {"nats://user:pa#ss@host:4222", "nats://user:***@host:4222"},
            {"nats://user:pa?ss@host:4222", "nats://user:***@host:4222"},
            {"nats://user:p@ss@host:4222", "nats://user:***@host:4222"},
            {"user:abc/def@bad host:4222", "user:***@bad host:4222"}, // no scheme: the user info starts at the start
            {"nats://to/ken@host:4222", "nats://***@host:4222"}, // a token, hidden as a whole
            {"alice:s3cret@bad host:4222/x://y", "alice:***@bad host:4222/x://y"},
            {"nats://bad host:4222", "nats://bad host:4222"}, // no @: nothing to hide
            {"foo bar://u:p@ss@h", "foo bar://u:***@h"}, // a scheme a uri would refuse
        };
        for (String[] c : cases) {
            assertEquals(c[1], NatsUri.redactUnparseable(c[0]), c[0]);
        }

        // the error that refuses a server url that does not parse hides its credentials, in its message and its cause
        String[][] refused = {
            {"nats://user:abc/def@host:4222", "abc/def", "user:***@host:4222"},
            {"nats://user:pa#ss@host:4222", "pa#ss", "user:***@host:4222"},
            {"nats://user:pa?ss@host:4222", "pa?ss", "user:***@host:4222"},
            {"nats://user:p@ss@host:4222", "p@ss", "user:***@host:4222"},
            {"nats://to?ken@bad host:4222", "to?ken", "nats://***@bad host:4222"},
        };
        for (String[] c : refused) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new Options.Builder().servers(new String[]{c[0]}), c[0]);
            assertFalse(e.getMessage().contains(c[1]), e.getMessage());
            assertTrue(e.getMessage().contains(c[2]), e.getMessage());
            assertNotNull(e.getCause(), c[0]);
            assertFalse(String.valueOf(e.getCause().getMessage()).contains(c[1]), e.getCause().getMessage());
            assertTrue(String.valueOf(e.getCause().getMessage()).contains(c[2]), e.getCause().getMessage());
        }
    }

    @Test
    public void testNatsUriIsIpAddress() {
        for (String ip : new String[]{"127.0.0.1", "10.0.0.5", "::1", "[::1]", "fe80::1", "[fe80::1%eth0]", "::ffff:10.0.0.5", "2001:db8::1"}) {
            assertTrue(NatsUri.isIpAddress(ip), ip);
        }
        for (String notIp : new String[]{"nats", "nats.example.com", "nats.example.com.", "nats.example.com:4222", "127.0.0.1:4222", "a:b", "1.2.3", "999.1.1.1", "[nats]"}) {
            assertFalse(NatsUri.isIpAddress(notIp), notIp);
        }
    }

    @Test
    public void testIgnoreAuthErrorAbort() {
        // ADR-40, authorization violation: the abort after repeated authorization errors can be switched off
        assertFalse(new Options.Builder().build().isIgnoreAuthErrorAbort());
        Options o = new Options.Builder().ignoreAuthErrorAbort().build();
        assertTrue(o.isIgnoreAuthErrorAbort());
        assertTrue(new Options.Builder(o).build().isIgnoreAuthErrorAbort());
        Properties props = new Properties();
        props.setProperty(Options.PROP_IGNORE_AUTH_ERROR_ABORT, "true");
        assertTrue(new Options.Builder(props).build().isIgnoreAuthErrorAbort());
        props.setProperty(Options.PROP_IGNORE_AUTH_ERROR_ABORT, "false");
        assertFalse(new Options.Builder(props).build().isIgnoreAuthErrorAbort());
    }

    @Test
    public void testReconnectJitterZeroMeansNoJitter() {
        // ADR-40, reconnect process: a jitter of zero, or none, means no jitter; a negative one is refused
        Options o = new Options.Builder().reconnectJitter(Duration.ZERO).reconnectJitterTls(Duration.ZERO).build();
        assertEquals(Duration.ZERO, o.getReconnectJitter());
        assertEquals(Duration.ZERO, o.getReconnectJitterTls());
        o = new Options.Builder().reconnectJitter(null).reconnectJitterTls(null).build();
        assertNull(o.getReconnectJitter());
        assertNull(o.getReconnectJitterTls());
        assertThrows(IllegalArgumentException.class, () -> new Options.Builder().reconnectJitter(Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class, () -> new Options.Builder().reconnectJitterTls(Duration.ofMillis(-1)));
    }

    @Test
    public void testTlsVerifyDiscoveredByIp() throws Exception {
        // ADR-40, the TLS name of a discovered server: the verify-by-ip opt-in. A TLS configuration, so it asks for TLS
        assertFalse(new Options.Builder().build().isTlsVerifyDiscoveredByIp());
        Options options = new Options.Builder().tlsVerifyDiscoveredByIp().build();
        assertTrue(options.isTlsVerifyDiscoveredByIp());
        assertTrue(options.isTLSRequired());
        assertSame(SSLContext.getDefault(), options.getSslContext());
        assertTrue(new Options.Builder(options).build().isTlsVerifyDiscoveredByIp());

        Properties props = new Properties();
        props.setProperty(Options.PROP_TLS_VERIFY_DISCOVERED_BY_IP, "true");
        assertTrue(new Options.Builder(props).build().isTlsVerifyDiscoveredByIp());
        props.setProperty(Options.PROP_TLS_VERIFY_DISCOVERED_BY_IP, "false");
        assertFalse(new Options.Builder(props).build().isTlsVerifyDiscoveredByIp());

        Options open = new Options.Builder().opentls().tlsVerifyDiscoveredByIp().build();
        assertTrue(open.isTLSRequired());
        assertNotSame(SSLContext.getDefault(), open.getSslContext());

        assertThrows(IllegalStateException.class, () -> new Options.Builder().server("ws://localhost:80").tlsVerifyDiscoveredByIp().build());
    }

    @SuppressWarnings("deprecation")
    private void validateHostnameResolveMode(HostnameResolveMode expected,
                                             boolean isNoResolveHostnames, boolean isEnableFastFallback,
                                             Options options)
    {
        assertEquals(expected, options.hostnameResolveMode());
        assertEquals(isNoResolveHostnames, options.isNoResolveHostnames());
        assertEquals(isEnableFastFallback, options.isEnableFastFallback());

        Options copy = new Options.Builder(options).build();
        assertEquals(expected, copy.hostnameResolveMode());
        assertEquals(isNoResolveHostnames, copy.isNoResolveHostnames());
        assertEquals(isEnableFastFallback, copy.isEnableFastFallback());
    }

    private void validateHostnameResolveMode(String key, String value, HostnameResolveMode expected,
                                             boolean isNoResolveHostnames, boolean isEnableFastFallback)
    {
        Properties props = new Properties();
        props.setProperty(key, value);
        validateHostnameResolveMode(expected, isNoResolveHostnames, isEnableFastFallback, new Options.Builder(props).build());
    }

/* These next three require that no default is set anywhere, if another test
    requires SSLContext.setDefault() and runs before these, they will fail. Commenting
    out for now, this can be run manually.

    @Test(expected=NoSuchAlgorithmException.class)
    public void testThrowOnBadContextForSecure() throws Exception {
        try {
            System.setProperty("javax.net.ssl.keyStore", "foo");
            System.setProperty("javax.net.ssl.trustStore", "bar");
            new Options.Builder().secure().build();
            assertFalse(true);
        }
        finally {
            System.clearProperty("javax.net.ssl.keyStore");
            System.clearProperty("javax.net.ssl.trustStore");
        }
    }

    @Test(expected=IllegalStateException.class)
    public void testThrowOnBadContextForTLSUrl() throws Exception {
        try {
            System.setProperty("javax.net.ssl.keyStore", "foo");
            System.setProperty("javax.net.ssl.trustStore", "bar");
            new Options.Builder().server("tls://localhost:4242").build();
            assertFalse(true);
        }
        finally {
            System.clearProperty("javax.net.ssl.keyStore");
            System.clearProperty("javax.net.ssl.trustStore");
        }
    }

    @Test(expected=IllegalArgumentException.class)
    public void testThrowOnBadContextSecureProp() {
        try {
            System.setProperty("javax.net.ssl.keyStore", "foo");
            System.setProperty("javax.net.ssl.trustStore", "bar");

            Properties props = new Properties();
            props.setProperty(Options.PROP_SECURE, "true");
            new Options.Builder(props).build();
            assertFalse(true);
        }
        finally {
            System.clearProperty("javax.net.ssl.keyStore");
            System.clearProperty("javax.net.ssl.trustStore");
        }
    }
    */
}
