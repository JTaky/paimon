/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.gs;

import org.apache.paimon.fs.AsyncPositionOutputStream;
import org.apache.paimon.fs.PositionOutputStream;

import com.google.api.client.googleapis.GoogleUtils;
import com.google.api.client.googleapis.auth.oauth2.GoogleCredential;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.json.jackson2.JacksonFactory;
import com.google.api.services.storage.Storage;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageWriteChannel;
import com.google.cloud.hadoop.gcsio.ObjectWriteConditions;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions;
import com.google.cloud.hadoop.util.ClientRequestHelper;
import com.google.cloud.hadoop.util.HttpTransportFactory;
import com.google.cloud.hadoop.util.RetryHttpInitializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.util.Base64;
import java.util.Collections;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests cancellation through Paimon, the GCS write channel, and the HTTP uploader. */
@Timeout(30)
class GSUploadCancellationTest {
    @Test
    void testHttpWriteTimeout() throws Exception {
        run(false, false);
    }

    @Test
    void testHttpCancellation() throws Exception {
        run(false, true);
    }

    @Test
    void testTlsWriteTimeout() throws Exception {
        run(true, false);
    }

    @Test
    void testTlsCancellation() throws Exception {
        run(true, true);
    }

    private static KeyStore fixtureKeyStore() throws Exception {
        Properties fixture = new Properties();
        try (InputStream resource =
                GSUploadCancellationTest.class.getResourceAsStream("/write-timeout.properties")) {
            fixture.load(resource);
        }
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream decoded =
                new ByteArrayInputStream(
                        Base64.getDecoder().decode(fixture.getProperty("pkcs12")))) {
            store.load(decoded, "changeit".toCharArray());
        }
        return store;
    }

    private static SSLContext ssl() throws Exception {
        KeyStore store = fixtureKeyStore();
        KeyManagerFactory k =
                KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        k.init(store, "changeit".toCharArray());
        TrustManagerFactory t =
                TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        t.init(store);
        SSLContext s = SSLContext.getInstance("TLS");
        s.init(k.getKeyManagers(), t.getTrustManagers(), null);
        return s;
    }

    private static String headers(Socket p) throws Exception {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        int state = 0;
        byte[] end = {13, 10, 13, 10};
        while (state < 4) {
            int c = p.getInputStream().read();
            if (c < 0) {
                throw new EOFException();
            }
            b.write(c);
            state = c == end[state] ? state + 1 : (c == 13 ? 1 : 0);
        }
        return b.toString("UTF-8");
    }

    private static void run(boolean tls, boolean cancel) throws Exception {
        SSLContext ssl = tls ? ssl() : null;
        try (ServerSocket listener =
                tls ? ssl.getServerSocketFactory().createServerSocket() : new ServerSocket()) {
            listener.setReceiveBufferSize(1024);
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            String base =
                    (tls ? "https" : "http") + "://127.0.0.1:" + listener.getLocalPort() + "/";
            CountDownLatch blocked = new CountDownLatch(1),
                    release = new CountDownLatch(1),
                    asyncStopped = new CountDownLatch(1);
            AtomicReference<Throwable> serverFailure = new AtomicReference<>(),
                    callerFailure = new AtomicReference<>();
            AtomicReference<Socket> payload = new AtomicReference<>();
            Thread server =
                    new Thread(
                            () -> {
                                try {
                                    try (Socket init = listener.accept()) {
                                        String h = headers(init);
                                        int len = 0;
                                        for (String line : h.split("\r\n")) {
                                            if (line.toLowerCase(Locale.ROOT)
                                                    .startsWith("content-length:")) {
                                                len =
                                                        Integer.parseInt(
                                                                line.split(":", 2)[1].trim());
                                            }
                                        }
                                        for (int i = 0; i < len; i++) {
                                            if (init.getInputStream().read() < 0) {
                                                throw new EOFException();
                                            }
                                        }
                                        init.getOutputStream()
                                                .write(
                                                        ("HTTP/1.1 200 OK\r\nLocation: "
                                                                        + base
                                                                        + "session\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                                                .getBytes("UTF-8"));
                                        init.getOutputStream().flush();
                                    }
                                    try (Socket p = listener.accept()) {
                                        payload.set(p);
                                        String h = headers(p);
                                        if (!h.startsWith("PUT ")) {
                                            throw new IOException(h);
                                        }
                                        blocked.countDown();
                                        release.await();
                                    }
                                } catch (Throwable e) {
                                    serverFailure.set(e);
                                    blocked.countDown();
                                }
                            },
                            "fake-gcs");
            server.setDaemon(true);
            server.start();
            KeyStore trusted = GoogleUtils.getCertificateTrustStore();
            String alias = "paimon-gs-upload-test-" + UUID.randomUUID();
            HttpTransport transport;
            if (tls) {
                KeyStore fixture = fixtureKeyStore();
                trusted.setCertificateEntry(alias, fixture.getCertificate("localhost"));
            }
            try {
                transport =
                        HttpTransportFactory.createHttpTransport(
                                HttpTransportFactory.HttpTransportType.JAVA_NET,
                                null,
                                cancel ? 10000 : 1000);
            } finally {
                if (tls) {
                    trusted.deleteEntry(alias);
                }
            }

            Storage api =
                    new Storage.Builder(
                                    transport,
                                    new JacksonFactory(),
                                    new RetryHttpInitializer(
                                            new GoogleCredential()
                                                    .setAccessToken("local-test-token"),
                                            "local-stall-test",
                                            cancel ? 10 : 0,
                                            1000,
                                            1000))
                            .setRootUrl(base)
                            .setServicePath("storage/v1/")
                            .setApplicationName("local-stall-test")
                            .build();
            ExecutorService uploads =
                    Executors.newCachedThreadPool(
                            runnable -> {
                                Thread thread = new Thread(runnable, "test-gcs-upload");
                                thread.setDaemon(true);
                                return thread;
                            });
            GoogleCloudStorageWriteChannel channel =
                    new GoogleCloudStorageWriteChannel(
                            uploads,
                            api,
                            new ClientRequestHelper<>(),
                            "test-bucket",
                            "table/bucket-0/data",
                            AsyncWriteChannelOptions.newBuilder()
                                    .setUploadBufferSize(8 * 1024 * 1024)
                                    .build(),
                            ObjectWriteConditions.NONE,
                            Collections.emptyMap());
            channel.initialize();
            PositionOutputStream wrapped =
                    new PositionOutputStream() {
                        long pos;

                        @Override
                        public long getPos() {
                            return pos;
                        }

                        @Override
                        public void flush() {}

                        @Override
                        public void write(byte[] b) throws IOException {
                            write(b, 0, b.length);
                        }

                        @Override
                        public void write(int v) throws IOException {
                            write(new byte[] {(byte) v});
                        }

                        @Override
                        public void write(byte[] b, int off, int len) throws IOException {
                            ByteBuffer buf = ByteBuffer.wrap(b, off, len);
                            while (buf.hasRemaining()) {
                                pos += channel.write(buf);
                            }
                        }

                        @Override
                        public void close() throws IOException {
                            try {
                                channel.close();
                            } finally {
                                asyncStopped.countDown();
                            }
                        }
                    };
            AsyncPositionOutputStream stream = new AsyncPositionOutputStream(wrapped);
            Thread caller =
                    new Thread(
                            () -> {
                                try {
                                    stream.write(new byte[16 * 1024 * 1024]);
                                    stream.close();
                                } catch (Throwable e) {
                                    callerFailure.set(e);
                                }
                            },
                            "paimon-checkpoint-preparation");
            caller.setDaemon(true);
            try {
                caller.start();
                assertThat(blocked.await(5, TimeUnit.SECONDS))
                        .as("Payload request arrived")
                        .isTrue();
                assertThat(serverFailure.get()).as("Fake GCS server failure").isNull();
                if (cancel) {
                    Thread.sleep(150);
                    caller.interrupt();
                }
                caller.join(2500);
                assertThat(caller.isAlive()).as("Checkpoint preparation worker stopped").isFalse();
                assertThat(asyncStopped.await(2500, TimeUnit.MILLISECONDS))
                        .as("Paimon async worker stopped")
                        .isTrue();
                uploads.shutdown();
                assertThat(uploads.awaitTermination(2500, TimeUnit.MILLISECONDS))
                        .as("GCS upload executor terminated")
                        .isTrue();
                assertThat(callerFailure.get())
                        .as("Upload must fail after timeout or cancellation")
                        .isNotNull();
                if (!cancel) {
                    assertThat(callerFailure.get())
                            .hasStackTraceContaining("GCS request write exceeded");
                }
                assertThat(payload.get()).isNotNull();
                assertThat(payload.get().isClosed())
                        .as("Test peer remains open until workers stop")
                        .isFalse();
            } finally {
                release.countDown();
                if (payload.get() != null) {
                    payload.get().close();
                }
                caller.interrupt();
                uploads.shutdownNow();
                transport.shutdown();
                server.join(1000);
                caller.join(1000);
                uploads.awaitTermination(1000, TimeUnit.MILLISECONDS);
            }
        }
    }
}
