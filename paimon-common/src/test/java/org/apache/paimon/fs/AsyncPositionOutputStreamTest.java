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

package org.apache.paimon.fs;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AsyncPositionOutputStreamTest {

    @Test
    public void testCancellationBeforeWorkerStartsClosesOutputOnce() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch occupied = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        AtomicInteger closeCount = new AtomicInteger();
        AtomicReference<Boolean> interruptedDuringClose = new AtomicReference<>();
        executor.submit(
                () -> {
                    occupied.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
        assertThat(occupied.await(5, TimeUnit.SECONDS)).isTrue();
        AsyncPositionOutputStream out =
                new AsyncPositionOutputStream(
                        new ByteArrayPositionOutputStream() {
                            @Override
                            public void close() {
                                closeCount.incrementAndGet();
                                interruptedDuringClose.set(Thread.currentThread().isInterrupted());
                                closed.countDown();
                            }
                        },
                        executor);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller =
                new Thread(
                        () -> {
                            try {
                                out.close();
                            } catch (Throwable e) {
                                failure.set(e);
                            }
                        });
        caller.setDaemon(true);
        try {
            caller.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (caller.getState() != Thread.State.WAITING
                    && caller.isAlive()
                    && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertThat(caller.getState()).isEqualTo(Thread.State.WAITING);
            caller.interrupt();
            caller.join(5000);
            assertThat(caller.isAlive()).isFalse();
            assertThat(failure.get()).hasCauseInstanceOf(InterruptedException.class);
            assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(interruptedDuringClose.get()).isTrue();
            release.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(closeCount.get()).isEqualTo(1);
        } finally {
            release.countDown();
            caller.interrupt();
            executor.shutdownNow();
        }
    }

    @Test
    public void testSocketTimeoutDoesNotInterruptCleanup() throws Exception {
        AtomicReference<Boolean> interruptedDuringClose = new AtomicReference<>();
        AsyncPositionOutputStream out =
                new AsyncPositionOutputStream(
                        new ByteArrayPositionOutputStream() {
                            @Override
                            public void write(byte[] b, int off, int len) throws IOException {
                                throw new SocketTimeoutException("Read timed out");
                            }

                            @Override
                            public void close() {
                                interruptedDuringClose.set(Thread.currentThread().isInterrupted());
                            }
                        });
        out.write(1);
        assertThatThrownBy(out::close).hasRootCauseInstanceOf(SocketTimeoutException.class);
        assertThat(interruptedDuringClose.get()).isFalse();
    }

    @Test
    public void testInterruptedCloseCancelsUploadWorker() throws Exception {
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        AsyncPositionOutputStream out =
                new AsyncPositionOutputStream(
                        new ByteArrayPositionOutputStream() {
                            @Override
                            public void close() throws IOException {
                                closing.countDown();
                                try {
                                    new CountDownLatch(1).await();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new InterruptedIOException("Upload cancelled");
                                } finally {
                                    stopped.countDown();
                                }
                            }
                        });
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller =
                new Thread(
                        () -> {
                            try {
                                out.close();
                            } catch (Throwable e) {
                                failure.set(e);
                            }
                        });
        caller.setDaemon(true);
        try {
            caller.start();
            assertThat(closing.await(5, TimeUnit.SECONDS)).isTrue();
            caller.interrupt();
            caller.join(5000);
            assertThat(caller.isAlive()).isFalse();
            assertThat(failure.get()).hasCauseInstanceOf(InterruptedException.class);
            assertThat(stopped.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            caller.interrupt();
        }
    }

    @Test
    public void testInterruptedFlushPreservesCancellationDuringClose() throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        AtomicReference<Boolean> interruptedDuringClose = new AtomicReference<>();
        AsyncPositionOutputStream out =
                new AsyncPositionOutputStream(
                        new ByteArrayPositionOutputStream() {
                            @Override
                            public void write(byte[] b, int off, int len) throws IOException {
                                writing.countDown();
                                try {
                                    new CountDownLatch(1).await();
                                } catch (InterruptedException e) {
                                    throw new InterruptedIOException("Write cancelled");
                                }
                            }

                            @Override
                            public void close() {
                                interruptedDuringClose.set(Thread.currentThread().isInterrupted());
                                stopped.countDown();
                            }
                        });
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller =
                new Thread(
                        () -> {
                            try {
                                out.write(1);
                                out.flush();
                            } catch (Throwable e) {
                                failure.set(e);
                            }
                        });
        caller.setDaemon(true);
        try {
            caller.start();
            assertThat(writing.await(5, TimeUnit.SECONDS)).isTrue();
            caller.interrupt();
            caller.join(5000);
            assertThat(caller.isAlive()).isFalse();
            assertThat(failure.get()).hasCauseInstanceOf(InterruptedException.class);
            assertThat(stopped.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(interruptedDuringClose.get()).isTrue();
        } finally {
            caller.interrupt();
        }
    }

    @Test
    public void testHugeWriteByteArray() throws IOException {
        ByteArrayPositionOutputStream result = new ByteArrayPositionOutputStream();
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(result);
        int len = 10 * 1024;
        ByteArrayOutputStream expected = new ByteArrayOutputStream(len);
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < len; i++) {
            byte[] bytes = new byte[rnd.nextInt(20)];
            rnd.nextBytes(bytes);
            expected.write(bytes);
            out.write(bytes);
        }
        out.close();

        assertThat(result.out.toByteArray()).isEqualTo(expected.toByteArray());
    }

    @Test
    public void testHugeWriteByte() throws IOException {
        ByteArrayPositionOutputStream result = new ByteArrayPositionOutputStream();
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(result);
        int len = 64 * 1024 + 20;
        ByteArrayOutputStream expected = new ByteArrayOutputStream(len);
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < len; i++) {
            int b = rnd.nextInt();
            expected.write(b);
            out.write(b);
        }
        out.close();

        assertThat(result.out.toByteArray()).isEqualTo(expected.toByteArray());
    }

    @Test
    public void testNormal() throws IOException {
        ByteArrayPositionOutputStream byteOut = new ByteArrayPositionOutputStream();
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(1);
        out.write(new byte[] {2, 3});
        out.write(new byte[] {3, 4, 5}, 1, 1);
        out.close();
        assertThat(byteOut.out.toByteArray()).isEqualTo(new byte[] {1, 2, 3, 4});
    }

    @Test
    public void testGetPos() throws IOException {
        AsyncPositionOutputStream out =
                new AsyncPositionOutputStream(new ByteArrayPositionOutputStream());
        out.write(new byte[] {1, 2, 3});
        assertThat(out.getPos()).isEqualTo(3);
        out.write(new byte[] {5, 6, 7});
        assertThat(out.getPos()).isEqualTo(6);
    }

    @Test
    public void testFlush() throws IOException {
        ByteArrayPositionOutputStream byteOut =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b) throws IOException {
                        try {
                            Thread.sleep(100);
                            super.write(b);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                };
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(new byte[] {1, 2, 3});
        out.write(new byte[] {5, 6, 7});
        out.flush();
        assertThat(byteOut.getPos()).isEqualTo(6);

        out.write(new byte[] {8, 9});

        // test repeat flush
        out.flush();
        out.flush();
        assertThat(byteOut.getPos()).isEqualTo(8);

        out.close();
    }

    @Test
    public void testFlushWithException() throws IOException {
        String msg = "your exception!";
        ByteArrayPositionOutputStream byteOut =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b, int off, int len) {
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                        throw new RuntimeException(msg);
                    }
                };
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(new byte[] {5, 6, 7});
        assertThatThrownBy(out::flush).hasMessage(msg);
    }

    @Test
    public void testClose() throws IOException {
        ByteArrayPositionOutputStream byteOut =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b) throws IOException {
                        try {
                            Thread.sleep(100);
                            super.write(b);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                };
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(new byte[] {1, 2, 3});
        out.write(new byte[] {5, 6, 7});
        out.close();
        assertThat(byteOut.getPos()).isEqualTo(6);
    }

    @Test
    public void testThrowException() throws IOException {
        String msg = "your exception!";
        ByteArrayPositionOutputStream out =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b, int off, int len) {
                        throw new RuntimeException(msg);
                    }
                };

        AsyncPositionOutputStream asyncOut = new AsyncPositionOutputStream(out);
        asyncOut.write(new byte[] {1, 2, 3});
        assertThatThrownBy(asyncOut::close).hasMessageContaining(msg);
        assertThat(out.closed).isTrue();
    }

    @Test
    public void testCloseFlushThrowsException() throws Exception {
        AsyncPositionOutputStream asyncPositionOutputStream =
                new AsyncPositionOutputStream(new ByteArrayPositionOutputStream());
        asyncPositionOutputStream.close();
        assertThatCode(asyncPositionOutputStream::flush).hasMessage("Already closed");
    }

    private static class ByteArrayPositionOutputStream extends PositionOutputStream {

        private final ByteArrayOutputStream out;

        private boolean closed;

        private ByteArrayPositionOutputStream() {
            this.out = new ByteArrayOutputStream();
        }

        @Override
        public long getPos() {
            return out.size();
        }

        @Override
        public void write(int b) {
            out.write(b);
        }

        @Override
        public void write(byte[] b) throws IOException {
            out.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
        }

        @Override
        public void flush() throws IOException {
            out.flush();
        }

        @Override
        public void close() throws IOException {
            out.close();
            closed = true;
        }
    }
}
