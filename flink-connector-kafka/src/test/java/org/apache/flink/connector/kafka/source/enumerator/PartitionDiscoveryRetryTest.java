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

package org.apache.flink.connector.kafka.source.enumerator;

import org.apache.flink.connector.kafka.source.KafkaSourceOptions;

import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PartitionDiscoveryRetry}. */
class PartitionDiscoveryRetryTest {

    private static final String OPERATION = "test";
    private static final String RESULT = "result";
    private static final long INITIAL_BACKOFF_MS = 100L;
    private static final long MAX_BACKOFF_MS = 500L;
    private static final long TIMEOUT_MS = 60_000L;

    /** The value of the random source that neither shortens nor prolongs a backoff. */
    private static final double NO_JITTER = 0.5;

    private final List<Long> backoffs = new ArrayList<>();
    private final AtomicBoolean stopRequested = new AtomicBoolean();
    private final AtomicLong nowMs = new AtomicLong();
    private final AtomicInteger calls = new AtomicInteger();

    @Test
    void returnsTheResultOfAnActionThatSucceeds() {
        assertThat(retry(3, NO_JITTER).call(OPERATION, failingFirst(0, retriable())))
                .isEqualTo(RESULT);

        assertThat(calls).hasValue(1);
        assertThat(backoffs).isEmpty();
    }

    @Test
    void retriesARetriableFailureUntilTheActionSucceeds() {
        assertThat(retry(3, NO_JITTER).call(OPERATION, failingFirst(2, retriable())))
                .isEqualTo(RESULT);

        assertThat(calls).hasValue(3);
        assertThat(backoffs).containsExactly(100L, 200L);
    }

    @Test
    void rethrowsTheLastFailureOnceTheRetriesAreUsedUp() {
        final RuntimeException failure = retriable();

        assertThatThrownBy(() -> retry(2, NO_JITTER).call(OPERATION, alwaysFailing(failure)))
                .isSameAs(failure);

        assertThat(calls).hasValue(3);
    }

    @Test
    void backoffGrowsExponentiallyUpToTheMaximum() {
        assertThatThrownBy(() -> retry(5, NO_JITTER).call(OPERATION, alwaysFailing(retriable())))
                .isInstanceOf(RuntimeException.class);

        assertThat(backoffs).containsExactly(100L, 200L, 400L, 500L, 500L);
    }

    @Test
    void jitterShortensOrProlongsTheBackoff() {
        assertThatThrownBy(() -> retry(1, 0.0).call(OPERATION, alwaysFailing(retriable())))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> retry(1, 1.0).call(OPERATION, alwaysFailing(retriable())))
                .isInstanceOf(RuntimeException.class);

        assertThat(backoffs).containsExactly(80L, 120L);
    }

    @Test
    void doesNotRetryWhenDisabled() {
        assertThatThrownBy(() -> retry(0, NO_JITTER).call(OPERATION, alwaysFailing(retriable())))
                .isInstanceOf(RuntimeException.class);

        assertThat(calls).hasValue(1);
        assertThat(backoffs).isEmpty();
    }

    @Test
    void doesNotRetryANonRetriableFailure() {
        final RuntimeException failure =
                wrapLikeAdminUtils(new TopicAuthorizationException("not authorized"));

        assertThatThrownBy(() -> retry(3, NO_JITTER).call(OPERATION, alwaysFailing(failure)))
                .isSameAs(failure);

        assertThat(calls).hasValue(1);
    }

    @Test
    void doesNotStartARetryOnceTheTimeBudgetIsUsedUp() {
        final long attemptMs = TIMEOUT_MS / 2 + 1;
        final Supplier<String> slowFailure =
                () -> {
                    calls.incrementAndGet();
                    nowMs.addAndGet(attemptMs);
                    throw retriable();
                };

        assertThatThrownBy(() -> retry(5, NO_JITTER).call(OPERATION, slowFailure))
                .isInstanceOf(RuntimeException.class);

        // the first attempt leaves budget for one retry, the second one does not
        assertThat(calls).hasValue(2);
    }

    @Test
    void shortensTheBackoffToEndWithTheTimeBudget() {
        final long attemptMs = TIMEOUT_MS - INITIAL_BACKOFF_MS / 2;
        final List<Long> attemptStartsMs = new ArrayList<>();
        final Supplier<String> slowFailure =
                () -> {
                    attemptStartsMs.add(nowMs.get());
                    nowMs.addAndGet(attemptMs);
                    throw retriable();
                };
        // unlike in the other tests, time passes during the backoff
        final PartitionDiscoveryRetry retry = retry(5, NO_JITTER, nowMs::addAndGet);

        assertThatThrownBy(() -> retry.call(OPERATION, slowFailure))
                .isInstanceOf(RuntimeException.class);

        // the full backoff would end after the budget, so the one retry starts with its end
        assertThat(backoffs).containsExactly(INITIAL_BACKOFF_MS / 2);
        assertThat(attemptStartsMs).containsExactly(0L, TIMEOUT_MS);
    }

    @Test
    void doesNotRetryOnceStopIsRequested() {
        stopRequested.set(true);

        assertThatThrownBy(() -> retry(3, NO_JITTER).call(OPERATION, alwaysFailing(retriable())))
                .isInstanceOf(RuntimeException.class);

        assertThat(calls).hasValue(1);
        assertThat(backoffs).isEmpty();
    }

    @Test
    void stopsWhenStopIsRequestedDuringTheBackoff() {
        final PartitionDiscoveryRetry retry =
                retry(3, NO_JITTER, backoffMs -> stopRequested.set(true));

        assertThatThrownBy(() -> retry.call(OPERATION, alwaysFailing(retriable())))
                .isInstanceOf(RuntimeException.class);

        assertThat(calls).hasValue(1);
    }

    @Test
    void stopsWhenInterruptedDuringTheBackoff() {
        final RuntimeException failure = retriable();
        final PartitionDiscoveryRetry retry =
                retry(
                        3,
                        NO_JITTER,
                        backoffMs -> {
                            throw new InterruptedException();
                        });

        try {
            assertThatThrownBy(() -> retry.call(OPERATION, alwaysFailing(failure)))
                    .isSameAs(failure);

            assertThat(calls).hasValue(1);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            // clear the flag for the tests that run after this one on the same thread
            Thread.interrupted();
        }
    }

    @Test
    void doesNotRetryOnAnInterruptedThread() {
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(
                            () -> retry(3, NO_JITTER).call(OPERATION, alwaysFailing(retriable())))
                    .isInstanceOf(RuntimeException.class);

            assertThat(calls).hasValue(1);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void rejectsNegativeRetries() {
        final Properties properties = new Properties();
        properties.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_RETRIES.key(), "-1");

        assertThatThrownBy(() -> PartitionDiscoveryRetry.fromProperties(properties, () -> false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(KafkaSourceOptions.PARTITION_DISCOVERY_RETRIES.key());
    }

    @Test
    void neverSleepsForANegativeTimeWhenTheBudgetRunsOutBetweenClockReads() {
        final long timeoutMs = 100L;
        // every read of the clock is 60 ms after the one before
        final AtomicLong readsMs = new AtomicLong();
        final PartitionDiscoveryRetry retry =
                new PartitionDiscoveryRetry(
                        5,
                        INITIAL_BACKOFF_MS,
                        MAX_BACKOFF_MS,
                        timeoutMs,
                        () -> false,
                        backoffs::add,
                        () -> TimeUnit.MILLISECONDS.toNanos(readsMs.getAndAdd(60)),
                        () -> NO_JITTER);

        assertThatThrownBy(() -> retry.call(OPERATION, alwaysFailing(retriable())))
                .isInstanceOf(RuntimeException.class);

        // 60 ms have passed at the first failure, which leaves 40 ms of the budget
        assertThat(backoffs).containsExactly(40L);
        assertThat(calls).hasValue(2);
    }

    @Test
    void keepsTheFailureWhenTheStopCheckFails() {
        final RuntimeException failure = retriable();
        final IllegalStateException checkFailure = new IllegalStateException("check failed");
        final PartitionDiscoveryRetry retry =
                new PartitionDiscoveryRetry(
                        3,
                        INITIAL_BACKOFF_MS,
                        MAX_BACKOFF_MS,
                        TIMEOUT_MS,
                        () -> {
                            throw checkFailure;
                        },
                        backoffs::add,
                        () -> 0L,
                        () -> NO_JITTER);

        assertThatThrownBy(() -> retry.call(OPERATION, alwaysFailing(failure)))
                .isSameAs(failure)
                .hasSuppressedException(checkFailure);

        assertThat(calls).hasValue(1);
        assertThat(backoffs).isEmpty();
    }

    @Test
    void doesNotCheckTheBackoffWhenDisabled() {
        final Properties properties = new Properties();
        properties.setProperty(
                KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MS.key(), "2000");
        properties.setProperty(
                KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS.key(), "1000");

        assertThatCode(() -> PartitionDiscoveryRetry.validate(properties))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsMaxBackoffBelowInitialBackoff() {
        final Properties properties = new Properties();
        properties.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_RETRIES.key(), "1");
        properties.setProperty(
                KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MS.key(), "2000");
        properties.setProperty(
                KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS.key(), "1000");

        assertThatThrownBy(() -> PartitionDiscoveryRetry.fromProperties(properties, () -> false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS.key());
    }

    private PartitionDiscoveryRetry retry(int maxRetries, double random) {
        return retry(maxRetries, random, backoffMs -> {});
    }

    /** A retry that records its backoffs instead of sleeping and reads the time from a field. */
    private PartitionDiscoveryRetry retry(
            int maxRetries, double random, PartitionDiscoveryRetry.Sleeper duringBackoff) {
        return new PartitionDiscoveryRetry(
                maxRetries,
                INITIAL_BACKOFF_MS,
                MAX_BACKOFF_MS,
                TIMEOUT_MS,
                stopRequested::get,
                backoffMs -> {
                    backoffs.add(backoffMs);
                    duringBackoff.sleep(backoffMs);
                },
                () -> TimeUnit.MILLISECONDS.toNanos(nowMs.get()),
                () -> random);
    }

    private Supplier<String> failingFirst(int failures, RuntimeException failure) {
        return () -> {
            if (calls.incrementAndGet() <= failures) {
                throw failure;
            }
            return RESULT;
        };
    }

    private Supplier<String> alwaysFailing(RuntimeException failure) {
        return failingFirst(Integer.MAX_VALUE, failure);
    }

    private static RuntimeException retriable() {
        return wrapLikeAdminUtils(new TimeoutException("timed out"));
    }

    /** The shape in which {@code AdminUtils} reports a failed admin client call. */
    private static RuntimeException wrapLikeAdminUtils(Exception kafkaException) {
        return new RuntimeException(
                "Failed to get metadata for topics.", new ExecutionException(kafkaException));
    }
}
