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

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;

import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Retries a partition discovery call of the {@link KafkaSourceEnumerator} that failed with a
 * retriable Kafka error, so that a short broker or network problem does not fail the job. When the
 * retries are used up, the last failure is rethrown unchanged.
 *
 * <p>The call and the backoff block the calling thread, which must be the enumerator's worker
 * thread. Retrying stops once that thread is interrupted or the enumerator is closing, because
 * closing the source coordinator waits for the worker thread. It also stops when the enumerator's
 * owner says so: the dynamic Kafka source runs the discovery of all its clusters on one worker
 * thread, and retrying against a cluster that was removed would hold up the others.
 */
@Internal
public final class PartitionDiscoveryRetry {
    private static final Logger LOG = LoggerFactory.getLogger(PartitionDiscoveryRetry.class);

    private static final String STOP_REQUESTED =
            "the enumerator is closing, was told to stop retrying, or the stop check failed";
    private static final String STOP_INTERRUPTED = "the thread was interrupted";

    /** Factor by which the backoff grows from one retry to the next. */
    private static final double BACKOFF_MULTIPLIER = 2.0;

    /**
     * Fraction by which a backoff is randomly shortened or prolonged, so that the enumerators of
     * jobs that failed at the same moment do not retry in lockstep.
     */
    private static final double BACKOFF_JITTER = 0.2;

    private final int maxRetries;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final long timeoutMs;
    private final BooleanSupplier stopRequested;
    private final Sleeper sleeper;
    private final LongSupplier nanoClock;
    private final DoubleSupplier random;

    /** Blocks the calling thread, like {@link Thread#sleep(long)}. */
    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    /**
     * Checks the {@code partition.discovery.retry} options of the source, so that the source
     * builders reject invalid values before the job is submitted.
     *
     * @throws IllegalArgumentException if an option has an invalid value
     */
    public static void validate(Properties properties) {
        fromProperties(properties, () -> false);
    }

    /**
     * Creates the retry from the {@code partition.discovery.retry} options of the source.
     *
     * @param stopRequested whether retrying must stop, for example because the enumerator is
     *     closing; read after every failed attempt and again after the backoff
     */
    static PartitionDiscoveryRetry fromProperties(
            Properties properties, BooleanSupplier stopRequested) {
        return new PartitionDiscoveryRetry(
                KafkaSourceOptions.getOption(
                        properties,
                        KafkaSourceOptions.PARTITION_DISCOVERY_RETRIES,
                        Integer::parseInt),
                KafkaSourceOptions.getOption(
                        properties,
                        KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MS,
                        Long::parseLong),
                KafkaSourceOptions.getOption(
                        properties,
                        KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS,
                        Long::parseLong),
                KafkaSourceOptions.getOption(
                        properties,
                        KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_TIMEOUT_MS,
                        Long::parseLong),
                stopRequested,
                Thread::sleep,
                System::nanoTime,
                () -> ThreadLocalRandom.current().nextDouble());
    }

    /**
     * Creates the retry with the given sleeper, clock and source of randomness, which tests
     * replace.
     *
     * <p>The backoff and time budget options are only checked if retries are enabled.
     *
     * @param random source of the jitter, values in [0, 1)
     */
    PartitionDiscoveryRetry(
            int maxRetries,
            long initialBackoffMs,
            long maxBackoffMs,
            long timeoutMs,
            BooleanSupplier stopRequested,
            Sleeper sleeper,
            LongSupplier nanoClock,
            DoubleSupplier random) {
        checkArgument(
                maxRetries >= 0,
                "Property %s must not be negative, but is %s",
                KafkaSourceOptions.PARTITION_DISCOVERY_RETRIES.key(),
                maxRetries);
        if (maxRetries > 0) {
            checkArgument(
                    initialBackoffMs >= 0,
                    "Property %s must not be negative, but is %s",
                    KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MS.key(),
                    initialBackoffMs);
            checkArgument(
                    maxBackoffMs >= initialBackoffMs,
                    "Property %s must not be smaller than %s (%s), but is %s",
                    KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS.key(),
                    KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MS.key(),
                    initialBackoffMs,
                    maxBackoffMs);
            checkArgument(
                    timeoutMs >= 0,
                    "Property %s must not be negative, but is %s",
                    KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_TIMEOUT_MS.key(),
                    timeoutMs);
        }
        this.maxRetries = maxRetries;
        this.initialBackoffMs = initialBackoffMs;
        this.maxBackoffMs = maxBackoffMs;
        this.timeoutMs = timeoutMs;
        this.stopRequested = stopRequested;
        this.sleeper = sleeper;
        this.nanoClock = nanoClock;
        this.random = random;
    }

    /**
     * Runs the action, and runs it again after a backoff for as long as it fails with a retriable
     * Kafka error and neither the retries nor the time budget are used up.
     *
     * <p>A backoff that would end after the time budget is shortened to end with it, so the last
     * retry starts no later than the time budget. That attempt itself may run past the budget.
     *
     * @param operation what the action does, for the log
     * @param action the call to the brokers; must be safe to repeat
     * @return the result of the first attempt that succeeds
     * @throws RuntimeException the failure of the last attempt, unchanged
     */
    <T> T call(String operation, Supplier<T> action) {
        final long startNanos = nanoClock.getAsLong();
        int retries = 0;
        while (true) {
            try {
                return action.get();
            } catch (RuntimeException failure) {
                // read once, so that the budget check and the backoff agree on the time left
                final long remainingMs = timeoutMs - elapsedMs(startNanos);
                final String stopReason = stopReason(failure, retries, remainingMs);
                if (stopReason != null) {
                    throw giveUp(failure, operation, retries, stopReason);
                }
                final long backoffMs = Math.min(backoffMs(retries), remainingMs);
                retries++;
                LOG.warn(
                        "Failed to {}. Retry {} of {} in {} ms.",
                        operation,
                        retries,
                        maxRetries,
                        backoffMs,
                        failure);
                try {
                    sleeper.sleep(backoffMs);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw giveUp(failure, operation, retries, STOP_INTERRUPTED);
                }
                if (stopRequested(failure)) {
                    throw giveUp(failure, operation, retries, STOP_REQUESTED);
                }
            }
        }
    }

    /** Returns why the failure is not retried, or null if it is. */
    @Nullable
    private String stopReason(RuntimeException failure, int retries, long remainingMs) {
        if (!isRetriable(failure)) {
            return "the failure is not retriable";
        }
        if (retries >= maxRetries) {
            return "the retries are used up";
        }
        if (stopRequested(failure)) {
            return STOP_REQUESTED;
        }
        if (Thread.currentThread().isInterrupted()) {
            return STOP_INTERRUPTED;
        }
        if (remainingMs <= 0) {
            return "the time budget of " + timeoutMs + " ms is used up";
        }
        return null;
    }

    /**
     * Reads the stop check. A check that fails counts as a stop and is added to the failure as
     * suppressed, so that it does not replace the Kafka failure being retried.
     */
    private boolean stopRequested(RuntimeException failure) {
        try {
            return stopRequested.getAsBoolean();
        } catch (RuntimeException checkFailure) {
            failure.addSuppressed(checkFailure);
            return true;
        }
    }

    /**
     * Logs why retrying stops. Silent if nothing was retried, as the failure then surfaces exactly
     * as it does without this class.
     */
    private RuntimeException giveUp(
            RuntimeException failure, String operation, int retries, String stopReason) {
        if (retries > 0) {
            LOG.warn(
                    "Giving up on retrying to {} after {} of {} retries: {}.",
                    operation,
                    retries,
                    maxRetries,
                    stopReason);
        }
        return failure;
    }

    /**
     * The admin client reports its failures wrapped, for example in an {@code ExecutionException}
     * inside the {@code RuntimeException} of {@code AdminUtils}, so the whole cause chain is
     * searched.
     */
    private static boolean isRetriable(Throwable failure) {
        Throwable cause = failure;
        while (cause != null) {
            if (cause instanceof RetriableException) {
                return true;
            }
            cause = cause.getCause() == cause ? null : cause.getCause();
        }
        return false;
    }

    private long elapsedMs(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanoClock.getAsLong() - startNanos);
    }

    private long backoffMs(int retries) {
        final double exponential = initialBackoffMs * Math.pow(BACKOFF_MULTIPLIER, retries);
        final double capped = Math.min(exponential, maxBackoffMs);
        final double jitter = 1 + BACKOFF_JITTER * (2 * random.getAsDouble() - 1);
        return Math.round(capped * jitter);
    }
}
