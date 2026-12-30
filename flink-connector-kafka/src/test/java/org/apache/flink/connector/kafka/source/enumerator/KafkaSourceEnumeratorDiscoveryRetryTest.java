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

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.NoStoppingOffsetsInitializer;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.enumerator.subscriber.KafkaSubscriber;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.mock.Whitebox;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that {@link KafkaSourceEnumerator} retries a failed partition discovery round as configured
 * by the {@code partition.discovery.retry} options instead of failing the job right away.
 *
 * <p>No broker is needed: the subscriber and the offsets initializer fail a given number of times
 * and then answer from memory, and the admin client is replaced by a mock.
 */
class KafkaSourceEnumeratorDiscoveryRetryTest {

    private static final String TOPIC = "topic";
    private static final int NUM_PARTITIONS = 3;
    private static final int READER = 0;
    private static final int PERIODIC_DISCOVERY = 0;
    private static final long STARTING_OFFSET = 42L;

    @Test
    void retriesListingUntilItSucceeds() throws Throwable {
        final FailingFirst failures = new FailingFirst(2, retriableFailure());
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(1);
                KafkaSourceEnumerator enumerator =
                        enumerator(context, failingSubscriber(failures), earliest(), 3)) {
            startWithReader(context, enumerator);

            context.runPeriodicCallable(PERIODIC_DISCOVERY);
            context.runNextOneTimeCallable();

            assertThat(failures.calls).hasValue(3);
            assertThat(assignedPartitions(context)).containsExactlyInAnyOrderElementsOf(all());
        }
    }

    @Test
    void failsOnceRetriesAreExhausted() throws Throwable {
        final FailingFirst failures = new FailingFirst(Integer.MAX_VALUE, retriableFailure());
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(1);
                KafkaSourceEnumerator enumerator =
                        enumerator(context, failingSubscriber(failures), earliest(), 2)) {
            startWithReader(context, enumerator);

            assertThatThrownBy(() -> context.runPeriodicCallable(PERIODIC_DISCOVERY))
                    .hasMessageContaining("Failed to list subscribed topic partitions")
                    .hasRootCauseInstanceOf(TimeoutException.class);

            assertThat(failures.calls).hasValue(3);
        }
    }

    @Test
    void doesNotRetryNonRetriableFailure() throws Throwable {
        final FailingFirst failures =
                new FailingFirst(
                        1,
                        () ->
                                wrapLikeAdminUtils(
                                        new TopicAuthorizationException("not authorized")));
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(1);
                KafkaSourceEnumerator enumerator =
                        enumerator(context, failingSubscriber(failures), earliest(), 3)) {
            startWithReader(context, enumerator);

            assertThatThrownBy(() -> context.runPeriodicCallable(PERIODIC_DISCOVERY))
                    .hasRootCauseInstanceOf(TopicAuthorizationException.class);

            assertThat(failures.calls).hasValue(1);
        }
    }

    @Test
    void doesNotRetryByDefault() throws Throwable {
        final FailingFirst failures = new FailingFirst(1, retriableFailure());
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(1);
                KafkaSourceEnumerator enumerator =
                        new KafkaSourceEnumerator(
                                failingSubscriber(failures),
                                earliest(),
                                new NoStoppingOffsetsInitializer(),
                                baseProperties(),
                                context,
                                Boundedness.CONTINUOUS_UNBOUNDED)) {
            startWithReader(context, enumerator);

            assertThatThrownBy(() -> context.runPeriodicCallable(PERIODIC_DISCOVERY))
                    .hasRootCauseInstanceOf(TimeoutException.class);

            assertThat(failures.calls).hasValue(1);
        }
    }

    @Test
    void stopsRetryingWhenToldTo() throws Throwable {
        final FailingFirst failures = new FailingFirst(Integer.MAX_VALUE, retriableFailure());
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(1);
                KafkaSourceEnumerator enumerator =
                        enumerator(
                                context, failingSubscriber(failures), earliest(), 3, () -> true)) {
            startWithReader(context, enumerator);

            assertThatThrownBy(() -> context.runPeriodicCallable(PERIODIC_DISCOVERY))
                    .hasRootCauseInstanceOf(TimeoutException.class);

            assertThat(failures.calls).hasValue(1);
        }
    }

    @Test
    void retriesOffsetInitializationUntilItSucceeds() throws Throwable {
        final FailingFirst failures = new FailingFirst(2, retriableFailure());
        final KafkaSubscriber subscriber = adminClient -> all();
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(1);
                KafkaSourceEnumerator enumerator =
                        enumerator(context, subscriber, new FailingInitializer(failures), 3)) {
            startWithReader(context, enumerator);

            context.runPeriodicCallable(PERIODIC_DISCOVERY);
            context.runNextOneTimeCallable();

            assertThat(failures.calls).hasValue(3);
            assertThat(assignedSplits(context))
                    .extracting(KafkaPartitionSplit::getStartingOffset)
                    .containsOnly(STARTING_OFFSET);
            assertThat(assignedPartitions(context)).containsExactlyInAnyOrderElementsOf(all());
        }
    }

    private static void startWithReader(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context,
            KafkaSourceEnumerator enumerator) {
        enumerator.start();
        // start() creates an admin client that would keep trying to reach the bootstrap server
        ((AdminClient) Whitebox.getInternalState(enumerator, "adminClient")).close();
        Whitebox.setInternalState(enumerator, "adminClient", new MockAdminClient());
        context.registerReader(new ReaderInfo(READER, "location"));
        enumerator.addReader(READER);
    }

    private static List<KafkaPartitionSplit> assignedSplits(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context) {
        return context.getSplitsAssignmentSequence().stream()
                .flatMap(assignment -> assignment.assignment().values().stream())
                .flatMap(List::stream)
                .collect(Collectors.toList());
    }

    private static List<TopicPartition> assignedPartitions(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context) {
        return assignedSplits(context).stream()
                .map(KafkaPartitionSplit::getTopicPartition)
                .collect(Collectors.toList());
    }

    private static Set<TopicPartition> all() {
        return IntStream.range(0, NUM_PARTITIONS)
                .mapToObj(partition -> new TopicPartition(TOPIC, partition))
                .collect(Collectors.toSet());
    }

    private static OffsetsInitializer earliest() {
        return OffsetsInitializer.earliest();
    }

    private static Supplier<RuntimeException> retriableFailure() {
        return () -> wrapLikeAdminUtils(new TimeoutException("timed out"));
    }

    /** The shape in which {@code AdminUtils} reports a failed admin client call. */
    private static RuntimeException wrapLikeAdminUtils(Exception kafkaException) {
        return new RuntimeException(
                "Failed to get metadata for topics [" + TOPIC + "].",
                new ExecutionException(kafkaException));
    }

    private static KafkaSubscriber failingSubscriber(FailingFirst failures) {
        return adminClient -> {
            failures.maybeFail();
            return all();
        };
    }

    private static Properties baseProperties() {
        final Properties properties = new Properties();
        // required to create the admin client in start(), never contacted
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1");
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "group");
        properties.setProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key(), "client");
        properties.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "5000");
        return properties;
    }

    private static KafkaSourceEnumerator enumerator(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context,
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsets,
            int retries) {
        return enumerator(context, subscriber, startingOffsets, retries, () -> false);
    }

    private static KafkaSourceEnumerator enumerator(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context,
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsets,
            int retries,
            BooleanSupplier discoveryRetryStop) {
        final Properties properties = baseProperties();
        properties.setProperty(
                KafkaSourceOptions.PARTITION_DISCOVERY_RETRIES.key(), String.valueOf(retries));
        // no waiting between the retries, the backoff is covered by PartitionDiscoveryRetryTest
        properties.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MS.key(), "0");
        properties.setProperty(
                KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS.key(), "0");
        return new KafkaSourceEnumerator(
                subscriber,
                startingOffsets,
                new NoStoppingOffsetsInitializer(),
                properties,
                context,
                Boundedness.CONTINUOUS_UNBOUNDED,
                new KafkaSourceEnumState(Collections.emptySet(), false),
                null,
                discoveryRetryStop);
    }

    /** Fails the first {@code failures} calls and counts all of them. */
    private static final class FailingFirst {
        private final int failures;
        private final Supplier<RuntimeException> failure;
        private final AtomicInteger calls = new AtomicInteger();

        private FailingFirst(int failures, Supplier<RuntimeException> failure) {
            this.failures = failures;
            this.failure = failure;
        }

        private void maybeFail() {
            if (calls.incrementAndGet() <= failures) {
                throw failure.get();
            }
        }
    }

    /** Resolves every partition to {@link #STARTING_OFFSET} once it stops failing. */
    private static final class FailingInitializer implements OffsetsInitializer {
        private static final long serialVersionUID = 1L;
        private final transient FailingFirst failures;

        private FailingInitializer(FailingFirst failures) {
            this.failures = failures;
        }

        @Override
        public Map<TopicPartition, Long> getPartitionOffsets(
                Collection<TopicPartition> partitions,
                PartitionOffsetsRetriever partitionOffsetsRetriever) {
            failures.maybeFail();
            return partitions.stream()
                    .collect(Collectors.toMap(partition -> partition, ignored -> STARTING_OFFSET));
        }

        @Override
        public OffsetResetStrategy getAutoOffsetResetStrategy() {
            return OffsetResetStrategy.EARLIEST;
        }
    }
}
