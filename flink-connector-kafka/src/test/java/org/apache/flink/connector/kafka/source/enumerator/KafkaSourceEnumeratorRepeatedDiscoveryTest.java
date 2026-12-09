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
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.mock.Whitebox;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Replays partition discovery that fires several times before the first split initialization
 * completes, as happens when the discovery interval is shorter than the offset lookup.
 */
class KafkaSourceEnumeratorRepeatedDiscoveryTest {
    private static final int NUM_READERS = 3;
    private static final int NUM_DISCOVERIES = 5;
    private static final Set<TopicPartition> PARTITIONS = new HashSet<>();

    static {
        for (int partition = 0; partition < 4; partition++) {
            PARTITIONS.add(new TopicPartition("topic-a", partition));
            PARTITIONS.add(new TopicPartition("topic-b", partition));
        }
    }

    @ParameterizedTest(name = "readersRegisteredFirst={0}, restoredMigratedSplit={1}")
    @CsvSource({"true, false", "false, false", "true, true", "false, true"})
    void eachPartitionIsAssignedOnceWhenDiscoveryOutpacesInitialization(
            boolean readersRegisteredFirst, boolean restoredMigratedSplit) throws Throwable {
        List<KafkaPartitionSplit> restored =
                restoredMigratedSplit
                        ? Collections.singletonList(
                                new KafkaPartitionSplit(
                                        new TopicPartition("topic-a", 0),
                                        KafkaPartitionSplit.MIGRATED))
                        : Collections.emptyList();
        Properties properties = new Properties();
        properties.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "50");
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(NUM_READERS);
                KafkaSourceEnumerator enumerator =
                        new KafkaSourceEnumerator(
                                client -> PARTITIONS,
                                new AdvancingOffsetsInitializer(),
                                new NoStoppingOffsetsInitializer(),
                                properties,
                                context,
                                Boundedness.CONTINUOUS_UNBOUNDED,
                                new KafkaSourceEnumState(
                                        Collections.emptyList(), restored, false))) {
            // No offsets lookup reaches the client, so it only has to exist. The enumerator closes
            // it.
            Properties adminProperties = new Properties();
            adminProperties.setProperty(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1");
            Whitebox.setInternalState(
                    enumerator, "adminClient", AdminClient.create(adminProperties));
            if (readersRegisteredFirst) {
                registerReaders(context, enumerator);
            }

            // Every discovery result arrives before the first initialization has completed.
            for (int discovery = 0; discovery < NUM_DISCOVERIES; discovery++) {
                discover(enumerator);
            }
            assertThat(context.getOneTimeCallables())
                    .as("an initialization is left pending on the worker")
                    .isNotEmpty();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // Complete every initialization that was dispatched, the late ones included.
            while (!context.getOneTimeCallables().isEmpty()) {
                context.runNextOneTimeCallable();
            }
            if (!readersRegisteredFirst) {
                registerReaders(context, enumerator);
            }

            Map<TopicPartition, Integer> assignmentsPerPartition = new HashMap<>();
            context.getSplitsAssignmentSequence().stream()
                    .flatMap(assignment -> assignment.assignment().values().stream())
                    .flatMap(List::stream)
                    .forEach(
                            split ->
                                    assignmentsPerPartition.merge(
                                            split.getTopicPartition(), 1, Integer::sum));
            assertThat(assignmentsPerPartition)
                    .as("number of assignments per partition")
                    .containsOnlyKeys(PARTITIONS)
                    .allSatisfy((partition, assignments) -> assertThat(assignments).isOne());

            KafkaSourceEnumState state = enumerator.snapshotState(1L);
            assertThat(state.assignedSplits())
                    .extracting(KafkaPartitionSplit::getTopicPartition)
                    .containsExactlyInAnyOrderElementsOf(PARTITIONS);
            assertThat(state.unassignedSplits()).isEmpty();

            // A discovery after the assignment finds nothing left to initialize.
            discover(enumerator);
            assertThat(context.getOneTimeCallables()).isEmpty();
        }
    }

    private static void discover(KafkaSourceEnumerator enumerator) throws Exception {
        Method discover =
                KafkaSourceEnumerator.class.getDeclaredMethod(
                        "checkPartitionChanges", Set.class, Throwable.class);
        discover.setAccessible(true);
        // The enumerator may modify the set it receives.
        discover.invoke(enumerator, new HashSet<>(PARTITIONS), null);
    }

    private static void registerReaders(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context,
            KafkaSourceEnumerator enumerator) {
        for (int reader = 0; reader < NUM_READERS; reader++) {
            context.registerReader(new ReaderInfo(reader, "reader-" + reader));
            enumerator.addReader(reader);
        }
    }

    /**
     * Returns a new offset on every lookup, as {@code latest()} or a timestamp does on a live
     * topic, so that copies of a split from different initializations are not equal.
     */
    private static final class AdvancingOffsetsInitializer implements OffsetsInitializer {
        private long nextOffset;

        @Override
        public Map<TopicPartition, Long> getPartitionOffsets(
                Collection<TopicPartition> partitions,
                PartitionOffsetsRetriever partitionOffsetsRetriever) {
            long offset = nextOffset++;
            Map<TopicPartition, Long> offsets = new HashMap<>();
            partitions.forEach(partition -> offsets.put(partition, offset));
            return offsets;
        }

        @Override
        public OffsetResetStrategy getAutoOffsetResetStrategy() {
            return OffsetResetStrategy.EARLIEST;
        }
    }
}
