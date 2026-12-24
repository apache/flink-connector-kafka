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
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.connector.source.SupportsSplitReassignmentOnRecovery;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.enumerator.subscriber.KafkaSubscriber;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.mock.Whitebox;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that a restored KafkaSource reassigns all reader-reported splits according to the
 * current parallelism.
 */
public class KafkaSourceRestoreReassignmentTest {

    private static final String TOPIC = "r_ods.ods_s_app_ubt_main_low_rt";

    private static final int OLD_PARALLELISM = 60;
    private static final int OLD_PARTITION_COUNT = 103;
    private static final int CURRENT_PARALLELISM = 120;
    private static final int CURRENT_PARTITION_COUNT = 120;

    @Test
    void kafkaSourceSupportsSplitReassignmentOnRecovery() {
        assertThat(SupportsSplitReassignmentOnRecovery.class.isAssignableFrom(KafkaSource.class))
                .isTrue();
    }

    @Test
    public void restoredSplitsAreReassignedByCurrentParallelism() throws Throwable {
        final Set<TopicPartition> oldAssignedPartitions = partitions(0, OLD_PARTITION_COUNT);
        final Set<TopicPartition> allPartitions = partitions(0, CURRENT_PARTITION_COUNT);

        assertThat(KafkaSourceEnumerator.getSplitOwner(new TopicPartition(TOPIC, 0), 60))
                .isEqualTo(17);
        assertThat(KafkaSourceEnumerator.getSplitOwner(new TopicPartition(TOPIC, 0), 120))
                .isEqualTo(77);

        // State restored from a checkpoint written with parallelism 60 and 103 partitions.
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(oldAssignedPartitions, Collections.emptySet(), true));

        final Map<Integer, List<KafkaPartitionSplit>> reportedSplitsByOldReader = new HashMap<>();
        for (TopicPartition tp : oldAssignedPartitions) {
            final int oldOwner = KafkaSourceEnumerator.getSplitOwner(tp, OLD_PARALLELISM);
            reportedSplitsByOldReader
                    .computeIfAbsent(oldOwner, ignored -> new ArrayList<>())
                    .add(new KafkaPartitionSplit(tp, 5000L + tp.partition()));
        }

        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(CURRENT_PARALLELISM)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(allPartitions),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));
            Whitebox.setInternalState(
                    enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer());

            // Readers register and report their restored splits one by one, as the coordinator
            // does.
            for (int subtask = 0; subtask < CURRENT_PARALLELISM; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                reportedSplitsByOldReader.getOrDefault(
                                        subtask, Collections.emptyList())));
                enumerator.addReader(subtask);
            }

            // Newly discovered partitions 103-119 are assigned via partition discovery.
            final Method checkPartitionChanges =
                    KafkaSourceEnumerator.class.getDeclaredMethod(
                            "checkPartitionChanges", Set.class, Throwable.class);
            checkPartitionChanges.setAccessible(true);
            checkPartitionChanges.invoke(enumerator, new HashSet<>(allPartitions), null);
            context.runNextOneTimeCallable();

            final List<KafkaPartitionSplit> assignedSplits = new ArrayList<>();
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assignments.values().forEach(assignedSplits::addAll);

            // Every partition is assigned exactly once, to the owner computed with the current
            // parallelism.
            final Set<Integer> assignedPartitionIds = new HashSet<>();
            for (Map.Entry<Integer, List<KafkaPartitionSplit>> entry : assignments.entrySet()) {
                for (KafkaPartitionSplit split : entry.getValue()) {
                    final TopicPartition tp = split.getTopicPartition();
                    assertThat(assignedPartitionIds.add(tp.partition())).isTrue();
                    assertThat(entry.getKey())
                            .isEqualTo(
                                    KafkaSourceEnumerator.getSplitOwner(tp, CURRENT_PARALLELISM));
                    if (tp.partition() < OLD_PARTITION_COUNT) {
                        // Offsets reported by readers must be preserved.
                        assertThat(split.getStartingOffset()).isEqualTo(5000L + tp.partition());
                    }
                }
            }
            assertThat(assignedPartitionIds).hasSize(CURRENT_PARTITION_COUNT);
            assertThat(assignments).hasSize(CURRENT_PARALLELISM);
            assignments.values().forEach(splits -> assertThat(splits).hasSize(1));

            final KafkaSourceEnumState stateAfterAssignment = enumerator.snapshotState(1L);
            assertThat(stateAfterAssignment.unassignedSplits()).isEmpty();
            assertThat(stateAfterAssignment.assignedSplits()).hasSize(CURRENT_PARTITION_COUNT);
        }
    }

    @Test
    public void restoredSplitsAreReassignedWhenParallelismDecreases() throws Throwable {
        final int oldParallelism = 4;
        final int currentParallelism = 2;
        final Set<TopicPartition> allPartitions = partitions(0, 8);

        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(allPartitions, Collections.emptySet(), true));

        final Map<Integer, List<KafkaPartitionSplit>> reportedSplitsByNewReader = new HashMap<>();
        for (TopicPartition tp : allPartitions) {
            final int oldOwner = KafkaSourceEnumerator.getSplitOwner(tp, oldParallelism);
            final int newReader = oldOwner % currentParallelism;
            reportedSplitsByNewReader
                    .computeIfAbsent(newReader, ignored -> new ArrayList<>())
                    .add(new KafkaPartitionSplit(tp, 100L + tp.partition()));
        }

        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(currentParallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(allPartitions),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));
            for (int subtask = 0; subtask < currentParallelism; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                reportedSplitsByNewReader.getOrDefault(
                                        subtask, Collections.emptyList())));
                enumerator.addReader(subtask);
            }

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            final Set<Integer> assignedPartitionIds = new HashSet<>();
            for (Map.Entry<Integer, List<KafkaPartitionSplit>> entry : assignments.entrySet()) {
                assertThat(entry.getKey()).isLessThan(currentParallelism);
                for (KafkaPartitionSplit split : entry.getValue()) {
                    final TopicPartition tp = split.getTopicPartition();
                    assertThat(assignedPartitionIds.add(tp.partition())).isTrue();
                    assertThat(entry.getKey())
                            .isEqualTo(KafkaSourceEnumerator.getSplitOwner(tp, currentParallelism));
                    assertThat(split.getStartingOffset()).isEqualTo(100L + tp.partition());
                }
            }
            assertThat(assignedPartitionIds).hasSize(allPartitions.size());
            assertThat(assignments).hasSize(currentParallelism);
            for (List<KafkaPartitionSplit> splits : assignments.values()) {
                assertThat(splits).hasSize(allPartitions.size() / currentParallelism);
            }
            assertThat(enumerator.snapshotState(1L).unassignedSplits()).isEmpty();
        }
    }

    @Test
    public void partitionReportedByTwoReadersBeforeGateOpensFails() throws Throwable {
        for (KafkaSplitAssignerType assignerType : KafkaSplitAssignerType.values()) {
            assertDuplicateReportFails(assignerType);
        }
    }

    private static void assertDuplicateReportFails(KafkaSplitAssignerType assignerType)
            throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), assignerType.toString());

        // Three readers keep the gate closed while readers 0 and 1 register.
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(3)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(p0, 100L))));
            enumerator.addReader(0);
            // Reader 1 reports its own partition together with the partition of reader 0.
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            1,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(p1, 201L),
                                    new KafkaPartitionSplit(p0, 200L))));

            assertThatThrownBy(() -> enumerator.addReader(1))
                    .as("assignerType %s", assignerType)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("reported by both reader 0 and reader 1");
            // The failed report is not recorded, not even the split of p1.
            final Map<TopicPartition, Long> pendingOffsets = new HashMap<>();
            for (KafkaPartitionSplit split : enumerator.snapshotState(1L).unassignedSplits()) {
                pendingOffsets.put(split.getTopicPartition(), split.getStartingOffset());
            }
            // Only the report of reader 0 is pending; p1 keeps its assigned marker.
            assertThat(pendingOffsets)
                    .as("assignerType %s", assignerType)
                    .isEqualTo(Collections.singletonMap(p0, 100L));
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        }
    }

    @Test
    public void reRegisteredReaderReplacesItsOwnReportBeforeGateOpens() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(p0, 100L),
                                    new KafkaPartitionSplit(p1, 101L))));
            enumerator.addReader(0);
            // Reader 0 fails and registers again with a different report of the same partitions.
            context.unregisterReader(0);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(p0, 110L),
                                    new KafkaPartitionSplit(p1, 111L))));
            enumerator.addReader(0);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertAssignedSplit(assignments, p0, 110L, 2);
            assertAssignedSplit(assignments, p1, 111L, 2);
        }
    }

    @Test
    public void readerFailureBeforeGateOpensStillReassignsAfterReRegistration() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final KafkaPartitionSplit reported0 = new KafkaPartitionSplit(p0, 100L);
        final KafkaPartitionSplit reported1 = new KafkaPartitionSplit(p1, 101L);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));

            // Reader 0 registers and reports both splits, then fails before reader 1 registers.
            context.registerReader(
                    ReaderInfo.createReaderInfo(0, "localhost", asList(reported0, reported1)));
            enumerator.addReader(0);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            assertThat(enumerator.snapshotState(1L).unassignedSplits()).hasSize(2);

            context.unregisterReader(0);
            context.registerReader(
                    ReaderInfo.createReaderInfo(0, "localhost", asList(reported0, reported1)));
            enumerator.addReader(0);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            assertThat(enumerator.snapshotState(2L).unassignedSplits()).hasSize(2);

            // Once all readers are registered again the gate opens and reassigns the splits.
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            final Set<Integer> assignedPartitionIds = new HashSet<>();
            for (Map.Entry<Integer, List<KafkaPartitionSplit>> entry : assignments.entrySet()) {
                for (KafkaPartitionSplit split : entry.getValue()) {
                    final TopicPartition tp = split.getTopicPartition();
                    assertThat(assignedPartitionIds.add(tp.partition())).isTrue();
                    assertThat(entry.getKey())
                            .isEqualTo(KafkaSourceEnumerator.getSplitOwner(tp, 2));
                    assertThat(split.getStartingOffset()).isEqualTo(tp.equals(p0) ? 100L : 101L);
                }
            }
            assertThat(assignedPartitionIds).containsExactlyInAnyOrder(0, 1);
            assertThat(enumerator.snapshotState(3L).unassignedSplits()).isEmpty();
        }
    }

    @Test
    public void reportedSplitsArePersistedBeforeAssignmentAndRestoredAfterCheckpoint()
            throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final KafkaPartitionSplit reported0 = new KafkaPartitionSplit(p0, 5000L);
        final KafkaPartitionSplit reported1 = new KafkaPartitionSplit(p1, 5001L);

        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));

        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // Reader 0 reports two splits whose current owners (readers 1 and 2) are not registered
        // yet, so the splits remain pending.
        final KafkaSourceEnumState stateDuringRecovery;
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(4)) {
            context.registerReader(
                    ReaderInfo.createReaderInfo(0, "localhost", asList(reported0, reported1)));
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));
            enumerator.addReader(0);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            stateDuringRecovery = enumerator.snapshotState(1L);
        }

        assertThat(stateDuringRecovery.unassignedSplits()).hasSize(2);

        // A checkpoint taken during the recovery window stores pending reported splits as
        // unassigned splits.
        final KafkaSourceEnumState restoredAfterCheckpoint = roundTrip(stateDuringRecovery);
        assertThat(restoredAfterCheckpoint.unassignedSplits()).hasSize(2);
        for (KafkaPartitionSplit split : restoredAfterCheckpoint.unassignedSplits()) {
            final KafkaPartitionSplit expected =
                    split.getTopicPartition().equals(p0) ? reported0 : reported1;
            assertThat(split.getTopicPartition()).isEqualTo(expected.getTopicPartition());
            assertThat(split.getStartingOffset()).isEqualTo(expected.getStartingOffset());
        }

        // After the restart, readers register without reporting restored splits. Splits restored as
        // unassigned from the checkpoint are assigned to their owners.
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(4)) {
            for (int subtask = 0; subtask < 4; subtask++) {
                context.registerReader(new ReaderInfo(subtask, "localhost"));
            }
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredAfterCheckpoint));
            enumerator.start();
            for (int subtask = 0; subtask < 4; subtask++) {
                enumerator.addReader(subtask);
            }

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).hasSize(2);
            for (Map.Entry<Integer, List<KafkaPartitionSplit>> entry : assignments.entrySet()) {
                assertThat(entry.getValue()).hasSize(1);
                final KafkaPartitionSplit split = entry.getValue().get(0);
                assertThat(entry.getKey())
                        .isEqualTo(
                                KafkaSourceEnumerator.getSplitOwner(split.getTopicPartition(), 4));
                final KafkaPartitionSplit expected =
                        split.getTopicPartition().equals(p0) ? reported0 : reported1;
                assertThat(split.getStartingOffset()).isEqualTo(expected.getStartingOffset());
            }
            assertThat(enumerator.snapshotState(2L).unassignedSplits()).isEmpty();
            enumerator.close();
        }
    }

    @Test
    public void assignmentsAreHeldUntilAllReadersRegister() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));

        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0, "localhost", asList(new KafkaPartitionSplit(p0, 100L))));
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));

            // Only part of the readers registered, so no split may be assigned yet.
            enumerator.addReader(0);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            assertThat(enumerator.snapshotState(1L).unassignedSplits()).hasSize(1);

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            1, "localhost", asList(new KafkaPartitionSplit(p1, 101L))));
            enumerator.addReader(1);

            // Once every reader is registered the gate opens and both splits are assigned.
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).isNotEmpty();
            final Set<Integer> assignedPartitionIds = new HashSet<>();
            for (Map.Entry<Integer, List<KafkaPartitionSplit>> entry : assignments.entrySet()) {
                for (KafkaPartitionSplit split : entry.getValue()) {
                    assertThat(assignedPartitionIds.add(split.getTopicPartition().partition()))
                            .isTrue();
                    assertThat(entry.getKey())
                            .isEqualTo(
                                    KafkaSourceEnumerator.getSplitOwner(
                                            split.getTopicPartition(), 2));
                    assertThat(split.getStartingOffset())
                            .isEqualTo(split.getTopicPartition().equals(p0) ? 100L : 101L);
                }
            }
            assertThat(assignedPartitionIds).containsExactlyInAnyOrder(0, 1);
            assertThat(enumerator.snapshotState(2L).unassignedSplits()).isEmpty();
            enumerator.close();
        }
    }

    @Test
    public void overlappingDiscoveryCallbacksAssignPartitionOnlyOnce() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final int parallelism = 2;
        final int owner = KafkaSourceEnumerator.getSplitOwner(p0, parallelism);
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    stateOf(Collections.emptySet(), Collections.emptySet(), true)));
            Whitebox.setInternalState(
                    enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer());

            context.registerReader(new ReaderInfo(owner, "localhost"));
            enumerator.addReader(owner);

            // Two discovery callbacks are scheduled before the first one records the pending
            // assignment, so both initialize the same partition.
            invokeCheckPartitionChanges(enumerator, new HashSet<>(asList(p0)));
            invokeCheckPartitionChanges(enumerator, new HashSet<>(asList(p0)));
            context.runNextOneTimeCallable();
            context.runNextOneTimeCallable();

            final Map<Integer, List<KafkaPartitionSplit>> assignedSplitsByReader =
                    collectAssignments(context.getSplitsAssignmentSequence());
            final List<KafkaPartitionSplit> assignedSplits = new ArrayList<>();
            assignedSplitsByReader.values().forEach(assignedSplits::addAll);
            assertThat(assignedSplits)
                    .extracting(KafkaPartitionSplit::getTopicPartition)
                    .containsExactly(p0);
            assertAssignedSplit(assignedSplitsByReader, p0, 0L, parallelism);
            enumerator.close();
        }
    }

    @Test
    public void pendingReportedSplitsAreExcludedFromRepeatedDiscovery() throws Throwable {
        final TopicPartition partition = new TopicPartition(TOPIC, 0);
        final KafkaSourceEnumState restoredState =
                roundTrip(
                        stateOf(
                                Collections.emptySet(),
                                Collections.emptySet(),
                                true,
                                Collections.singletonList(
                                        new KafkaPartitionSplit(partition, 100L))));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            Collections.singleton(partition)),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(partition, 100L))));
            enumerator.addReader(0);

            KafkaSourceEnumerator.PartitionChange partitionChange =
                    enumerator.getPartitionChange(
                            new HashSet<>(Collections.singleton(partition)), false);

            assertThat(partitionChange.getNewPartitions()).isEmpty();
            assertThat(partitionChange.getRemovedPartitions()).isEmpty();
            enumerator.close();
        }
    }

    @Test
    public void boundedSourceSignalsNoMoreSplitsOnlyAfterGateOpens() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final TopicPartition p2 = new TopicPartition(TOPIC, 2);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));

        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0, "localhost", asList(new KafkaPartitionSplit(p0, 100L))));
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1, p2))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.BOUNDED,
                                    restoredState));
            Whitebox.setInternalState(
                    enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer());

            // Discovery finds a new partition but the gate is closed because reader 1 has not
            // registered yet.
            runPartitionDiscovery(enumerator, context, new HashSet<>(asList(p0, p1, p2)));
            enumerator.addReader(0);
            assertThat(context.hasNoMoreSplits(0)).isFalse();

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            1, "localhost", asList(new KafkaPartitionSplit(p1, 101L))));
            enumerator.addReader(1);

            assertThat(context.hasNoMoreSplits(0)).isTrue();
            assertThat(context.hasNoMoreSplits(1)).isTrue();
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            final Set<Integer> assignedPartitionIds = new HashSet<>();
            assignments
                    .values()
                    .forEach(
                            splits ->
                                    splits.forEach(
                                            split ->
                                                    assignedPartitionIds.add(
                                                            split.getTopicPartition()
                                                                    .partition())));
            assertThat(assignedPartitionIds).containsExactlyInAnyOrder(0, 1, 2);
            enumerator.close();
        }
    }

    @Test
    public void freshStartAssignsSplitsWithoutWaitingForAllReaders() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        final int owner = KafkaSourceEnumerator.getSplitOwner(p0, 2);

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            // Only register the owner of p0; the other reader has not registered yet.
            context.registerReader(new ReaderInfo(owner, "localhost"));
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    stateOf(
                                            Collections.emptySet(),
                                            Collections.emptySet(),
                                            false)));
            Whitebox.setInternalState(
                    enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer());

            // Reader 1 has not registered yet, but a fresh start has nothing to reassign, so the
            // gate is open and the discovered partition is assigned right away.
            runPartitionDiscovery(enumerator, context, new HashSet<>(asList(p0)));

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).hasSize(1);
            assertThat(assignments.keySet()).containsExactly(owner);
            enumerator.close();
        }
    }

    @Test
    public void rebuiltEnumeratorOpensGateWhenAllReadersAlreadyRegistered() throws Throwable {
        // All readers are already registered in this context. Verify that start() assigns restored
        // pending splits without another addReader() callback.
        assertPendingSplitAssignedOnStart(2, true);
    }

    @Test
    public void restoredEnumeratorKeepsGateClosedOnStartUntilAllReadersRegister() throws Throwable {
        assertPendingSplitAssignedOnStart(1, false);
    }

    private static void assertPendingSplitAssignedOnStart(
            int registeredReaders, boolean expectAssigned) throws Throwable {
        final int parallelism = 2;
        final TopicPartition assigned = new TopicPartition(TOPIC, 0);
        final TopicPartition pending = new TopicPartition(TOPIC, 1);
        final int owner = KafkaSourceEnumerator.getSplitOwner(pending, parallelism);
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            // Register the owner of the pending split first so that it can receive it.
            context.registerReader(new ReaderInfo(owner, "localhost"));
            if (registeredReaders > 1) {
                context.registerReader(new ReaderInfo(1 - owner, "localhost"));
            }
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(assigned, pending))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    stateOf(
                                            Collections.singleton(assigned),
                                            Collections.emptySet(),
                                            true,
                                            Collections.singletonList(
                                                    new KafkaPartitionSplit(pending, 42L)))));

            // Only start() runs here; the queued partition discovery is not executed.
            enumerator.start();

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            if (expectAssigned) {
                assertThat(assignments.keySet()).containsExactly(owner);
                assertThat(assignments.get(owner))
                        .singleElement()
                        .satisfies(
                                split -> {
                                    assertThat(split.getTopicPartition()).isEqualTo(pending);
                                    assertThat(split.getStartingOffset()).isEqualTo(42L);
                                });
            } else {
                assertThat(assignments).isEmpty();
            }
            enumerator.close();
        }
    }

    @Test
    public void staleReportedSplitsFromRestartedReaderAreIgnoredWhenGateIsOpen() throws Throwable {
        final TopicPartition ownPartition = new TopicPartition(TOPIC, 0);
        final TopicPartition otherPartition = new TopicPartition(TOPIC, 1);
        final int parallelism = 2;
        final int restartedReader = KafkaSourceEnumerator.getSplitOwner(ownPartition, parallelism);
        final int otherReader = KafkaSourceEnumerator.getSplitOwner(otherPartition, parallelism);
        assertThat(restartedReader).isNotEqualTo(otherReader);

        final KafkaSourceEnumState restoredState =
                roundTrip(
                        stateOf(
                                new HashSet<>(asList(ownPartition, otherPartition)),
                                Collections.emptySet(),
                                true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(ownPartition, otherPartition))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            restartedReader,
                            "localhost",
                            asList(new KafkaPartitionSplit(ownPartition, 100L))));
            enumerator.addReader(restartedReader);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            otherReader,
                            "localhost",
                            asList(new KafkaPartitionSplit(otherPartition, 200L))));
            enumerator.addReader(otherReader);
            final int assignmentCountAfterRecovery = context.getSplitsAssignmentSequence().size();
            assertThat(assignmentCountAfterRecovery).isGreaterThanOrEqualTo(1);

            // The reader restarts and reports a stale split that now belongs to another reader,
            // together with a split it still owns.
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            restartedReader,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(ownPartition, 500L),
                                    new KafkaPartitionSplit(otherPartition, 700L))));
            enumerator.addReader(restartedReader);

            final List<SplitsAssignment<KafkaPartitionSplit>> assignmentsAfterRestart =
                    context.getSplitsAssignmentSequence()
                            .subList(
                                    assignmentCountAfterRecovery,
                                    context.getSplitsAssignmentSequence().size());
            final Map<Integer, List<KafkaPartitionSplit>> assignedSplitsByReader =
                    collectAssignments(assignmentsAfterRestart);
            assertThat(assignedSplitsByReader).containsOnlyKeys(restartedReader);
            assertThat(assignedSplitsByReader.get(restartedReader))
                    .singleElement()
                    .satisfies(
                            split -> {
                                assertThat(split.getTopicPartition()).isEqualTo(ownPartition);
                                assertThat(split.getStartingOffset()).isEqualTo(500L);
                            });
            enumerator.close();
        }
    }

    @Test
    public void addSplitsBackBeforeGateOpensIsHeldUntilAllReadersRegister() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final int parallelism = 2;
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0)), Collections.emptySet(), true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0, "localhost", asList(new KafkaPartitionSplit(p0, 100L))));
            enumerator.addReader(0);
            // Reader 1 is not registered and the gate is still closed, so the returned split is
            // held until all readers have registered.
            enumerator.addSplitsBack(asList(new KafkaPartitionSplit(p1, 300L)), 1);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);

            final Map<Integer, List<KafkaPartitionSplit>> assignedSplitsByReader =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignedSplitsByReader).hasSize(2);
            assertAssignedSplit(assignedSplitsByReader, p0, 100L, parallelism);
            assertAssignedSplit(assignedSplitsByReader, p1, 300L, parallelism);
            enumerator.close();
        }
    }

    @Test
    public void returnedSplitWinsOverOlderRegistrationReportDuringRecovery() throws Throwable {
        for (String assignerType : new String[] {"hash", "round-robin"}) {
            final TopicPartition partition = new TopicPartition(TOPIC, 0);
            final Properties properties =
                    enumeratorProperties(
                            KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
            properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), assignerType);

            try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                    new MockSplitEnumeratorContext<>(1)) {
                final KafkaSourceEnumerator enumerator =
                        withMockAdmin(
                                new KafkaSourceEnumerator(
                                        KafkaSubscriber.getPartitionSetSubscriber(
                                                Collections.singleton(partition)),
                                        fixedOffsetsInitializer(),
                                        fixedOffsetsInitializer(),
                                        properties,
                                        context,
                                        Boundedness.CONTINUOUS_UNBOUNDED,
                                        roundTrip(
                                                stateOf(
                                                        Collections.singleton(partition),
                                                        Collections.emptySet(),
                                                        true))));

                // The returned split is newer than the checkpoint report, but the reader reports
                // the older checkpointed position when it registers after the return.
                enumerator.addSplitsBack(
                        Collections.singletonList(new KafkaPartitionSplit(partition, 200L)), 0);
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                0,
                                "localhost",
                                Collections.singletonList(
                                        new KafkaPartitionSplit(partition, 100L))));
                enumerator.addReader(0);

                final Map<Integer, List<KafkaPartitionSplit>> assignments =
                        collectAssignments(context.getSplitsAssignmentSequence());
                assertThat(assignments.get(0))
                        .singleElement()
                        .satisfies(split -> assertThat(split.getStartingOffset()).isEqualTo(200L));
                enumerator.close();
            }
        }
    }

    @Test
    public void returnedSplitIsPersistedUntilReaderRegisters() throws Throwable {
        final TopicPartition partition = new TopicPartition(TOPIC, 0);
        final Set<TopicPartition> subscribed = Collections.singleton(partition);
        final int parallelism = 2;
        for (String assignerType : new String[] {"hash", "round-robin"}) {
            final Properties properties = assignerTypeProperties(assignerType);
            final KafkaSourceEnumState checkpointState;
            try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                    new MockSplitEnumeratorContext<>(parallelism)) {
                final KafkaSourceEnumerator enumerator =
                        newRestoredEnumerator(
                                context,
                                properties,
                                subscribed,
                                roundTrip(stateOf(subscribed, Collections.emptySet(), true)));
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                0, "localhost", asList(new KafkaPartitionSplit(partition, 100L))));
                enumerator.addReader(0);
                // The reader fails after the checkpointed split was reported, but before the
                // target reader registers. The returned offset must survive a coordinator
                // checkpoint.
                enumerator.addSplitsBack(asList(new KafkaPartitionSplit(partition, 300L)), 0);
                checkpointState = roundTrip(enumerator.snapshotState(1L));
                enumerator.close();
            }
            assertThat(checkpointState.unassignedSplits())
                    .as("assignerType %s", assignerType)
                    .containsExactly(new KafkaPartitionSplit(partition, 300L));

            final int expectedOwner =
                    "round-robin".equals(assignerType)
                            ? 0
                            : KafkaSourceEnumerator.getSplitOwner(partition, parallelism);
            for (boolean discoveryFirst : new boolean[] {false, true}) {
                final Map<Integer, List<KafkaPartitionSplit>> assignments =
                        restoreAndAssign(
                                properties,
                                subscribed,
                                checkpointState,
                                parallelism,
                                discoveryFirst);
                assertThat(assignments)
                        .as("assignerType %s, discoveryFirst %s", assignerType, discoveryFirst)
                        .containsOnlyKeys(expectedOwner);
                assertThat(assignments.get(expectedOwner))
                        .containsExactly(new KafkaPartitionSplit(partition, 300L));
            }
        }
    }

    @Test
    public void returnedSplitsAndOwnReportsAreAssignedButStaleReportsAreIgnoredAfterRestart()
            throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final TopicPartition p2 = new TopicPartition(TOPIC, 2);
        final int parallelism = 2;
        final int restartedReader = KafkaSourceEnumerator.getSplitOwner(p0, parallelism);
        final int otherReader = KafkaSourceEnumerator.getSplitOwner(p1, parallelism);
        assertThat(restartedReader).isNotEqualTo(otherReader);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            restartedReader,
                            "localhost",
                            asList(new KafkaPartitionSplit(p0, 100L))));
            enumerator.addReader(restartedReader);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            otherReader, "localhost", asList(new KafkaPartitionSplit(p1, 200L))));
            enumerator.addReader(otherReader);
            final int assignmentCountAfterRecovery = context.getSplitsAssignmentSequence().size();
            assertThat(assignmentCountAfterRecovery).isGreaterThanOrEqualTo(1);

            // The reader fails, is unregistered, and its uncheckpointed split is returned. Then it
            // restarts and reports its old checkpointed splits, including a stale one that now
            // belongs to another reader.
            context.unregisterReader(restartedReader);
            enumerator.addSplitsBack(asList(new KafkaPartitionSplit(p2, 300L)), restartedReader);
            assertThat(context.getSplitsAssignmentSequence()).hasSize(assignmentCountAfterRecovery);

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            restartedReader,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(p0, 500L),
                                    new KafkaPartitionSplit(p1, 700L))));
            enumerator.addReader(restartedReader);

            final List<SplitsAssignment<KafkaPartitionSplit>> assignmentsAfterRestart =
                    context.getSplitsAssignmentSequence()
                            .subList(
                                    assignmentCountAfterRecovery,
                                    context.getSplitsAssignmentSequence().size());
            final Map<Integer, List<KafkaPartitionSplit>> assignedSplitsByReader =
                    collectAssignments(assignmentsAfterRestart);
            final List<KafkaPartitionSplit> assignedSplits = new ArrayList<>();
            assignedSplitsByReader.values().forEach(assignedSplits::addAll);
            assertThat(assignedSplits)
                    .extracting(KafkaPartitionSplit::getTopicPartition)
                    .containsExactlyInAnyOrder(p0, p2);
            assertAssignedSplit(assignedSplitsByReader, p0, 500L, parallelism);
            assertAssignedSplit(assignedSplitsByReader, p2, 300L, parallelism);
            enumerator.close();
        }
    }

    @Test
    public void historicalReturnedSplitsAreIgnored() throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final int parallelism = 2;
        final int owner0 = KafkaSourceEnumerator.getSplitOwner(p0, parallelism);
        final int owner1 = KafkaSourceEnumerator.getSplitOwner(p1, parallelism);
        assertThat(owner0).isNotEqualTo(owner1);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            owner0, "localhost", asList(new KafkaPartitionSplit(p0, 100L))));
            enumerator.addReader(owner0);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            owner1, "localhost", asList(new KafkaPartitionSplit(p1, 200L))));
            enumerator.addReader(owner1);
            final int assignmentCount = context.getSplitsAssignmentSequence().size();

            // A historical reader returns a split currently owned by another reader.
            enumerator.addSplitsBack(asList(new KafkaPartitionSplit(p0, 999L)), owner1);

            assertThat(context.getSplitsAssignmentSequence()).hasSize(assignmentCount);
            assertThat(enumerator.snapshotState(2L).assignedSplits())
                    .containsExactlyInAnyOrder(
                            new KafkaPartitionSplit(p0, 100L), new KafkaPartitionSplit(p1, 200L));
            enumerator.close();
        }
    }

    @Test
    public void returnedSplitTakesPrecedenceOverCheckpointReportAfterReaderRestart()
            throws Throwable {
        final TopicPartition p0 = new TopicPartition(TOPIC, 0);
        final TopicPartition p1 = new TopicPartition(TOPIC, 1);
        final int parallelism = 2;
        final int owner0 = KafkaSourceEnumerator.getSplitOwner(p0, parallelism);
        final int owner1 = KafkaSourceEnumerator.getSplitOwner(p1, parallelism);
        assertThat(owner0).isNotEqualTo(owner1);
        final KafkaSourceEnumState restoredState =
                roundTrip(stateOf(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(
                                            new HashSet<>(asList(p0, p1))),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    restoredState));
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            owner0, "localhost", asList(new KafkaPartitionSplit(p0, 100L))));
            enumerator.addReader(owner0);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            owner1, "localhost", asList(new KafkaPartitionSplit(p1, 200L))));
            enumerator.addReader(owner1);
            final int assignmentCount = context.getSplitsAssignmentSequence().size();

            // The reader fails and returns its uncheckpointed split, then restarts and reports
            // its older checkpointed split for the same partition.
            context.unregisterReader(owner0);
            enumerator.addSplitsBack(asList(new KafkaPartitionSplit(p0, 300L)), owner0);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            owner0, "localhost", asList(new KafkaPartitionSplit(p0, 100L))));
            enumerator.addReader(owner0);

            final Map<Integer, List<KafkaPartitionSplit>> assignmentsAfterRestart =
                    collectAssignments(
                            context.getSplitsAssignmentSequence()
                                    .subList(
                                            assignmentCount,
                                            context.getSplitsAssignmentSequence().size()));
            assertAssignedSplit(assignmentsAfterRestart, p0, 300L, parallelism);
            enumerator.close();
        }
    }

    @Test
    public void pendingDiscoveredSplitIsPersistedUntilReaderRegisters() throws Throwable {
        final TopicPartition assigned = new TopicPartition(TOPIC, 0);
        final TopicPartition discovered = new TopicPartition(TOPIC, 1);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(assigned, discovered));
        final int parallelism = 2;
        for (String assignerType : new String[] {"hash", "round-robin"}) {
            final Properties properties = assignerTypeProperties(assignerType);
            final KafkaSourceEnumState checkpointState;
            try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                    new MockSplitEnumeratorContext<>(parallelism)) {
                final KafkaSourceEnumerator enumerator =
                        newRestoredEnumerator(
                                context,
                                properties,
                                subscribed,
                                stateOf(
                                        Collections.singleton(assigned),
                                        Collections.emptySet(),
                                        true));
                Whitebox.setInternalState(
                        enumerator,
                        "newDiscoveryOffsetsInitializer",
                        fixedOffsetsInitializer(555L));
                context.registerReader(new ReaderInfo(0, "localhost"));
                enumerator.addReader(0);
                // Discovery finds a new partition, but the gate is still closed because reader 1
                // has not registered yet.
                runPartitionDiscovery(enumerator, context, subscribed);
                assertThat(context.getSplitsAssignmentSequence()).isEmpty();
                checkpointState = roundTrip(enumerator.snapshotState(1L));
                enumerator.close();
            }
            // The fixed stopping offsets initializer also returns offset 0.
            final KafkaPartitionSplit expectedSplit = new KafkaPartitionSplit(discovered, 555L, 0L);
            assertThat(checkpointState.unassignedSplits())
                    .as("assignerType %s", assignerType)
                    .containsExactly(expectedSplit);

            for (boolean discoveryFirst : new boolean[] {false, true}) {
                final List<KafkaPartitionSplit> discoveredSplits = new ArrayList<>();
                restoreAndAssign(
                                properties,
                                subscribed,
                                checkpointState,
                                parallelism,
                                discoveryFirst)
                        .values()
                        .forEach(
                                splits ->
                                        splits.stream()
                                                .filter(
                                                        split ->
                                                                split.getTopicPartition()
                                                                        .equals(discovered))
                                                .forEach(discoveredSplits::add));
                assertThat(discoveredSplits)
                        .as("assignerType %s, discoveryFirst %s", assignerType, discoveryFirst)
                        .containsExactly(expectedSplit);
            }
        }
    }

    @Test
    public void unassignedOnlyRestoreIsGatedUntilAllReadersRegisterWithRoundRobinAssigner()
            throws Throwable {
        final TopicPartition t0 = new TopicPartition("t", 0);
        final TopicPartition z0 = new TopicPartition("z", 0);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(t0, z0));
        // Only an initialized, not yet assigned split is restored; there is no assigned split.
        final KafkaSourceEnumState state =
                roundTrip(
                        new KafkaSourceEnumState(
                                Collections.emptyList(),
                                Collections.singletonList(new KafkaPartitionSplit(z0, 55L)),
                                false,
                                Collections.emptyMap()));
        for (boolean discoveryFirst : new boolean[] {false, true}) {
            try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                            new MockSplitEnumeratorContext<>(2);
                    KafkaSourceEnumerator enumerator =
                            newRestoredEnumerator(
                                    context,
                                    assignerTypeProperties("round-robin"),
                                    subscribed,
                                    state)) {
                enumerator.startPartitionDiscovery();
                if (discoveryFirst) {
                    // List the subscribed partitions, then initialize the newly found t-0.
                    context.runNextOneTimeCallable();
                    context.runNextOneTimeCallable();
                }
                context.registerReader(new ReaderInfo(0, "localhost"));
                enumerator.addReader(0);
                assertThat(context.getSplitsAssignmentSequence())
                        .as("the restored split waits until all readers registered")
                        .isEmpty();
                context.registerReader(new ReaderInfo(1, "localhost"));
                enumerator.addReader(1);
                if (!discoveryFirst) {
                    context.runNextOneTimeCallable();
                    context.runNextOneTimeCallable();
                }

                // Discovery first sorts both splits in one batch. Otherwise z-0 is assigned
                // when the gate opens and t-0 goes to the least loaded reader afterwards.
                final Map<Integer, List<KafkaPartitionSplit>> assignments =
                        collectAssignments(context.getSplitsAssignmentSequence());
                assertThat(assignments.get(discoveryFirst ? 0 : 1))
                        .as("discoveryFirst %s", discoveryFirst)
                        .extracting(
                                KafkaPartitionSplit::getTopicPartition,
                                KafkaPartitionSplit::getStartingOffset)
                        .containsExactly(org.assertj.core.groups.Tuple.tuple(t0, 0L));
                assertThat(assignments.get(discoveryFirst ? 1 : 0))
                        .as("discoveryFirst %s", discoveryFirst)
                        .extracting(
                                KafkaPartitionSplit::getTopicPartition,
                                KafkaPartitionSplit::getStartingOffset)
                        .containsExactly(org.assertj.core.groups.Tuple.tuple(z0, 55L));
            }
        }
    }

    /**
     * Restores an enumerator, runs the first discovery and registers all readers in the given
     * order. Returns every assignment made.
     */
    private static Map<Integer, List<KafkaPartitionSplit>> restoreAndAssign(
            Properties properties,
            Set<TopicPartition> subscribed,
            KafkaSourceEnumState checkpointState,
            int parallelism,
            boolean discoveryFirst)
            throws Throwable {
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(parallelism);
                KafkaSourceEnumerator enumerator =
                        newRestoredEnumerator(context, properties, subscribed, checkpointState)) {
            enumerator.startPartitionDiscovery();
            if (discoveryFirst) {
                context.runNextOneTimeCallable();
            }
            for (int reader = 0; reader < parallelism; reader++) {
                context.registerReader(new ReaderInfo(reader, "localhost"));
                enumerator.addReader(reader);
            }
            if (!discoveryFirst) {
                context.runNextOneTimeCallable();
            }
            return collectAssignments(context.getSplitsAssignmentSequence());
        }
    }

    private static KafkaSourceEnumerator newRestoredEnumerator(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context,
            Properties properties,
            Set<TopicPartition> subscribed,
            KafkaSourceEnumState state) {
        return withMockAdmin(
                new KafkaSourceEnumerator(
                        adminClient -> subscribed,
                        fixedOffsetsInitializer(),
                        fixedOffsetsInitializer(),
                        properties,
                        context,
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        state));
    }

    private static Properties assignerTypeProperties(String assignerType) {
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), assignerType);
        return properties;
    }

    @Test
    public void reportedSplitReplacesPendingDiscoveryCopyDuringHashRecovery() throws Throwable {
        final TopicPartition restored = new TopicPartition(TOPIC, 0);
        final TopicPartition discovered = new TopicPartition(TOPIC, 1);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(restored, discovered));
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(subscribed),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    stateOf(
                                            Collections.singleton(restored),
                                            Collections.emptySet(),
                                            true)));
            Whitebox.setInternalState(
                    enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer());

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(discovered, 100L))));
            context.registerReader(new ReaderInfo(1, "localhost"));

            invokeCheckPartitionChanges(enumerator, subscribed);
            context.runNextOneTimeCallable();
            enumerator.addReader(0);
            enumerator.addReader(1);

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            final List<KafkaPartitionSplit> discoveredAssignments = new ArrayList<>();
            assignments
                    .values()
                    .forEach(
                            splits ->
                                    splits.stream()
                                            .filter(
                                                    split ->
                                                            split.getTopicPartition()
                                                                    .equals(discovered))
                                            .forEach(discoveredAssignments::add));
            assertThat(discoveredAssignments)
                    .singleElement()
                    .satisfies(split -> assertThat(split.getStartingOffset()).isEqualTo(100L));
            enumerator.close();
        }
    }

    @Test
    public void reportedSplitAndBufferedDiscoveryAreSortedTogetherWhenGateOpens() throws Throwable {
        final TopicPartition restored = new TopicPartition("a", 0);
        final TopicPartition buffered = new TopicPartition("b", 0);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(restored, buffered));
        final Properties properties = assignerTypeProperties("round-robin");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(subscribed),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    stateOf(
                                            Collections.singleton(restored),
                                            Collections.emptySet(),
                                            true)));
            Whitebox.setInternalState(
                    enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer(555L));

            // a-0 is assigned in the restored state, so discovery only buffers b-0 while the gate
            // is closed.
            runPartitionDiscovery(enumerator, context, subscribed);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // Reader 0 reports the restored a-0. The gate stays closed until reader 1 registers.
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0, "localhost", asList(new KafkaPartitionSplit(restored, 100L))));
            enumerator.addReader(0);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).containsOnlyKeys(0, 1);
            assertThat(assignments.get(0))
                    .singleElement()
                    .satisfies(
                            split -> {
                                assertThat(split.getTopicPartition()).isEqualTo(restored);
                                assertThat(split.getStartingOffset()).isEqualTo(100L);
                            });
            assertThat(assignments.get(1))
                    .singleElement()
                    .satisfies(
                            split -> {
                                assertThat(split.getTopicPartition()).isEqualTo(buffered);
                                assertThat(split.getStartingOffset()).isEqualTo(555L);
                            });
            enumerator.close();
        }
    }

    @Test
    public void snapshotPrefersReportedSplitOverPendingDiscoveryCopy() throws Throwable {
        final TopicPartition restored = new TopicPartition(TOPIC, 0);
        final TopicPartition discovered = new TopicPartition(TOPIC, 1);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(restored, discovered));
        final int parallelism = 3;
        final Properties properties =
                enumeratorProperties(
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    withMockAdmin(
                            new KafkaSourceEnumerator(
                                    KafkaSubscriber.getPartitionSetSubscriber(subscribed),
                                    fixedOffsetsInitializer(),
                                    fixedOffsetsInitializer(),
                                    properties,
                                    context,
                                    Boundedness.CONTINUOUS_UNBOUNDED,
                                    stateOf(
                                            Collections.singleton(restored),
                                            Collections.emptySet(),
                                            true)));
            Whitebox.setInternalState(
                    enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer(555L));

            // Discovery creates a pending copy of the new partition while the gate is closed.
            runPartitionDiscovery(enumerator, context, subscribed);
            // A reader reports the partition with its checkpointed position. The gate stays closed
            // because only one of three readers has registered.
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0, "localhost", asList(new KafkaPartitionSplit(discovered, 100L))));
            enumerator.addReader(0);

            final KafkaSourceEnumState checkpointState = roundTrip(enumerator.snapshotState(1L));
            assertThat(checkpointState.unassignedSplits())
                    .singleElement()
                    .satisfies(
                            split -> {
                                assertThat(split.getTopicPartition()).isEqualTo(discovered);
                                assertThat(split.getStartingOffset()).isEqualTo(100L);
                            });
            enumerator.close();
        }
    }

    private static void assertAssignedSplit(
            Map<Integer, List<KafkaPartitionSplit>> assignedSplitsByReader,
            TopicPartition partition,
            long expectedOffset,
            int parallelism) {
        final List<Integer> owners = new ArrayList<>();
        final List<Long> offsets = new ArrayList<>();
        for (Map.Entry<Integer, List<KafkaPartitionSplit>> entry :
                assignedSplitsByReader.entrySet()) {
            for (KafkaPartitionSplit split : entry.getValue()) {
                if (split.getTopicPartition().equals(partition)) {
                    owners.add(entry.getKey());
                    offsets.add(split.getStartingOffset());
                }
            }
        }
        assertThat(owners)
                .as("owner of partition %s", partition)
                .containsExactly(KafkaSourceEnumerator.getSplitOwner(partition, parallelism));
        assertThat(offsets)
                .as("starting offset of partition %s", partition)
                .containsExactly(expectedOffset);
    }

    private static void runPartitionDiscovery(
            KafkaSourceEnumerator enumerator,
            MockSplitEnumeratorContext<KafkaPartitionSplit> context,
            Set<TopicPartition> discoveredPartitions)
            throws Throwable {
        invokeCheckPartitionChanges(enumerator, discoveredPartitions);
        context.runNextOneTimeCallable();
    }

    private static void invokeCheckPartitionChanges(
            KafkaSourceEnumerator enumerator, Set<TopicPartition> discoveredPartitions)
            throws Throwable {
        final Method checkPartitionChanges =
                KafkaSourceEnumerator.class.getDeclaredMethod(
                        "checkPartitionChanges", Set.class, Throwable.class);
        checkPartitionChanges.setAccessible(true);
        checkPartitionChanges.invoke(enumerator, discoveredPartitions, null);
    }

    private static KafkaSourceEnumState stateOf(
            Set<TopicPartition> assigned, Set<TopicPartition> unassigned, boolean finished) {
        return stateOf(assigned, unassigned, finished, Collections.emptyList());
    }

    private static KafkaSourceEnumerator withMockAdmin(KafkaSourceEnumerator enumerator) {
        Whitebox.setInternalState(enumerator, "adminClient", new MockAdminClient());
        return enumerator;
    }

    private static KafkaSourceEnumState stateOf(
            Set<TopicPartition> assigned,
            Set<TopicPartition> unassigned,
            boolean finished,
            List<KafkaPartitionSplit> pendingSplits) {
        // Mirrors snapshotState(): a split awaiting assignment is stored as unassigned and
        // replaces the assigned marker of its partition.
        final Map<TopicPartition, KafkaPartitionSplit> unassignedSplits = new HashMap<>();
        for (TopicPartition partition : unassigned) {
            unassignedSplits.put(partition, new KafkaPartitionSplit(partition, 0L));
        }
        for (KafkaPartitionSplit split : pendingSplits) {
            unassignedSplits.put(split.getTopicPartition(), split);
        }
        final Set<KafkaPartitionSplit> assignedSplits = new HashSet<>();
        for (TopicPartition partition : assigned) {
            if (!unassignedSplits.containsKey(partition)) {
                assignedSplits.add(new KafkaPartitionSplit(partition, 0L));
            }
        }
        return new KafkaSourceEnumState(
                assignedSplits, unassignedSplits.values(), finished, Collections.emptyMap());
    }

    private static KafkaSourceEnumState roundTrip(KafkaSourceEnumState state) throws Exception {
        final KafkaSourceEnumStateSerializer serializer = new KafkaSourceEnumStateSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(state));
    }

    private static Set<TopicPartition> partitions(int fromInclusive, int toExclusive) {
        final Set<TopicPartition> result = new HashSet<>();
        for (int partition = fromInclusive; partition < toExclusive; partition++) {
            result.add(new TopicPartition(TOPIC, partition));
        }
        return result;
    }

    private static <T> List<T> asList(T... values) {
        final List<T> result = new ArrayList<>();
        Collections.addAll(result, values);
        return result;
    }

    private static Map<Integer, List<KafkaPartitionSplit>> collectAssignments(
            List<SplitsAssignment<KafkaPartitionSplit>> assignments) {
        final Map<Integer, List<KafkaPartitionSplit>> result = new HashMap<>();
        for (SplitsAssignment<KafkaPartitionSplit> assignment : assignments) {
            for (Map.Entry<Integer, List<KafkaPartitionSplit>> entry :
                    assignment.assignment().entrySet()) {
                result.computeIfAbsent(entry.getKey(), ignored -> new ArrayList<>())
                        .addAll(entry.getValue());
            }
        }
        return result;
    }

    private static Properties enumeratorProperties(String discoveryIntervalKey, String value) {
        final Properties properties = new Properties();
        properties.setProperty(discoveryIntervalKey, value);
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "restore-reassignment-test");
        return properties;
    }

    private static OffsetsInitializer fixedOffsetsInitializer() {
        return fixedOffsetsInitializer(0L);
    }

    private static OffsetsInitializer fixedOffsetsInitializer(long offset) {
        return new OffsetsInitializer() {
            @Override
            public Map<TopicPartition, Long> getPartitionOffsets(
                    Collection<TopicPartition> partitions,
                    PartitionOffsetsRetriever partitionOffsetsRetriever) {
                final Map<TopicPartition, Long> offsets = new HashMap<>();
                for (TopicPartition partition : partitions) {
                    offsets.put(partition, offset);
                }
                return offsets;
            }

            @Override
            public OffsetResetStrategy getAutoOffsetResetStrategy() {
                return OffsetResetStrategy.NONE;
            }
        };
    }
}
