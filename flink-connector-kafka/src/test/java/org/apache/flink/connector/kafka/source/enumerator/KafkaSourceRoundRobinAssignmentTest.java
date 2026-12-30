/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.mock.Whitebox;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the round-robin split assigner of {@link KafkaSourceEnumerator}. */
public class KafkaSourceRoundRobinAssignmentTest {

    @Test
    public void freshStartBalancesMultipleTopics() throws Throwable {
        // 2 topics x 4 partitions with parallelism 8.
        final Set<TopicPartition> twoTopics = multiTopicPartitions(2, 4);
        assertRoundRobinFreshStart(twoTopics, 8);
        assertThat(freshStart(twoTopics, 8)).hasSize(8);
        freshStart(twoTopics, 8).forEach((reader, splits) -> assertThat(splits).hasSize(1));

        // 3 topics x 16 partitions with parallelism 48.
        final Set<TopicPartition> threeTopics = multiTopicPartitions(3, 16);
        assertRoundRobinFreshStart(threeTopics, 48);
        freshStart(threeTopics, 48).forEach((reader, splits) -> assertThat(splits).hasSize(1));

        // 120 partitions with parallelism 120.
        assertRoundRobinFreshStart(multiTopicPartitions(2, 60), 120);
    }

    @Test
    public void freshStartRoundRobinIsDeterministic() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(3, 5);
        final Map<Integer, List<KafkaPartitionSplit>> first = freshStart(partitions, 7);
        for (int run = 0; run < 10; run++) {
            final Map<Integer, List<KafkaPartitionSplit>> next = freshStart(partitions, 7);
            assertThat(describe(next)).isEqualTo(describe(first));
        }
        // Sorted order is handed out round-robin: partition at index i goes to reader i % 7.
        final List<TopicPartition> sorted = sortedPartitions(partitions);
        final Map<Integer, List<TopicPartition>> expected = new HashMap<>();
        for (int i = 0; i < sorted.size(); i++) {
            expected.computeIfAbsent(i % 7, ignored -> new ArrayList<>()).add(sorted.get(i));
        }
        expected.values().forEach(list -> list.sort(ComparatorHolder.PARTITION_ORDER));
        final Map<Integer, List<TopicPartition>> actual = new HashMap<>();
        first.forEach(
                (reader, splits) ->
                        actual.put(
                                reader,
                                splits.stream()
                                        .map(KafkaPartitionSplit::getTopicPartition)
                                        .sorted(ComparatorHolder.PARTITION_ORDER)
                                        .collect(Collectors.toList())));
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void roundRobinAssignmentFixesSkewedMultiTopicLoad() throws Throwable {
        // topic-b has 100 partitions while topic-a has 1 partition. With parallelism 8 round-robin
        // assignment spreads the 101 partitions as evenly as possible.
        final Set<TopicPartition> partitions = new HashSet<>();
        partitions.add(new TopicPartition("topic-a", 0));
        for (int partition = 0; partition < 100; partition++) {
            partitions.add(new TopicPartition("topic-b", partition));
        }
        final int parallelism = 8;
        final Map<Integer, List<KafkaPartitionSplit>> assignments =
                freshStartDetailed(partitions, parallelism, roundRobinProperties());
        assertThat(assignments).hasSize(parallelism);
        final List<Integer> counts = new ArrayList<>();
        assignments.values().forEach(splits -> counts.add(splits.size()));
        counts.sort(Collections.reverseOrder());
        assertThat(counts.subList(0, 5)).containsOnly(13);
        assertThat(counts.subList(5, 8)).containsOnly(12);
        assertThat(ownersOf(assignments).keySet()).containsExactlyInAnyOrderElementsOf(partitions);
    }

    @Test
    public void hashAssignerKeepsHistoricalOwners() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(3, 4);
        final int parallelism = 8;
        final Map<Integer, List<KafkaPartitionSplit>> assignments =
                freshStartDetailed(partitions, parallelism, baseProperties());
        final Map<TopicPartition, Integer> owners = ownersOf(assignments);
        assertThat(owners).hasSize(partitions.size());
        for (TopicPartition tp : partitions) {
            assertThat(owners.get(tp))
                    .as("owner of %s", tp)
                    .isEqualTo(KafkaSourceEnumerator.getSplitOwner(tp, parallelism));
        }
    }

    @Test
    public void invalidAssignerTypeFailsAtEnumeratorCreation() throws Throwable {
        final Properties properties = baseProperties();
        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), "unknown");
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            assertThatThrownBy(
                            () ->
                                    new KafkaSourceEnumerator(
                                            adminClient -> Collections.emptySet(),
                                            fixedOffsetsInitializer(),
                                            fixedOffsetsInitializer(),
                                            properties,
                                            context,
                                            Boundedness.CONTINUOUS_UNBOUNDED,
                                            restoredState(
                                                    Collections.emptySet(),
                                                    Collections.emptySet(),
                                                    false)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("unknown");
        }
    }

    @Test
    public void restoredHashSkewedStateIsRebalancedWhenSwitchingToRoundRobin() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(2, 4);
        final int oldParallelism = 4;
        final int newParallelism = 8;
        final KafkaSourceEnumState restoredState =
                roundTrip(restoredState(partitions, Collections.emptySet(), true));

        final Map<Integer, List<KafkaPartitionSplit>> reportedByOldReader = new HashMap<>();
        for (TopicPartition tp : partitions) {
            final int oldOwner = KafkaSourceEnumerator.getSplitOwner(tp, oldParallelism);
            reportedByOldReader
                    .computeIfAbsent(oldOwner, ignored -> new ArrayList<>())
                    .add(new KafkaPartitionSplit(tp, 100L + offsetOf(tp)));
        }
        final Properties properties = roundRobinProperties();
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(newParallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            properties,
                            restoredState,
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);

            for (int subtask = 0; subtask < newParallelism; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                reportedByOldReader.getOrDefault(
                                        subtask, Collections.emptyList())));
                enumerator.addReader(subtask);
                if (subtask < newParallelism - 1) {
                    assertThat(context.getSplitsAssignmentSequence()).isEmpty();
                }
            }

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).hasSize(newParallelism);
            assignments.values().forEach(splits -> assertThat(splits).hasSize(1));

            final List<TopicPartition> sorted = sortedPartitions(partitions);
            for (int reader = 0; reader < newParallelism; reader++) {
                final KafkaPartitionSplit split = assignments.get(reader).get(0);
                assertThat(split.getTopicPartition()).isEqualTo(sorted.get(reader));
                // Reported checkpoint offsets are preserved.
                assertThat(split.getStartingOffset())
                        .isEqualTo(100L + offsetOf(sorted.get(reader)));
            }
            assertThat(enumerator.snapshotState(1L).unassignedSplits()).isEmpty();
            enumerator.close();
        }
    }

    @Test
    public void roundRobinRestoreWithDifferentParallelismStaysBalanced() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(2, 4);
        final int newParallelism = 4;
        final KafkaSourceEnumState restoredState =
                roundTrip(restoredState(partitions, Collections.emptySet(), true));
        // Operator state was repartitioned, so every reader reports two splits.
        final List<TopicPartition> sorted = sortedPartitions(partitions);
        final Map<Integer, List<KafkaPartitionSplit>> reportedByOldReader = new HashMap<>();
        for (int i = 0; i < sorted.size(); i++) {
            final TopicPartition tp = sorted.get(i);
            reportedByOldReader
                    .computeIfAbsent(i % newParallelism, ignored -> new ArrayList<>())
                    .add(new KafkaPartitionSplit(tp, 300L + offsetOf(tp)));
        }
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(newParallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            restoredState,
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < newParallelism; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                reportedByOldReader.getOrDefault(
                                        subtask, Collections.emptyList())));
                enumerator.addReader(subtask);
            }
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).hasSize(newParallelism);
            assignments.values().forEach(splits -> assertThat(splits).hasSize(2));
            for (int reader = 0; reader < newParallelism; reader++) {
                final Set<TopicPartition> actual =
                        new HashSet<>(
                                assignments.get(reader).stream()
                                        .map(KafkaPartitionSplit::getTopicPartition)
                                        .collect(Collectors.toList()));
                assertThat(actual)
                        .containsExactlyInAnyOrder(sorted.get(reader), sorted.get(reader + 4));
            }
            enumerator.close();
        }
    }

    @Test
    public void discoveryBeforeGateOpenUsesReportedOffsets() throws Throwable {
        final TopicPartition p0 = new TopicPartition("topic-a", 0);
        final TopicPartition p1 = new TopicPartition("topic-a", 1);
        final Set<TopicPartition> partitions = new HashSet<>();
        partitions.add(p0);
        partitions.add(p1);
        final KafkaSourceEnumState restoredState =
                roundTrip(
                        restoredState(
                                new HashSet<>(Collections.singletonList(p0)),
                                Collections.emptySet(),
                                true));
        final Properties properties = roundRobinProperties();

        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            properties,
                            restoredState,
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(p0, 555L))));
            enumerator.addReader(0);
            // Discovery arrives while the gate is still closed; p0 overlaps the reported split.
            invokeCheckPartitionChanges(enumerator, partitions);
            context.runNextOneTimeCallable();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);

            final Map<TopicPartition, KafkaPartitionSplit> assigned =
                    assignedSplitsByPartition(
                            collectAssignments(context.getSplitsAssignmentSequence()));
            assertThat(assigned).hasSize(2);
            assertThat(assigned.get(p0).getStartingOffset()).isEqualTo(555L);
            assertThat(assigned.get(p1).getStartingOffset()).isEqualTo(0L);
            enumerator.close();
        }
    }

    @Test
    public void newPartitionGoesToLeastLoadedReader() throws Throwable {
        final Set<TopicPartition> initial = new HashSet<>();
        initial.add(new TopicPartition("topic-a", 0));
        initial.add(new TopicPartition("topic-a", 1));
        initial.add(new TopicPartition("topic-b", 0));
        final TopicPartition added = new TopicPartition("topic-b", 1);
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            restoredState(Collections.emptySet(), Collections.emptySet(), false),
                            initial,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < 2; subtask++) {
                context.registerReader(new ReaderInfo(subtask, "localhost"));
                enumerator.addReader(subtask);
            }
            invokeCheckPartitionChanges(enumerator, initial);
            context.runNextOneTimeCallable();
            final Map<Integer, List<KafkaPartitionSplit>> initialAssignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            // Sorted order: topic-a-0 -> 0, topic-a-1 -> 1, topic-b-0 -> 0.
            assertThat(ownersOf(initialAssignments))
                    .containsEntry(new TopicPartition("topic-a", 0), 0)
                    .containsEntry(new TopicPartition("topic-a", 1), 1)
                    .containsEntry(new TopicPartition("topic-b", 0), 0);
            context.getSplitsAssignmentSequence().clear();

            final Set<TopicPartition> discovered = new HashSet<>(initial);
            discovered.add(added);
            invokeCheckPartitionChanges(enumerator, discovered);
            context.runNextOneTimeCallable();

            final Map<Integer, List<KafkaPartitionSplit>> newAssignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            // Reader 0 has 2 splits, reader 1 has 1, so the new partition goes to reader 1.
            assertThat(ownersOf(newAssignments)).containsEntry(added, 1).hasSize(1);
            enumerator.close();
        }
    }

    @Test
    public void returnedSplitKeepsItsOwnerAtUnchangedParallelism() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(2, 2);
        final int parallelism = 4;
        final Map<TopicPartition, Integer> owners =
                ownersOf(freshStartDetailed(partitions, parallelism, roundRobinProperties()));
        final TopicPartition failed = partitions.iterator().next();
        final int owner = owners.get(failed);

        final KafkaSourceEnumState restoredState =
                restoredState(partitions, Collections.emptySet(), true);
        final Map<Integer, List<KafkaPartitionSplit>> reportedByReader = new HashMap<>();
        for (TopicPartition tp : partitions) {
            reportedByReader
                    .computeIfAbsent(owners.get(tp), ignored -> new ArrayList<>())
                    .add(new KafkaPartitionSplit(tp, 77L));
        }
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            roundTrip(restoredState),
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < parallelism; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                reportedByReader.getOrDefault(subtask, Collections.emptyList())));
                enumerator.addReader(subtask);
            }
            context.getSplitsAssignmentSequence().clear();

            enumerator.addSplitsBack(
                    Collections.singletonList(new KafkaPartitionSplit(failed, 77L)), owner);
            final Map<TopicPartition, Integer> reassignedOwners =
                    ownersOf(collectAssignments(context.getSplitsAssignmentSequence()));
            assertThat(reassignedOwners).containsEntry(failed, owner).hasSize(1);
            enumerator.close();
        }
    }

    @Test
    public void roundRobinRestoreDoesNotWaitForFirstDiscovery() throws Throwable {
        // Registration first: the gate opens with the restored split only, and the partition
        // found later goes to the least loaded reader.
        assertRestoredOwners(true);
        // Discovery first: both splits are sorted and assigned in one batch when the gate opens.
        assertRestoredOwners(false);
    }

    private void assertRestoredOwners(boolean registerFirst) throws Throwable {
        final TopicPartition discovered = new TopicPartition("a", 0);
        final TopicPartition restored = new TopicPartition("b", 0);
        final Properties properties = roundRobinProperties();
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(2);
                KafkaSourceEnumerator enumerator =
                        newEnumerator(
                                context,
                                properties,
                                restoredState(
                                        Collections.singleton(restored),
                                        Collections.emptySet(),
                                        true),
                                new HashSet<>(asList(discovered, restored)),
                                Boundedness.CONTINUOUS_UNBOUNDED)) {
            enumerator.start();
            if (!registerFirst) {
                context.runNextOneTimeCallable();
                context.runNextOneTimeCallable();
            }
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(restored, 100L))));
            enumerator.addReader(0);
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);
            if (registerFirst) {
                assertThat(ownersOf(collectAssignments(context.getSplitsAssignmentSequence())))
                        .containsOnlyKeys(restored);
                context.runNextOneTimeCallable();
                context.runNextOneTimeCallable();
            }
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(ownersOf(assignments))
                    .as("registerFirst %s", registerFirst)
                    .containsEntry(discovered, registerFirst ? 1 : 0)
                    .containsEntry(restored, registerFirst ? 0 : 1);
            assertThat(assignedSplitsByPartition(assignments).get(restored).getStartingOffset())
                    .isEqualTo(100L);
        }
    }

    @Test
    public void periodicDiscoveryContinuesAfterRestoreWithNoNewPartitions() throws Throwable {
        final TopicPartition restored = new TopicPartition("b", 0);
        final TopicPartition added = new TopicPartition("a", 0);
        final Set<TopicPartition> subscribed = new HashSet<>(Collections.singleton(restored));
        final Properties properties = roundRobinProperties();
        properties.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "1000");
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(2);
                KafkaSourceEnumerator enumerator =
                        newEnumerator(
                                context,
                                properties,
                                restoredState(
                                        Collections.singleton(restored),
                                        Collections.emptySet(),
                                        true),
                                subscribed,
                                Boundedness.CONTINUOUS_UNBOUNDED)) {
            enumerator.start();
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(restored, 123L))));
            enumerator.addReader(0);
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);
            // The gate opens once all readers registered, without waiting for discovery.
            assertThat(context.getSplitsAssignmentSequence()).hasSize(1);
            assertThat(context.getPeriodicCallables()).hasSize(1);
            context.runPeriodicCallable(0);
            assertThat(context.getSplitsAssignmentSequence()).hasSize(1);
            subscribed.add(added);
            context.runPeriodicCallable(0);
            assertThat(context.getOneTimeCallables()).hasSize(1);
            context.runNextOneTimeCallable();
            assertThat(ownersOf(collectAssignments(context.getSplitsAssignmentSequence())))
                    .containsEntry(restored, 0)
                    .containsEntry(added, 1);
        }
    }

    @Test
    public void boundedRestoreWithoutPartitionChangesFinishesAfterRegistration() throws Throwable {
        final TopicPartition p0 = new TopicPartition("a", 0);
        final Set<TopicPartition> subscribed = Collections.singleton(p0);
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(2);
                KafkaSourceEnumerator enumerator =
                        newEnumerator(
                                context,
                                roundRobinProperties(),
                                restoredState(subscribed, Collections.emptySet(), true),
                                subscribed,
                                Boundedness.BOUNDED)) {
            enumerator.start();
            context.registerReader(new ReaderInfo(0, "localhost"));
            enumerator.addReader(0);
            context.runNextOneTimeCallable();
            assertThat(context.hasNoMoreSplits(0)).isFalse();
            // The partition was already finished at the checkpoint.
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            assertThat(context.hasNoMoreSplits(0)).isTrue();
            assertThat(context.hasNoMoreSplits(1)).isTrue();
        }
    }

    @Test
    public void historicalReaderCannotOverwriteCurrentOwnersReturnedOffset() throws Throwable {
        final TopicPartition partition = new TopicPartition("topic", 0);
        final Set<TopicPartition> subscribed = Collections.singleton(partition);
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(2);
                KafkaSourceEnumerator enumerator =
                        newEnumerator(
                                context,
                                roundRobinProperties(),
                                restoredState(subscribed, Collections.emptySet(), true),
                                subscribed,
                                Boundedness.CONTINUOUS_UNBOUNDED)) {
            context.registerReader(new ReaderInfo(0, "localhost"));
            enumerator.addReader(0);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            1, "localhost", asList(new KafkaPartitionSplit(partition, 10L))));
            enumerator.addReader(1);
            assertThat(ownersOf(collectAssignments(context.getSplitsAssignmentSequence())))
                    .containsEntry(partition, 0);
            context.getSplitsAssignmentSequence().clear();

            // Both readers fail before the next checkpoint. The old owner returns last.
            context.unregisterReader(0);
            context.unregisterReader(1);
            enumerator.addSplitsBack(asList(new KafkaPartitionSplit(partition, 70L)), 0);
            enumerator.addSplitsBack(asList(new KafkaPartitionSplit(partition, 10L)), 1);
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            context.registerReader(new ReaderInfo(0, "localhost"));
            enumerator.addReader(0);
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).containsOnlyKeys(0);
            assertThat(assignments.get(0)).containsExactly(new KafkaPartitionSplit(partition, 70L));
        }
    }

    @Test
    public void boundedPartialRestartSignalsEveryRestartedReader() throws Throwable {
        for (Properties properties : asList(baseProperties(), roundRobinProperties())) {
            for (List<Integer> registrationOrder : asList(asList(0, 1), asList(1, 0))) {
                assertBoundedPartialRestartSignalsEveryRestartedReader(
                        properties, registrationOrder);
            }
        }
    }

    private void assertBoundedPartialRestartSignalsEveryRestartedReader(
            Properties properties, List<Integer> registrationOrder) throws Throwable {
        final int parallelism = 3;
        final Set<TopicPartition> subscribed = multiTopicPartitions(1, 6);
        final List<TopicPartition> sorted = sortedPartitions(subscribed);
        final List<Integer> completionSignals = new ArrayList<>();
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<KafkaPartitionSplit>(parallelism) {
                            @Override
                            public void signalNoMoreSplits(int subtask) {
                                completionSignals.add(subtask);
                            }
                        };
                KafkaSourceEnumerator enumerator =
                        newEnumerator(
                                context,
                                properties,
                                restoredState(subscribed, Collections.emptySet(), true),
                                subscribed,
                                Boundedness.BOUNDED)) {
            enumerator.start();
            context.runNextOneTimeCallable();
            final List<KafkaPartitionSplit> reported = new ArrayList<>();
            for (TopicPartition partition : sorted) {
                reported.add(new KafkaPartitionSplit(partition, 10L, 50L));
            }
            context.registerReader(ReaderInfo.createReaderInfo(0, "localhost", reported));
            enumerator.addReader(0);
            for (int reader = 1; reader < parallelism; reader++) {
                context.registerReader(new ReaderInfo(reader, "localhost"));
                enumerator.addReader(reader);
            }
            assertThat(completionSignals).containsExactlyInAnyOrder(0, 1, 2);
            final Map<Integer, List<KafkaPartitionSplit>> firstAssignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(firstAssignments.get(0)).isNotEmpty();
            assertThat(firstAssignments.get(1)).isNotEmpty();
            completionSignals.clear();

            // Readers 0 and 1 fail together; reader 2 keeps running.
            for (int reader : asList(0, 1)) {
                context.unregisterReader(reader);
                enumerator.addSplitsBack(firstAssignments.get(reader), reader);
            }
            // The restarted readers report nothing because their splits were returned.
            final int firstReader = registrationOrder.get(0);
            context.registerReader(new ReaderInfo(firstReader, "localhost"));
            enumerator.addReader(firstReader);
            // Splits returned by the other failed reader must not delay this reader's completion.
            assertThat(completionSignals)
                    .as("assigner properties %s, order %s", properties, registrationOrder)
                    .containsExactly(firstReader);
            assertThat(collectAssignments(context.getSplitsAssignmentSequence()).get(firstReader))
                    .hasSize(2 * firstAssignments.get(firstReader).size());
            final int secondReader = registrationOrder.get(1);
            context.registerReader(new ReaderInfo(secondReader, "localhost"));
            enumerator.addReader(secondReader);

            assertThat(completionSignals)
                    .as("assigner properties %s, order %s", properties, registrationOrder)
                    .containsExactlyInAnyOrder(0, 1);
            final Map<Integer, List<KafkaPartitionSplit>> allAssignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            for (int reader : asList(0, 1)) {
                assertThat(allAssignments.get(reader))
                        .hasSize(2 * firstAssignments.get(reader).size());
            }
        }
    }

    @Test
    public void statefulSplitOwnerSelectorIsInvokedOncePerSplit() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(1, 4);
        final int[] invocations = {0};
        final KafkaSourceEnumerator.SplitOwnerSelector alternatingSelector =
                (split, numReaders) -> invocations[0]++ % numReaders;
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(2);
                KafkaSourceEnumerator enumerator =
                        KafkaSourceEnumerator.forDynamicSource(
                                adminClient -> partitions,
                                fixedOffsetsInitializer(),
                                fixedOffsetsInitializer(),
                                baseProperties(),
                                context,
                                Boundedness.CONTINUOUS_UNBOUNDED,
                                restoredState(Collections.emptySet(), partitions, true),
                                alternatingSelector)) {
            enumerator.start();
            for (int reader = 0; reader < 2; reader++) {
                context.registerReader(new ReaderInfo(reader, "localhost"));
                enumerator.addReader(reader);
            }
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(ownersOf(assignments).keySet()).isEqualTo(partitions);
            assertThat(assignments.get(0)).hasSize(2);
            assertThat(assignments.get(1)).hasSize(2);
            assertThat(invocations[0]).isEqualTo(partitions.size());
        }
    }

    @Test
    public void returnedSplitIsAssignedToNewOwnerChosenByStatefulSelector() throws Throwable {
        final TopicPartition partition = new TopicPartition("t", 0);
        final List<Integer> selectedOwners = new ArrayList<>();
        final KafkaSourceEnumerator.SplitOwnerSelector alternatingSelector =
                (split, numReaders) -> {
                    final int owner = selectedOwners.size() % numReaders;
                    selectedOwners.add(owner);
                    return owner;
                };
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(2);
                KafkaSourceEnumerator enumerator =
                        KafkaSourceEnumerator.forDynamicSource(
                                adminClient -> Collections.singleton(partition),
                                fixedOffsetsInitializer(),
                                fixedOffsetsInitializer(),
                                baseProperties(),
                                context,
                                Boundedness.CONTINUOUS_UNBOUNDED,
                                new KafkaSourceEnumState(
                                        Collections.emptyList(),
                                        Collections.singletonList(
                                                new KafkaPartitionSplit(partition, 5000L)),
                                        true),
                                alternatingSelector)) {
            enumerator.start();
            for (int reader = 0; reader < 2; reader++) {
                context.registerReader(new ReaderInfo(reader, "localhost"));
                enumerator.addReader(reader);
            }
            assertThat(context.getSplitsAssignmentSequence()).hasSize(1);

            // Reader 0 fails. The selector moves the returned split to reader 1, which is already
            // registered and will not register again.
            context.unregisterReader(0);
            enumerator.addSplitsBack(
                    Collections.singletonList(new KafkaPartitionSplit(partition, 5000L)), 0);
            context.registerReader(new ReaderInfo(0, "localhost"));
            enumerator.addReader(0);

            assertThat(selectedOwners).containsExactly(0, 1);
            final List<SplitsAssignment<KafkaPartitionSplit>> sequence =
                    context.getSplitsAssignmentSequence();
            assertThat(sequence).hasSize(2);
            assertThat(sequence.get(1).assignment())
                    .containsOnlyKeys(1)
                    .extractingByKey(1)
                    .satisfies(
                            splits ->
                                    assertThat(splits)
                                            .extracting(
                                                    KafkaPartitionSplit::getTopicPartition,
                                                    KafkaPartitionSplit::getStartingOffset)
                                            .containsExactly(
                                                    org.assertj.core.groups.Tuple.tuple(
                                                            partition, 5000L)));
            assertThat(enumerator.snapshotState(1L).unassignedSplits()).isEmpty();
        }
    }

    @Test
    public void boundedReturnedSplitWaitsForTheNextAttemptOfItsReader() throws Throwable {
        final TopicPartition partition = new TopicPartition("t", 0);
        final KafkaPartitionSplit split = new KafkaPartitionSplit(partition, 5000L, 6000L);
        final List<Integer> selectedOwners = new ArrayList<>();
        final KafkaSourceEnumerator.SplitOwnerSelector alternatingSelector =
                (s, numReaders) -> {
                    final int owner = selectedOwners.size() % numReaders;
                    selectedOwners.add(owner);
                    return owner;
                };
        final List<String> events = new ArrayList<>();
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<KafkaPartitionSplit>(2) {
                            @Override
                            public void assignSplits(
                                    SplitsAssignment<KafkaPartitionSplit> assignment) {
                                super.assignSplits(assignment);
                                assignment
                                        .assignment()
                                        .forEach(
                                                (reader, splits) ->
                                                        splits.forEach(
                                                                s ->
                                                                        events.add(
                                                                                "assign-"
                                                                                        + reader)));
                            }

                            @Override
                            public void signalNoMoreSplits(int subtask) {
                                events.add("end-" + subtask);
                            }
                        };
                KafkaSourceEnumerator enumerator =
                        KafkaSourceEnumerator.forDynamicSource(
                                adminClient -> Collections.singleton(partition),
                                fixedOffsetsInitializer(),
                                fixedOffsetsInitializer(),
                                baseProperties(),
                                context,
                                Boundedness.BOUNDED,
                                new KafkaSourceEnumState(
                                        Collections.emptyList(),
                                        Collections.singletonList(split),
                                        true),
                                alternatingSelector)) {
            enumerator.start();
            context.runNextOneTimeCallable();
            for (int reader = 0; reader < 2; reader++) {
                context.registerReader(new ReaderInfo(reader, "localhost"));
                enumerator.addReader(reader);
            }
            assertThat(events).containsExactly("assign-0", "end-0", "end-1");
            events.clear();

            // Reader 1 already received NoMoreSplits and may have finished, so the returned split
            // must stay with reader 0 and wait for its next attempt instead of being reassigned by
            // the selector.
            context.unregisterReader(0);
            enumerator.addSplitsBack(Collections.singletonList(split), 0);
            assertThat(events).isEmpty();
            context.registerReader(new ReaderInfo(0, "localhost"));
            enumerator.addReader(0);

            assertThat(events).containsExactly("assign-0", "end-0");
            assertThat(selectedOwners).containsExactly(0);
            assertThat(
                            assignedSplitsByPartition(
                                            collectAssignments(
                                                    context.getSplitsAssignmentSequence()))
                                    .get(partition))
                    .isEqualTo(split);
            assertThat(enumerator.snapshotState(1L).unassignedSplits()).isEmpty();
        }
    }

    @Test
    public void ownerSelectionIsDeferredUntilAllReadersRegister() throws Throwable {
        final TopicPartition assigned = new TopicPartition("topic", 0);
        final TopicPartition unassigned = new TopicPartition("topic", 1);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(assigned, unassigned));
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            baseProperties(),
                            roundTrip(
                                    restoredState(
                                            Collections.singleton(assigned),
                                            Collections.singleton(unassigned),
                                            true)),
                            subscribed,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            enumerator.start();
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(assigned, 100L))));
            enumerator.addReader(0);

            final Map<TopicPartition, Integer> ownersBeforeOpen =
                    enumerator.getRecordedSplitOwners();
            assertThat(ownersBeforeOpen).isEmpty();
            assertThat(enumerator.getPendingSplitsByPartition()).containsOnlyKeys(unassigned);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);

            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(ownersOf(assignments))
                    .containsEntry(assigned, KafkaSourceEnumerator.getSplitOwner(assigned, 2))
                    .containsEntry(unassigned, KafkaSourceEnumerator.getSplitOwner(unassigned, 2));
            final Map<TopicPartition, KafkaPartitionSplit> splits =
                    assignedSplitsByPartition(assignments);
            assertThat(splits.get(assigned).getStartingOffset()).isEqualTo(100L);
            assertThat(splits.get(unassigned).getStartingOffset()).isEqualTo(0L);
            assertThat(enumerator.getPendingSplitsByPartition()).isEmpty();
            enumerator.close();
        }
    }

    @Test
    public void dynamicChildAddReaderDoesNotReadRegisteredReaders() throws Throwable {
        final TopicPartition partition = new TopicPartition("topic", 0);
        final CountingRegisteredReadersContext context = new CountingRegisteredReadersContext(2);
        try (context;
                KafkaSourceEnumerator enumerator =
                        KafkaSourceEnumerator.forDynamicSource(
                                adminClient -> Collections.singleton(partition),
                                fixedOffsetsInitializer(),
                                fixedOffsetsInitializer(),
                                baseProperties(),
                                context,
                                Boundedness.CONTINUOUS_UNBOUNDED,
                                new KafkaSourceEnumState(
                                        Collections.emptyList(),
                                        Collections.singletonList(
                                                new KafkaPartitionSplit(partition, 42L)),
                                        true),
                                (split, numReaders) -> 0)) {
            enumerator.start();
            context.registerReader(new ReaderInfo(0, "localhost"));
            final int readsBeforeAddReader = context.registeredReadersCalls;

            enumerator.addReader(0);

            assertThat(context.registeredReadersCalls).isEqualTo(readsBeforeAddReader);
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments).containsOnlyKeys(0);
            assertThat(assignments.get(0)).containsExactly(new KafkaPartitionSplit(partition, 42L));
        }
    }

    @Test
    public void dynamicChildAssignsPendingSplitsWithoutWaitingForAllReaders() throws Throwable {
        final TopicPartition assigned = new TopicPartition("topic", 0);
        final TopicPartition unassigned = new TopicPartition("topic", 1);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(assigned, unassigned));
        // A snapshot taken while both splits awaited reassignment stores them as unassigned, and
        // the assigned marker of the first partition is replaced by its pending copy.
        final KafkaSourceEnumState state =
                roundTrip(
                        new KafkaSourceEnumState(
                                Collections.emptyList(),
                                asList(
                                        new KafkaPartitionSplit(assigned, 42L),
                                        new KafkaPartitionSplit(unassigned, 43L)),
                                true,
                                Collections.emptyMap()));
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<>(2);
                KafkaSourceEnumerator enumerator =
                        KafkaSourceEnumerator.forDynamicSource(
                                adminClient -> subscribed,
                                fixedOffsetsInitializer(),
                                fixedOffsetsInitializer(),
                                baseProperties(),
                                context,
                                Boundedness.CONTINUOUS_UNBOUNDED,
                                state,
                                (split, numReaders) -> 0)) {
            enumerator.start();
            context.registerReader(new ReaderInfo(0, "localhost"));
            enumerator.addReader(0);
            final Map<TopicPartition, KafkaPartitionSplit> assignedSplits =
                    assignedSplitsByPartition(
                            collectAssignments(context.getSplitsAssignmentSequence()));
            assertThat(assignedSplits.get(assigned).getStartingOffset()).isEqualTo(42L);
            assertThat(assignedSplits.get(unassigned).getStartingOffset()).isEqualTo(43L);
            assertThat(enumerator.snapshotState(1L).unassignedSplits()).isEmpty();
        }
    }

    @Test
    public void boundedRestartOnlySignalsTheNewReaderAttempt() throws Throwable {
        final TopicPartition partition = new TopicPartition("topic", 0);
        final Set<TopicPartition> subscribed = Collections.singleton(partition);
        final List<Integer> completionSignals = new ArrayList<>();
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                        new MockSplitEnumeratorContext<KafkaPartitionSplit>(2) {
                            @Override
                            public void signalNoMoreSplits(int subtask) {
                                completionSignals.add(subtask);
                            }
                        };
                KafkaSourceEnumerator enumerator =
                        newEnumerator(
                                context,
                                roundRobinProperties(),
                                restoredState(subscribed, Collections.emptySet(), true),
                                subscribed,
                                Boundedness.BOUNDED)) {
            enumerator.start();
            context.runNextOneTimeCallable();
            final ReaderInfo reader =
                    ReaderInfo.createReaderInfo(
                            0, "localhost", asList(new KafkaPartitionSplit(partition, 10L, 50L)));
            context.registerReader(reader);
            enumerator.addReader(0);
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);
            assertThat(completionSignals).containsExactlyInAnyOrder(0, 1);
            completionSignals.clear();

            context.unregisterReader(0);
            enumerator.addSplitsBack(Collections.emptyList(), 0);
            context.registerReader(reader);
            enumerator.addReader(0);
            assertThat(completionSignals).containsExactly(0);
        }
    }

    @Test
    public void staleReportAfterGateOpenIsIgnored() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(2, 2);
        final int parallelism = 2;
        final KafkaSourceEnumState restoredState =
                roundTrip(restoredState(partitions, Collections.emptySet(), true));
        final List<TopicPartition> sorted = sortedPartitions(partitions);
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            restoredState,
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            // Reader 0 reports the first two sorted partitions and reader 1 the last two; after
            // full reassignment reader 0 owns indices 0 and 2, reader 1 owns indices 1 and 3.
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(sorted.get(0), 10L),
                                    new KafkaPartitionSplit(sorted.get(1), 11L))));
            enumerator.addReader(0);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            1,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(sorted.get(2), 12L),
                                    new KafkaPartitionSplit(sorted.get(3), 13L))));
            enumerator.addReader(1);
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(ownersOf(assignments))
                    .containsEntry(sorted.get(0), 0)
                    .containsEntry(sorted.get(1), 1)
                    .containsEntry(sorted.get(2), 0)
                    .containsEntry(sorted.get(3), 1);
            context.getSplitsAssignmentSequence().clear();

            // Reader 0 restarts reporting its own split plus a stale split now owned by reader 1.
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            asList(
                                    new KafkaPartitionSplit(sorted.get(0), 10L),
                                    new KafkaPartitionSplit(sorted.get(1), 11L))));
            enumerator.addReader(0);

            final Map<TopicPartition, List<Integer>> ownersByPartition = new HashMap<>();
            collectAssignments(context.getSplitsAssignmentSequence())
                    .forEach(
                            (reader, splits) ->
                                    splits.forEach(
                                            split ->
                                                    ownersByPartition
                                                            .computeIfAbsent(
                                                                    split.getTopicPartition(),
                                                                    ignored -> new ArrayList<>())
                                                            .add(reader)));
            assertThat(ownersByPartition).containsOnlyKeys(sorted.get(0));
            assertThat(ownersByPartition.get(sorted.get(0))).containsExactly(0);
            enumerator.close();
        }
    }

    @Test
    public void boundedReassignmentSignalsNoMoreSplitsAfterGateOpens() throws Throwable {
        final TopicPartition p0 = new TopicPartition("topic-a", 0);
        final TopicPartition p1 = new TopicPartition("topic-a", 1);
        final TopicPartition p2 = new TopicPartition("topic-a", 2);
        final Set<TopicPartition> subscribed = new HashSet<>(asList(p0, p1, p2));
        final KafkaSourceEnumState restoredState =
                roundTrip(
                        restoredState(new HashSet<>(asList(p0, p1)), Collections.emptySet(), true));
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            restoredState,
                            subscribed,
                            Boundedness.BOUNDED);
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(p0, 100L))));
            invokeCheckPartitionChanges(enumerator, subscribed);
            context.runNextOneTimeCallable();
            enumerator.addReader(0);
            assertThat(context.hasNoMoreSplits(0)).isFalse();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            1,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(p1, 101L))));
            enumerator.addReader(1);

            assertThat(context.hasNoMoreSplits(0)).isTrue();
            assertThat(context.hasNoMoreSplits(1)).isTrue();
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(assignments.get(0)).hasSize(2);
            assertThat(assignments.get(1)).hasSize(1);
            assertThat(ownersOf(assignments))
                    .containsEntry(p0, 0)
                    .containsEntry(p1, 1)
                    .containsEntry(p2, 0);
            enumerator.close();
        }
    }

    @Test
    public void sameAssignerTypeSameParallelismKeepsPersistedOwnersAndOffsets() throws Throwable {
        final TopicPartition a0 = new TopicPartition("a", 0);
        final TopicPartition b0 = new TopicPartition("b", 0);
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        owners.put(a0, 1);
        owners.put(b0, 0);
        final KafkaSourceEnumState state =
                roundTrip(
                        new KafkaSourceEnumState(
                                asList(
                                        new KafkaPartitionSplit(a0, 0L),
                                        new KafkaPartitionSplit(b0, 0L)),
                                Collections.emptyList(),
                                true,
                                Collections.emptyMap(),
                                owners,
                                2));
        final Map<Integer, List<KafkaPartitionSplit>> reportedByReader = new HashMap<>();
        // Report in the reverse order of the sorted assignment to verify the stored owners win.
        reportedByReader.put(0, Collections.singletonList(new KafkaPartitionSplit(b0, 100L)));
        reportedByReader.put(1, Collections.singletonList(new KafkaPartitionSplit(a0, 200L)));
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            state,
                            new HashSet<>(asList(a0, b0)),
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask : new int[] {0, 1}) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                reportedByReader.getOrDefault(subtask, Collections.emptyList())));
                enumerator.addReader(subtask);
            }
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(ownersOf(assignments)).containsEntry(a0, 1).containsEntry(b0, 0);
            assertThat(assignments.get(0).get(0).getStartingOffset()).isEqualTo(100L);
            assertThat(assignments.get(1).get(0).getStartingOffset()).isEqualTo(200L);

            final KafkaSourceEnumState snapshot = enumerator.snapshotState(1L);
            assertThat(snapshot.splitOwners()).containsEntry(a0, 1).containsEntry(b0, 0);
            assertThat(snapshot.assignmentParallelism()).isEqualTo(2);
            enumerator.close();
        }
    }

    @Test
    public void snapshotWhileGateClosedKeepsLoadedOwners() throws Throwable {
        final TopicPartition a0 = new TopicPartition("a", 0);
        final TopicPartition b0 = new TopicPartition("b", 0);
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        owners.put(a0, 1);
        owners.put(b0, 0);
        final KafkaSourceEnumState state =
                new KafkaSourceEnumState(
                        asList(new KafkaPartitionSplit(a0, 0L), new KafkaPartitionSplit(b0, 0L)),
                        Collections.emptyList(),
                        true,
                        Collections.emptyMap(),
                        owners,
                        2);
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            state,
                            new HashSet<>(asList(a0, b0)),
                            Boundedness.CONTINUOUS_UNBOUNDED);
            final KafkaSourceEnumState snapshot = roundTrip(enumerator.snapshotState(1L));
            assertThat(snapshot.splitOwners()).containsEntry(a0, 1).containsEntry(b0, 0);
            assertThat(snapshot.assignmentParallelism()).isEqualTo(2);
            enumerator.close();
        }
    }

    @Test
    public void switchingAssignerTypeAtSameParallelismReassignsOnceAndThenReusesOwners()
            throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(2, 2);
        final List<TopicPartition> sorted = sortedPartitions(partitions);
        final int parallelism = 4;
        final Map<TopicPartition, Integer> roundRobinOwners = new HashMap<>();
        for (int i = 0; i < sorted.size(); i++) {
            roundRobinOwners.put(sorted.get(i), i);
        }
        final KafkaSourceEnumState roundRobinState =
                new KafkaSourceEnumState(
                        sorted.stream()
                                .map(tp -> new KafkaPartitionSplit(tp, 0L))
                                .collect(Collectors.toList()),
                        Collections.emptyList(),
                        true,
                        Collections.emptyMap(),
                        roundRobinOwners,
                        parallelism);

        // Round-robin to hash at unchanged parallelism: owners follow the hash formula.
        final Map<Integer, List<KafkaPartitionSplit>> reportedByOldOwner = new HashMap<>();
        for (TopicPartition tp : sorted) {
            reportedByOldOwner
                    .computeIfAbsent(roundRobinOwners.get(tp), ignored -> new ArrayList<>())
                    .add(new KafkaPartitionSplit(tp, 100L + offsetOf(tp)));
        }
        final Map<TopicPartition, Integer> hashOwners;
        final KafkaSourceEnumState hashSnapshot;
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            baseProperties(),
                            roundRobinState,
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < parallelism; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                reportedByOldOwner.getOrDefault(subtask, Collections.emptyList())));
                enumerator.addReader(subtask);
            }
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            hashOwners = ownersOf(assignments);
            for (TopicPartition tp : sorted) {
                assertThat(hashOwners.get(tp))
                        .as("hash owner of %s", tp)
                        .isEqualTo(KafkaSourceEnumerator.getSplitOwner(tp, parallelism));
                assertThat(assignedSplitsByPartition(assignments).get(tp).getStartingOffset())
                        .isEqualTo(100L + offsetOf(tp));
            }
            assertThat(hashOwners).isNotEqualTo(roundRobinOwners);
            hashSnapshot = roundTrip(enumerator.snapshotState(1L));
            enumerator.close();
        }
        assertThat(hashSnapshot.splitOwners()).isEmpty();
        assertThat(hashSnapshot.assignmentParallelism()).isEqualTo(0);

        // Hash to round-robin at unchanged parallelism: one reassignment, then owners are reused.
        final KafkaSourceEnumState switched =
                restoreRoundRobinAndSnapshot(hashSnapshot, partitions);
        assertThat(switched.splitOwners()).isEqualTo(roundRobinOwners);
        assertThat(switched.assignmentParallelism()).isEqualTo(parallelism);

        final KafkaSourceEnumState reused = restoreRoundRobinAndSnapshot(switched, partitions);
        assertThat(reused.splitOwners()).isEqualTo(roundRobinOwners);
        assertThat(reused.assignmentParallelism()).isEqualTo(parallelism);
    }

    private KafkaSourceEnumState restoreRoundRobinAndSnapshot(
            KafkaSourceEnumState state, Set<TopicPartition> partitions) throws Throwable {
        final List<TopicPartition> sorted = sortedPartitions(partitions);
        final int parallelism = sorted.size();
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            roundTrip(state),
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < parallelism; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                Collections.singletonList(
                                        new KafkaPartitionSplit(sorted.get(subtask), 500L))));
                enumerator.addReader(subtask);
            }
            final Map<TopicPartition, Integer> owners =
                    ownersOf(collectAssignments(context.getSplitsAssignmentSequence()));
            final KafkaSourceEnumState snapshot = roundTrip(enumerator.snapshotState(1L));
            enumerator.close();
            return snapshot;
        }
    }

    @Test
    public void parallelismChangeReassignsPersistedOwners() throws Throwable {
        final Set<TopicPartition> partitions = multiTopicPartitions(2, 2);
        final List<TopicPartition> sorted = sortedPartitions(partitions);
        final Map<TopicPartition, Integer> oldOwners = new HashMap<>();
        oldOwners.put(sorted.get(0), 1);
        oldOwners.put(sorted.get(1), 0);
        oldOwners.put(sorted.get(2), 1);
        oldOwners.put(sorted.get(3), 0);
        final KafkaSourceEnumState state =
                roundTrip(
                        new KafkaSourceEnumState(
                                sorted.stream()
                                        .map(tp -> new KafkaPartitionSplit(tp, 0L))
                                        .collect(Collectors.toList()),
                                Collections.emptyList(),
                                true,
                                Collections.emptyMap(),
                                oldOwners,
                                2));
        final int newParallelism = 4;
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(newParallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            state,
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < newParallelism; subtask++) {
                context.registerReader(
                        ReaderInfo.createReaderInfo(
                                subtask,
                                "localhost",
                                Collections.singletonList(
                                        new KafkaPartitionSplit(sorted.get(subtask), 0L))));
                enumerator.addReader(subtask);
            }
            final Map<TopicPartition, Integer> newOwners =
                    ownersOf(collectAssignments(context.getSplitsAssignmentSequence()));
            for (int i = 0; i < sorted.size(); i++) {
                assertThat(newOwners.get(sorted.get(i))).isEqualTo(i % newParallelism);
            }
            final KafkaSourceEnumState snapshot = enumerator.snapshotState(1L);
            assertThat(snapshot.splitOwners()).isEqualTo(newOwners);
            assertThat(snapshot.assignmentParallelism()).isEqualTo(newParallelism);
            enumerator.close();
        }
    }

    @Test
    public void parallelismChangeWithoutReportedSplitsDiscardsPersistedOwners() throws Throwable {
        final TopicPartition finished = new TopicPartition("topic-a", 0);
        final TopicPartition discovered = new TopicPartition("topic-a", 1);
        // The only partition has reached its stopping offset, so no reader reports it.
        final KafkaSourceEnumState state =
                roundTrip(
                        new KafkaSourceEnumState(
                                Collections.singletonList(new KafkaPartitionSplit(finished, 0L)),
                                Collections.emptyList(),
                                true,
                                Collections.emptyMap(),
                                Collections.singletonMap(finished, 1),
                                2));

        final KafkaSourceEnumState scaledOut;
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(4)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            state,
                            Collections.singleton(finished),
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < 4; subtask++) {
                context.registerReader(new ReaderInfo(subtask, "localhost"));
                enumerator.addReader(subtask);
            }
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            scaledOut = roundTrip(enumerator.snapshotState(1L));
            enumerator.close();
        }
        assertThat(scaledOut.splitOwners()).isEmpty();
        assertThat(scaledOut.assignmentParallelism()).isZero();

        // Scaling back to the original parallelism must not revive the owners selected at it.
        final Set<TopicPartition> partitions = new HashSet<>(asList(finished, discovered));
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            scaledOut,
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < 2; subtask++) {
                context.registerReader(new ReaderInfo(subtask, "localhost"));
                enumerator.addReader(subtask);
            }
            invokeCheckPartitionChanges(enumerator, partitions);
            context.runNextOneTimeCallable();

            assertThat(ownersOf(collectAssignments(context.getSplitsAssignmentSequence())))
                    .isEqualTo(Collections.singletonMap(discovered, 0));
            enumerator.close();
        }
    }

    @Test
    public void closedGateReportIsDeliveredToPersistedOwner() throws Throwable {
        final TopicPartition p0 = new TopicPartition("topic-a", 0);
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        owners.put(p0, 1);
        final KafkaSourceEnumState state =
                new KafkaSourceEnumState(
                        Collections.singletonList(new KafkaPartitionSplit(p0, 0L)),
                        Collections.emptyList(),
                        true,
                        Collections.emptyMap(),
                        owners,
                        2);
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(2)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            roundRobinProperties(),
                            state,
                            Collections.singleton(p0),
                            Boundedness.CONTINUOUS_UNBOUNDED);
            // Reader 0 reports the split even though the stored owner is reader 1.
            context.registerReader(
                    ReaderInfo.createReaderInfo(
                            0,
                            "localhost",
                            Collections.singletonList(new KafkaPartitionSplit(p0, 42L))));
            enumerator.addReader(0);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            context.registerReader(new ReaderInfo(1, "localhost"));
            enumerator.addReader(1);
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            assertThat(ownersOf(assignments)).containsEntry(p0, 1).hasSize(1);
            assertThat(assignments.get(1).get(0).getStartingOffset()).isEqualTo(42L);
            enumerator.close();
        }
    }

    // -----------------------------------------------------------------------------

    private void assertRoundRobinFreshStart(Set<TopicPartition> partitions, int parallelism)
            throws Throwable {
        final Map<Integer, List<KafkaPartitionSplit>> assignments =
                freshStartDetailed(partitions, parallelism, roundRobinProperties());
        assertThat(assignments).hasSize(parallelism);
        final int min = assignments.values().stream().mapToInt(List::size).min().orElse(0);
        final int max = assignments.values().stream().mapToInt(List::size).max().orElse(0);
        assertThat(max - min).as("split count spread").isLessThanOrEqualTo(1);
        assertThat(assignments.values().stream().mapToInt(List::size).sum())
                .isEqualTo(partitions.size());
        assertThat(ownersOf(assignments).keySet()).containsExactlyInAnyOrderElementsOf(partitions);
    }

    private Map<Integer, List<KafkaPartitionSplit>> freshStart(
            Set<TopicPartition> partitions, int parallelism) throws Throwable {
        return freshStartDetailed(partitions, parallelism, roundRobinProperties());
    }

    private Map<Integer, List<KafkaPartitionSplit>> freshStartDetailed(
            Set<TopicPartition> partitions, int parallelism, Properties properties)
            throws Throwable {
        try (MockSplitEnumeratorContext<KafkaPartitionSplit> context =
                new MockSplitEnumeratorContext<>(parallelism)) {
            final KafkaSourceEnumerator enumerator =
                    newEnumerator(
                            context,
                            properties,
                            restoredState(Collections.emptySet(), Collections.emptySet(), false),
                            partitions,
                            Boundedness.CONTINUOUS_UNBOUNDED);
            for (int subtask = 0; subtask < parallelism; subtask++) {
                context.registerReader(new ReaderInfo(subtask, "localhost"));
                enumerator.addReader(subtask);
            }
            invokeCheckPartitionChanges(enumerator, partitions);
            context.runNextOneTimeCallable();
            final Map<Integer, List<KafkaPartitionSplit>> assignments =
                    collectAssignments(context.getSplitsAssignmentSequence());
            enumerator.close();
            return assignments;
        }
    }

    private KafkaSourceEnumerator newEnumerator(
            MockSplitEnumeratorContext<KafkaPartitionSplit> context,
            Properties properties,
            KafkaSourceEnumState state,
            Set<TopicPartition> subscribedPartitions,
            Boundedness boundedness)
            throws Throwable {
        final KafkaSourceEnumerator enumerator =
                new KafkaSourceEnumerator(
                        adminClient -> subscribedPartitions,
                        fixedOffsetsInitializer(),
                        fixedOffsetsInitializer(),
                        properties,
                        context,
                        boundedness,
                        state);
        Whitebox.setInternalState(enumerator, "adminClient", new MockAdminClient());
        Whitebox.setInternalState(
                enumerator, "newDiscoveryOffsetsInitializer", fixedOffsetsInitializer());
        return enumerator;
    }

    private static KafkaSourceEnumState restoredState(
            Collection<TopicPartition> assigned,
            Collection<TopicPartition> unassigned,
            boolean initialDiscoveryFinished) {
        final List<KafkaPartitionSplit> assignedSplits =
                assigned.stream()
                        .map(tp -> new KafkaPartitionSplit(tp, 0L))
                        .collect(Collectors.toList());
        final List<KafkaPartitionSplit> unassignedSplits =
                unassigned.stream()
                        .map(tp -> new KafkaPartitionSplit(tp, 0L))
                        .collect(Collectors.toList());
        return new KafkaSourceEnumState(assignedSplits, unassignedSplits, initialDiscoveryFinished);
    }

    private static final class CountingRegisteredReadersContext
            extends MockSplitEnumeratorContext<KafkaPartitionSplit> {
        private int registeredReadersCalls;

        private CountingRegisteredReadersContext(int parallelism) {
            super(parallelism);
        }

        @Override
        public Map<Integer, ReaderInfo> registeredReaders() {
            registeredReadersCalls++;
            return super.registeredReaders();
        }
    }

    private static final class NoopOffsetsRetriever
            implements OffsetsInitializer.PartitionOffsetsRetriever {
        @Override
        public Map<TopicPartition, Long> committedOffsets(Collection<TopicPartition> partitions) {
            return Collections.emptyMap();
        }

        @Override
        public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions) {
            final Map<TopicPartition, Long> result = new HashMap<>();
            for (TopicPartition partition : partitions) {
                result.put(partition, 0L);
            }
            return result;
        }

        @Override
        public Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition> partitions) {
            final Map<TopicPartition, Long> result = new HashMap<>();
            for (TopicPartition partition : partitions) {
                result.put(partition, 0L);
            }
            return result;
        }

        @Override
        public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(
                Map<TopicPartition, Long> timestampsToSearch) {
            return Collections.emptyMap();
        }
    }

    private static Properties baseProperties() {
        final Properties properties = new Properties();
        properties.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1");
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "round-robin-assignment-test");
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        return properties;
    }

    private static Properties roundRobinProperties() {
        final Properties properties = baseProperties();
        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), "round-robin");
        return properties;
    }

    private static OffsetsInitializer fixedOffsetsInitializer() {
        return new OffsetsInitializer() {
            @Override
            public Map<TopicPartition, Long> getPartitionOffsets(
                    Collection<TopicPartition> partitions,
                    PartitionOffsetsRetriever partitionOffsetsRetriever) {
                final Map<TopicPartition, Long> offsets = new HashMap<>();
                for (TopicPartition partition : partitions) {
                    offsets.put(partition, 0L);
                }
                return offsets;
            }

            @Override
            public OffsetResetStrategy getAutoOffsetResetStrategy() {
                return OffsetResetStrategy.NONE;
            }
        };
    }

    private static Set<TopicPartition> multiTopicPartitions(
            int topicCount, int partitionsPerTopic) {
        final Set<TopicPartition> result = new HashSet<>();
        for (int topic = 0; topic < topicCount; topic++) {
            for (int partition = 0; partition < partitionsPerTopic; partition++) {
                result.add(new TopicPartition("topic-" + topic, partition));
            }
        }
        return result;
    }

    private static List<TopicPartition> sortedPartitions(Set<TopicPartition> partitions) {
        final List<TopicPartition> sorted = new ArrayList<>(partitions);
        sorted.sort(ComparatorHolder.PARTITION_ORDER);
        return sorted;
    }

    private static int offsetOf(TopicPartition tp) {
        return Integer.parseInt(tp.topic().substring("topic-".length())) * 1000 + tp.partition();
    }

    private static <T> List<T> asList(T... values) {
        final List<T> result = new ArrayList<>();
        Collections.addAll(result, values);
        return result;
    }

    private static Map<TopicPartition, Integer> ownersOf(
            Map<Integer, List<KafkaPartitionSplit>> assignments) {
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        assignments.forEach(
                (reader, splits) ->
                        splits.forEach(
                                split -> {
                                    assertThat(owners).doesNotContainKey(split.getTopicPartition());
                                    owners.put(split.getTopicPartition(), reader);
                                }));
        return owners;
    }

    private static Map<TopicPartition, KafkaPartitionSplit> assignedSplitsByPartition(
            Map<Integer, List<KafkaPartitionSplit>> assignments) {
        final Map<TopicPartition, KafkaPartitionSplit> result = new HashMap<>();
        assignments
                .values()
                .forEach(
                        splits ->
                                splits.forEach(
                                        split -> result.put(split.getTopicPartition(), split)));
        return result;
    }

    private static Map<Integer, List<String>> describe(
            Map<Integer, List<KafkaPartitionSplit>> assignments) {
        final Map<Integer, List<KafkaPartitionSplit>> sorted = new TreeMap<>(assignments);
        final Map<Integer, List<String>> result = new LinkedHashMap<>();
        sorted.forEach(
                (reader, splits) -> {
                    final List<String> ids = new ArrayList<>();
                    splits.forEach(split -> ids.add(split.splitId()));
                    Collections.sort(ids);
                    result.put(reader, ids);
                });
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

    private static void invokeCheckPartitionChanges(
            KafkaSourceEnumerator enumerator, Set<TopicPartition> discoveredPartitions)
            throws Throwable {
        final Method checkPartitionChanges =
                KafkaSourceEnumerator.class.getDeclaredMethod(
                        "checkPartitionChanges", Set.class, Throwable.class);
        checkPartitionChanges.setAccessible(true);
        checkPartitionChanges.invoke(enumerator, discoveredPartitions, null);
    }

    private static KafkaSourceEnumState roundTrip(KafkaSourceEnumState state) throws Exception {
        final KafkaSourceEnumStateSerializer serializer = new KafkaSourceEnumStateSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(state));
    }

    private static final class ComparatorHolder {
        private static final java.util.Comparator<TopicPartition> PARTITION_ORDER =
                java.util.Comparator.comparing(TopicPartition::topic)
                        .thenComparingInt(TopicPartition::partition);
    }
}
