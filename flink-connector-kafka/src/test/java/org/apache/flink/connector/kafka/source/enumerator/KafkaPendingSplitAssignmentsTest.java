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

import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link KafkaPendingSplitAssignments}. */
public class KafkaPendingSplitAssignmentsTest {

    private static final TopicPartition P0 = new TopicPartition("a", 0);
    private static final TopicPartition P1 = new TopicPartition("a", 1);
    private static final TopicPartition P2 = new TopicPartition("b", 0);

    @Test
    public void bufferedSplitsKeepLatestPositionAndNoOwner() {
        final KafkaPendingSplitAssignments assignments =
                new KafkaPendingSplitAssignments(
                        KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.ROUND_ROBIN));

        assignments.bufferPendingSplits(
                Arrays.asList(split(P0, 10L), split(P0, 20L), split(P1, 30L)));

        assertThat(assignments.hasPendingSplits()).isTrue();
        assertThat(assignments.isPending(P0)).isTrue();
        assertThat(assignments.isPending(P2)).isFalse();
        assertThat(assignments.getPendingSplitsByPartition())
                .containsEntry(P0, split(P0, 20L))
                .containsEntry(P1, split(P1, 30L))
                .hasSize(2);
        // No owner is selected while the recovery gate is closed.
        assertThat(assignments.getRecordedSplitOwners()).isEmpty();
        assertThat(assignments.getRecordedOwner(P0, 2)).isEqualTo(-1);
        assertThat(assignments.hasPendingSplitsFor(0)).isFalse();
        assertThat(assignments.hasPendingSplitsFor(1)).isFalse();
    }

    @Test
    public void enqueueDeduplicatesAndSortsSplitsByPartition() {
        final KafkaPendingSplitAssignments assignments = roundRobinAssignments();

        final List<KafkaPartitionSplit> enqueued =
                assignments.enqueuePendingSplits(
                        Arrays.asList(split(P2, 1L), split(P0, 10L), split(P2, 2L), split(P1, 20L)),
                        2);

        assertThat(enqueued).containsExactly(split(P0, 10L), split(P1, 20L), split(P2, 2L));
        assertThat(assignments.getPendingSplitsByPartition())
                .containsEntry(P0, split(P0, 10L))
                .containsEntry(P1, split(P1, 20L))
                .containsEntry(P2, split(P2, 2L));
        assertThat(assignments.hasPendingSplitsFor(0)).isTrue();
        assertThat(assignments.hasPendingSplitsFor(1)).isTrue();
    }

    @Test
    public void hashAssignerDoesNotRequirePartitionOrder() {
        final KafkaPendingSplitAssignments assignments =
                new KafkaPendingSplitAssignments(
                        KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.HASH));

        final List<KafkaPartitionSplit> enqueued =
                assignments.enqueuePendingSplits(Arrays.asList(split(P2, 1L), split(P0, 2L)), 4);

        assertThat(enqueued).containsExactly(split(P2, 1L), split(P0, 2L));
        assertThat(assignments.getRecordedOwner(P0, 4))
                .isEqualTo(KafkaSourceEnumerator.getSplitOwner(P0, 4));
        assertThat(assignments.getRecordedOwner(P2, 4))
                .isEqualTo(KafkaSourceEnumerator.getSplitOwner(P2, 4));
    }

    @Test
    public void takePendingSplitsGroupsByReaderAndKeepsRecordedOwners() {
        final KafkaPendingSplitAssignments assignments = roundRobinAssignments();
        assignments.enqueuePendingSplits(
                Arrays.asList(split(P0, 0L), split(P1, 0L), split(P2, 0L)), 2);

        final Map<Integer, List<KafkaPartitionSplit>> taken =
                assignments.takePendingSplits(Collections.singleton(0), 2);

        assertThat(taken).containsOnlyKeys(0);
        assertThat(taken.get(0)).containsExactly(split(P0, 0L), split(P2, 0L));
        assertThat(assignments.getPendingSplitsByPartition()).containsOnlyKeys(P1);
        assertThat(assignments.getRecordedSplitOwners()).containsKeys(P0, P1, P2);
        assertThat(assignments.hasPendingSplitsFor(0)).isFalse();
        assertThat(assignments.hasPendingSplitsFor(1)).isTrue();
        assertThat(assignments.getRecordedOwner(P0, 2)).isEqualTo(0);

        final Map<Integer, List<KafkaPartitionSplit>> remaining =
                assignments.takePendingSplits(new HashSet<>(Arrays.asList(0, 1)), 2);
        assertThat(remaining).containsOnlyKeys(1);
        assertThat(remaining.get(1)).containsExactly(split(P1, 0L));
        assertThat(assignments.hasPendingSplits()).isFalse();
        assertThat(assignments.hasPendingSplitsFor(0)).isFalse();
        assertThat(assignments.hasPendingSplitsFor(1)).isFalse();
    }

    @Test
    public void replacingPendingSplitMovesItToNewOwner() {
        final KafkaPendingSplitAssignments assignments = roundRobinAssignments();
        assignments.enqueuePendingSplits(Arrays.asList(split(P0, 0L), split(P1, 0L)), 2);
        assertThat(assignments.hasPendingSplitsFor(0)).isTrue();
        assertThat(assignments.hasPendingSplitsFor(1)).isTrue();

        assignments.enqueueSplitsWithFixedOwner(Collections.singletonList(split(P0, 99L)), 2, 1);

        assertThat(assignments.hasPendingSplitsFor(0)).isFalse();
        assertThat(assignments.hasPendingSplitsFor(1)).isTrue();
        assertThat(assignments.takePendingSplits(Collections.singleton(0), 2)).isEmpty();
        final Map<Integer, List<KafkaPartitionSplit>> taken =
                assignments.takePendingSplits(Collections.singleton(1), 2);
        assertThat(taken).containsOnlyKeys(1);
        assertThat(taken.get(1)).containsExactly(split(P0, 99L), split(P1, 0L));
        assertThat(assignments.hasPendingSplits()).isFalse();
        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P0, 1).containsEntry(P1, 1);
    }

    @Test
    public void enqueueWithFixedOwnerDoesNotInvokeSelector() {
        final KafkaSplitOwnerAssigner assigner =
                (split, numReaders, assignment) -> {
                    throw new AssertionError("assign() must not be invoked");
                };
        final KafkaPendingSplitAssignments assignments = new KafkaPendingSplitAssignments(assigner);

        assignments.enqueueSplitsWithFixedOwner(Arrays.asList(split(P0, 0L), split(P1, 0L)), 2, 1);

        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P0, 1).containsEntry(P1, 1);
        assertThat(assignments.getPendingSplitsByPartition()).containsOnlyKeys(P0, P1);
        assertThat(assignments.hasPendingSplitsFor(0)).isFalse();
        assertThat(assignments.hasPendingSplitsFor(1)).isTrue();
    }

    @Test
    public void parallelismChangeRebuildsPendingOwnersInPartitionOrder() {
        final KafkaPendingSplitAssignments assignments = roundRobinAssignments();
        assignments.enqueuePendingSplits(Arrays.asList(split(P1, 0L), split(P0, 0L)), 2);
        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P0, 0).containsEntry(P1, 1);

        // The new parallelism triggers a rebuild of the pending splits before assigning P2.
        assignments.enqueuePendingSplits(Collections.singletonList(split(P2, 0L)), 4);

        assertThat(assignments.getRecordedSplitOwners())
                .containsEntry(P0, 0)
                .containsEntry(P1, 1)
                .containsEntry(P2, 2);
        assertThat(assignments.getRecordedOwner(P0, 4)).isEqualTo(0);
        assertThat(assignments.getRecordedOwner(P0, 2)).isEqualTo(-1);
        assertThat(assignments.hasPendingSplitsFor(0)).isTrue();
        assertThat(assignments.hasPendingSplitsFor(1)).isTrue();
        assertThat(assignments.hasPendingSplitsFor(2)).isTrue();
        assertThat(assignments.hasPendingSplitsFor(3)).isFalse();
    }

    @Test
    public void parallelismChangeMovesPendingPartitionsBetweenOwners() {
        final KafkaPendingSplitAssignments assignments = roundRobinAssignments();
        assignments.enqueuePendingSplits(Arrays.asList(split(P0, 0L), split(P1, 0L)), 1);
        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P0, 0).containsEntry(P1, 0);
        assertThat(assignments.hasPendingSplitsFor(0)).isTrue();

        // With two readers, P0 remains assigned to reader 0 and P1 moves to reader 1. The stale
        // owner index entry must be removed from reader 0.
        assignments.enqueuePendingSplits(Collections.singletonList(split(P2, 0L)), 2);

        assertThat(assignments.getRecordedSplitOwners())
                .containsEntry(P0, 0)
                .containsEntry(P1, 1)
                .containsEntry(P2, 0);
        assertThat(assignments.hasPendingSplitsFor(0)).isTrue();
        assertThat(assignments.hasPendingSplitsFor(1)).isTrue();

        final Map<Integer, List<KafkaPartitionSplit>> takenByReader0 =
                assignments.takePendingSplits(Collections.singleton(0), 2);
        assertThat(takenByReader0).containsOnlyKeys(0);
        assertThat(takenByReader0.get(0)).containsExactly(split(P0, 0L), split(P2, 0L));
        final Map<Integer, List<KafkaPartitionSplit>> takenByReader1 =
                assignments.takePendingSplits(Collections.singleton(1), 2);
        assertThat(takenByReader1).containsOnlyKeys(1);
        assertThat(takenByReader1.get(1)).containsExactly(split(P1, 0L));
        assertThat(assignments.hasPendingSplits()).isFalse();
    }

    @Test
    public void restoredOwnersSurviveClearingBufferedSplitsAndContinueRoundRobin() {
        final KafkaPendingSplitAssignments assignments = roundRobinAssignments();
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        owners.put(P0, 0);
        owners.put(P1, 1);
        assignments.restoreOwners(owners, 2, 2);

        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P0, 0).containsEntry(P1, 1);
        assertThat(assignments.assignmentParallelism()).isEqualTo(2);
        assertThat(assignments.getRecordedOwner(P0, 2)).isEqualTo(0);
        assertThat(assignments.getRecordedOwner(P0, 4)).isEqualTo(-1);

        assignments.bufferPendingSplits(Collections.singletonList(split(P2, 0L)));
        assertThat(assignments.isPending(P2)).isTrue();
        assignments.clearBufferedSplits();
        assertThat(assignments.hasPendingSplits()).isFalse();
        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P0, 0).containsEntry(P1, 1);

        assignments.enqueuePendingSplits(Collections.singletonList(split(P2, 0L)), 2);
        assertThat(assignments.getRecordedSplitOwners())
                .containsEntry(P0, 0)
                .containsEntry(P1, 1)
                .containsEntry(P2, 0);
        assertThat(assignments.assignerType()).isEqualTo(KafkaSplitAssignerType.ROUND_ROBIN);
    }

    @Test
    public void restoredOwnersAreDiscardedWhenParallelismChanges() {
        final KafkaPendingSplitAssignments assignments = roundRobinAssignments();
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        owners.put(P0, 1);
        owners.put(P1, 0);
        assignments.restoreOwners(owners, 2, 4);

        // Owners selected at another parallelism are not loaded, even before a split is enqueued.
        assertThat(assignments.getRecordedSplitOwners()).isEmpty();
        assertThat(assignments.assignmentParallelism()).isEqualTo(-1);

        assignments.enqueuePendingSplits(Collections.singletonList(split(P2, 0L)), 4);

        assertThat(assignments.getRecordedSplitOwners()).containsOnlyKeys(P2);
        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P2, 0).hasSize(1);
        assertThat(assignments.assignmentParallelism()).isEqualTo(4);
        assertThat(assignments.getRecordedOwner(P0, 4)).isEqualTo(-1);
    }

    @Test
    public void hashAssignerRecordsOwnersForLookup() {
        final KafkaPendingSplitAssignments assignments =
                new KafkaPendingSplitAssignments(
                        KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.HASH));

        assignments.enqueuePendingSplits(Collections.singletonList(split(P0, 0L)), 4);

        final int expected = KafkaSourceEnumerator.getSplitOwner(P0, 4);
        assertThat(assignments.getRecordedSplitOwners()).containsEntry(P0, expected);
        assertThat(assignments.getRecordedOwner(P0, 4)).isEqualTo(expected);
    }

    @Test
    public void hashLookupFallsBackToFormula() {
        final TopicPartition p3 = new TopicPartition("b", 1);
        final KafkaPendingSplitAssignments assignments =
                new KafkaPendingSplitAssignments(
                        KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.HASH));

        // No recorded owner is loaded yet, so the lookup derives the owner from the partition.
        assertThat(assignments.getRecordedOwner(p3, 4))
                .isEqualTo(KafkaSourceEnumerator.getSplitOwner(p3, 4));

        assignments.enqueuePendingSplits(Collections.singletonList(split(P0, 0L)), 4);
        // A different parallelism and an unknown partition both fall back to the formula.
        assertThat(assignments.getRecordedOwner(P0, 2))
                .isEqualTo(KafkaSourceEnumerator.getSplitOwner(P0, 2));
        assertThat(assignments.getRecordedOwner(p3, 2))
                .isEqualTo(KafkaSourceEnumerator.getSplitOwner(p3, 2));
    }

    @Test
    public void customSelectorLookupReturnsMinusOne() {
        final KafkaPendingSplitAssignments assignments =
                new KafkaPendingSplitAssignments((split, numReaders, owners) -> 0);

        assertThat(assignments.assignerType()).isNull();
        assertThat(assignments.getRecordedOwner(P0, 2)).isEqualTo(-1);
    }

    private static KafkaPendingSplitAssignments roundRobinAssignments() {
        return new KafkaPendingSplitAssignments(
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.ROUND_ROBIN));
    }

    private static KafkaPartitionSplit split(TopicPartition partition, long startingOffset) {
        return new KafkaPartitionSplit(partition, startingOffset);
    }
}
