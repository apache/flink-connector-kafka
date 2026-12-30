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
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * Stores pending {@link KafkaPartitionSplit}s and the recorded owner reader of each partition at
 * the current parallelism.
 *
 * <p>Recorded owners are retained for assigned partitions until the parallelism changes. This lets
 * the enumerator reject stale splits reported by other readers and look up an owner without
 * invoking {@link KafkaSplitOwnerAssigner#assign} again.
 *
 * <p>Not thread-safe; accessed only from the coordinator executor thread.
 */
@Internal
final class KafkaPendingSplitAssignments {

    private static final Comparator<TopicPartition> PARTITION_ORDER =
            Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition);

    /** Assigns owners using the configured split assigner or the dynamic source's selector. */
    private final KafkaSplitOwnerAssigner ownerAssigner;

    /** Pending splits indexed by topic partition. */
    private final Map<TopicPartition, KafkaPartitionSplit> pendingSplitsByPartition =
            new HashMap<>();

    /** Pending topic partitions indexed by owner reader. */
    private final Map<Integer, Set<TopicPartition>> pendingPartitionsByOwner = new HashMap<>();

    /**
     * Recorded owner reader for each pending or assigned partition at {@link
     * #assignmentParallelism}.
     */
    private final Map<TopicPartition, Integer> splitOwners = new HashMap<>();

    /** The parallelism {@link #splitOwners} was computed for, or -1 before the first selection. */
    private int assignmentParallelism = -1;

    KafkaPendingSplitAssignments(KafkaSplitOwnerAssigner ownerAssigner) {
        this.ownerAssigner = ownerAssigner;
    }

    /**
     * Loads the owners stored in the enumerator state if they were selected at the current
     * parallelism. Otherwise no owner is loaded and the restored splits are assigned again at the
     * current parallelism. Discarding the owners here rather than when the next split is enqueued
     * also covers a recovery in which no split is enqueued, so stale owners are not written to the
     * next checkpoint. Must be called before any split is added. Only round-robin restores owners;
     * the caller decides whether to call this method.
     */
    void restoreOwners(
            Map<TopicPartition, Integer> owners, int ownersParallelism, int currentParallelism) {
        checkState(
                pendingSplitsByPartition.isEmpty() && splitOwners.isEmpty(),
                "Owners must be restored before any split is added");
        if (!owners.isEmpty() && ownersParallelism == currentParallelism) {
            splitOwners.putAll(owners);
            assignmentParallelism = ownersParallelism;
        }
    }

    /** Clears the splits buffered while the recovery gate was closed and keeps the owners. */
    void clearBufferedSplits() {
        checkState(
                pendingPartitionsByOwner.isEmpty(),
                "Buffered splits must be cleared before pending splits are enqueued");
        pendingSplitsByPartition.clear();
    }

    /** Returns the parallelism {@link #splitOwners} is valid for, or -1 if no owner is recorded. */
    int assignmentParallelism() {
        return assignmentParallelism;
    }

    /**
     * Returns whether the round-robin assigner is used. Only round-robin stores owners in the
     * enumerator state and reuses them across recovery.
     */
    boolean usesRoundRobinAssigner() {
        return assignerType() == KafkaSplitAssignerType.ROUND_ROBIN;
    }

    /**
     * Buffers splits while the recovery gate is closed, keeping only the latest split for each
     * {@link TopicPartition}. Does not select owners.
     */
    void bufferPendingSplits(Collection<KafkaPartitionSplit> splits) {
        for (KafkaPartitionSplit split : splits) {
            pendingSplitsByPartition.put(split.getTopicPartition(), split);
        }
    }

    /**
     * Deduplicates {@code splits} by {@link TopicPartition}, keeping the last split for each
     * partition, sorts them by topic and partition unless the hash assigner is used, and enqueues
     * them with selected owners. Pending splits already buffered are reindexed first if {@code
     * numReaders} differs from {@link #assignmentParallelism}.
     *
     * @return the deduplicated splits in enqueue order
     */
    List<KafkaPartitionSplit> enqueuePendingSplits(
            Collection<KafkaPartitionSplit> splits, int numReaders) {
        // Split equality includes offsets. If a batch repeats a partition, its last supplied
        // position wins.
        final Map<TopicPartition, KafkaPartitionSplit> splitsByPartition = new LinkedHashMap<>();
        splits.forEach(split -> splitsByPartition.put(split.getTopicPartition(), split));
        final List<KafkaPartitionSplit> orderedSplits = new ArrayList<>(splitsByPartition.values());
        if (ownerAssigner.assignerType() != KafkaSplitAssignerType.HASH) {
            orderedSplits.sort(
                    Comparator.comparing(KafkaPartitionSplit::getTopicPartition, PARTITION_ORDER));
        }
        reindexForParallelism(numReaders);
        for (KafkaPartitionSplit split : orderedSplits) {
            enqueuePendingSplit(split, numReaders);
        }
        return orderedSplits;
    }

    /**
     * Routes the given splits to the specified reader without invoking {@link
     * KafkaSplitOwnerAssigner#assign} for them, so the assigner is not invoked and a later enqueue
     * may select a different reader. Used after readers of a bounded source may have received
     * NoMoreSplitsEvent and finished, so the splits stay with the specified reader.
     */
    void enqueueSplitsWithFixedOwner(
            Collection<KafkaPartitionSplit> splits, int numReaders, int owner) {
        reindexForParallelism(numReaders);
        for (KafkaPartitionSplit split : splits) {
            enqueuePendingSplit(split, numReaders, owner);
        }
    }

    /**
     * Removes and returns the pending splits of {@code readers}, sorted by topic and partition per
     * reader. Pending splits are reindexed first if {@code numReaders} differs from {@link
     * #assignmentParallelism}.
     */
    Map<Integer, List<KafkaPartitionSplit>> takePendingSplits(
            Set<Integer> readers, int numReaders) {
        reindexForParallelism(numReaders);
        final Map<Integer, List<KafkaPartitionSplit>> assignments = new HashMap<>();
        for (int reader : readers) {
            final Set<TopicPartition> pendingPartitions = pendingPartitionsByOwner.remove(reader);
            if (pendingPartitions == null || pendingPartitions.isEmpty()) {
                continue;
            }
            final List<TopicPartition> sortedPartitions = new ArrayList<>(pendingPartitions);
            sortedPartitions.sort(PARTITION_ORDER);
            final List<KafkaPartitionSplit> splits = new ArrayList<>(sortedPartitions.size());
            for (TopicPartition partition : sortedPartitions) {
                splits.add(pendingSplitsByPartition.remove(partition));
            }
            assignments.put(reader, splits);
        }
        return assignments;
    }

    /**
     * Returns the owner of {@code partition} for {@code numReaders} without invoking {@link
     * KafkaSplitOwnerAssigner#assign}. Uses the recorded owner when {@code numReaders} matches
     * {@link #assignmentParallelism} and the partition has a recorded owner. Otherwise, the hash
     * assigner derives the owner from the partition and any other assigner returns -1.
     */
    int getRecordedOwner(TopicPartition partition, int numReaders) {
        if (assignmentParallelism == numReaders) {
            final Integer owner = splitOwners.get(partition);
            if (owner != null) {
                return owner;
            }
        }
        if (ownerAssigner.assignerType() == KafkaSplitAssignerType.HASH) {
            return KafkaSourceEnumerator.getSplitOwner(partition, numReaders);
        }
        return -1;
    }

    boolean isPending(TopicPartition partition) {
        return pendingSplitsByPartition.containsKey(partition);
    }

    boolean hasPendingSplits() {
        return !pendingSplitsByPartition.isEmpty();
    }

    /** Returns an unmodifiable view of pending splits indexed by partition. */
    Map<TopicPartition, KafkaPartitionSplit> getPendingSplitsByPartition() {
        return Collections.unmodifiableMap(pendingSplitsByPartition);
    }

    /** Returns whether {@code reader} has pending splits. */
    boolean hasPendingSplitsFor(int reader) {
        final Set<TopicPartition> pendingPartitions = pendingPartitionsByOwner.get(reader);
        return pendingPartitions != null && !pendingPartitions.isEmpty();
    }

    KafkaSplitAssignerType assignerType() {
        return ownerAssigner.assignerType();
    }

    Map<TopicPartition, Integer> getRecordedSplitOwners() {
        return Collections.unmodifiableMap(splitOwners);
    }

    private void enqueuePendingSplit(KafkaPartitionSplit split, int numReaders) {
        final int owner = selectOwner(split, numReaders);
        putPendingSplit(split, owner);
    }

    private void enqueuePendingSplit(KafkaPartitionSplit split, int numReaders, int fixedOwner) {
        resetOwnersOnParallelismChange(numReaders);
        putPendingSplit(split, fixedOwner);
    }

    private void putPendingSplit(KafkaPartitionSplit split, int owner) {
        final TopicPartition partition = split.getTopicPartition();
        if (pendingSplitsByPartition.containsKey(partition)) {
            removeFromOwnerIndex(partition, splitOwners.get(partition));
        }
        pendingSplitsByPartition.put(partition, split);
        splitOwners.put(partition, owner);
        pendingPartitionsByOwner.computeIfAbsent(owner, ignored -> new HashSet<>()).add(partition);
    }

    private void removeFromOwnerIndex(TopicPartition partition, Integer owner) {
        if (owner == null) {
            return;
        }
        final Set<TopicPartition> pendingPartitions = pendingPartitionsByOwner.get(owner);
        if (pendingPartitions != null
                && pendingPartitions.remove(partition)
                && pendingPartitions.isEmpty()) {
            pendingPartitionsByOwner.remove(owner);
        }
    }

    private int selectOwner(KafkaPartitionSplit split, int numReaders) {
        resetOwnersOnParallelismChange(numReaders);
        final TopicPartition partition = split.getTopicPartition();
        final int owner = ownerAssigner.assign(split, numReaders, splitOwners);
        checkState(
                owner >= 0 && owner < numReaders,
                "Invalid split owner %s for partition %s with current parallelism %s",
                owner,
                partition,
                numReaders);
        return owner;
    }

    private void resetOwnersOnParallelismChange(int numReaders) {
        if (assignmentParallelism != numReaders) {
            pendingPartitionsByOwner.clear();
            splitOwners.clear();
            assignmentParallelism = numReaders;
        }
    }

    /**
     * Reassigns owners for all pending splits after a parallelism change. Splits are processed in
     * topic and partition order to keep the assignment deterministic.
     */
    private void reindexForParallelism(int numReaders) {
        if (assignmentParallelism == numReaders || pendingSplitsByPartition.isEmpty()) {
            return;
        }
        final List<KafkaPartitionSplit> splits = new ArrayList<>(pendingSplitsByPartition.values());
        splits.sort(Comparator.comparing(KafkaPartitionSplit::getTopicPartition, PARTITION_ORDER));
        pendingSplitsByPartition.clear();
        resetOwnersOnParallelismChange(numReaders);
        for (KafkaPartitionSplit split : splits) {
            enqueuePendingSplit(split, numReaders);
        }
    }
}
