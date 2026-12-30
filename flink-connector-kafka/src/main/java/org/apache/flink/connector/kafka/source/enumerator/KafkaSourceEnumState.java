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

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** The state of Kafka source enumerator. */
@Internal
public class KafkaSourceEnumState {
    /** Splits with status: ASSIGNED or UNASSIGNED_INITIAL. */
    private final Set<SplitAndAssignmentStatus> splits;

    /**
     * this flag will be marked as true if initial partitions are discovered after enumerator
     * starts.
     */
    private final boolean initialDiscoveryFinished;

    private final Map<String, String> trackedTopicIdsByName;

    /**
     * Maps each partition to the subtask ID of its owner reader. Only stored for round-robin; empty
     * for hash, whose owners are computed from the partition and the parallelism.
     */
    private final Map<TopicPartition, Integer> splitOwners;

    /**
     * Source parallelism when {@link #splitOwners} was computed, or 0 if it is empty. The stored
     * owners are reused only if the parallelism is unchanged on recovery.
     */
    private final int assignmentParallelism;

    public KafkaSourceEnumState(
            Set<SplitAndAssignmentStatus> splits, boolean initialDiscoveryFinished) {
        this(splits, initialDiscoveryFinished, Collections.emptyMap());
    }

    public KafkaSourceEnumState(
            Set<SplitAndAssignmentStatus> splits,
            boolean initialDiscoveryFinished,
            Map<String, String> trackedTopicIdsByName) {
        this(splits, initialDiscoveryFinished, trackedTopicIdsByName, Collections.emptyMap(), 0);
    }

    public KafkaSourceEnumState(
            Set<SplitAndAssignmentStatus> splits,
            boolean initialDiscoveryFinished,
            Map<String, String> trackedTopicIdsByName,
            Map<TopicPartition, Integer> splitOwners,
            int assignmentParallelism) {
        this.splits = splits;
        this.initialDiscoveryFinished = initialDiscoveryFinished;
        this.trackedTopicIdsByName = trackedTopicIdsByName;
        this.splitOwners = new HashMap<>(splitOwners);
        this.assignmentParallelism = assignmentParallelism;
        validateAssignment();
    }

    public KafkaSourceEnumState(
            Collection<KafkaPartitionSplit> assignedSplits,
            Collection<KafkaPartitionSplit> unassignedSplits,
            boolean initialDiscoveryFinished) {
        this(assignedSplits, unassignedSplits, initialDiscoveryFinished, Collections.emptyMap());
    }

    public KafkaSourceEnumState(
            Collection<KafkaPartitionSplit> assignedSplits,
            Collection<KafkaPartitionSplit> unassignedSplits,
            boolean initialDiscoveryFinished,
            Map<String, String> trackedTopicIdsByName) {
        this(
                assignedSplits,
                unassignedSplits,
                initialDiscoveryFinished,
                trackedTopicIdsByName,
                Collections.emptyMap(),
                0);
    }

    public KafkaSourceEnumState(
            Collection<KafkaPartitionSplit> assignedSplits,
            Collection<KafkaPartitionSplit> unassignedSplits,
            boolean initialDiscoveryFinished,
            Map<String, String> trackedTopicIdsByName,
            Map<TopicPartition, Integer> splitOwners,
            int assignmentParallelism) {
        this.splits = new HashSet<>();
        splits.addAll(
                assignedSplits.stream()
                        .map(
                                topicPartition ->
                                        new SplitAndAssignmentStatus(
                                                topicPartition, AssignmentStatus.ASSIGNED))
                        .collect(Collectors.toSet()));
        splits.addAll(
                unassignedSplits.stream()
                        .map(
                                topicPartition ->
                                        new SplitAndAssignmentStatus(
                                                topicPartition, AssignmentStatus.UNASSIGNED))
                        .collect(Collectors.toSet()));
        this.initialDiscoveryFinished = initialDiscoveryFinished;
        this.trackedTopicIdsByName = trackedTopicIdsByName;
        this.splitOwners = new HashMap<>(splitOwners);
        this.assignmentParallelism = assignmentParallelism;
        validateAssignment();
    }

    public Set<SplitAndAssignmentStatus> splits() {
        return splits;
    }

    public Collection<KafkaPartitionSplit> assignedSplits() {
        return filterByAssignmentStatus(AssignmentStatus.ASSIGNED);
    }

    public Collection<KafkaPartitionSplit> unassignedSplits() {
        return filterByAssignmentStatus(AssignmentStatus.UNASSIGNED);
    }

    public boolean initialDiscoveryFinished() {
        return initialDiscoveryFinished;
    }

    public Map<String, String> trackedTopicIdsByName() {
        return trackedTopicIdsByName;
    }

    public Map<TopicPartition, Integer> splitOwners() {
        return Collections.unmodifiableMap(splitOwners);
    }

    public int assignmentParallelism() {
        return assignmentParallelism;
    }

    private void validateAssignment() {
        if (splitOwners.isEmpty()) {
            if (assignmentParallelism != 0) {
                throw new IllegalArgumentException(
                        "assignmentParallelism must be 0 when the global assignment is empty,"
                                + " but was "
                                + assignmentParallelism);
            }
            return;
        }
        if (assignmentParallelism <= 0) {
            throw new IllegalArgumentException(
                    "assignmentParallelism must be positive when owners are stored, but was "
                            + assignmentParallelism);
        }
        final Set<TopicPartition> partitions =
                splits.stream()
                        .map(status -> status.split().getTopicPartition())
                        .collect(Collectors.toSet());
        for (Map.Entry<TopicPartition, Integer> entry : splitOwners.entrySet()) {
            final TopicPartition partition = entry.getKey();
            final Integer owner = entry.getValue();
            if (owner == null || owner < 0 || owner >= assignmentParallelism) {
                throw new IllegalArgumentException(
                        String.format(
                                "Invalid owner %s for partition %s with parallelism %s",
                                owner, partition, assignmentParallelism));
            }
            if (!partitions.contains(partition)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Split owners contain partition %s that is not in the" + " splits",
                                partition));
            }
        }
    }

    private Collection<KafkaPartitionSplit> filterByAssignmentStatus(
            AssignmentStatus assignmentStatus) {
        return splits.stream()
                .filter(split -> split.assignmentStatus().equals(assignmentStatus))
                .map(SplitAndAssignmentStatus::split)
                .collect(Collectors.toList());
    }
}
