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

import org.apache.flink.connector.base.source.utils.SerdeUtils;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplitSerializer;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link KafkaSourceEnumStateSerializer}. */
class KafkaSourceEnumStateSerializerTest {

    private static final int NUM_READERS = 10;
    private static final String TOPIC_PREFIX = "topic-";
    private static final int NUM_PARTITIONS_PER_TOPIC = 10;

    @Test
    void testEnumStateSerde() throws IOException {
        final KafkaSourceEnumState state =
                new KafkaSourceEnumState(
                        constructTopicSplits(0),
                        constructTopicSplits(NUM_PARTITIONS_PER_TOPIC),
                        true);
        final KafkaSourceEnumStateSerializer serializer = new KafkaSourceEnumStateSerializer();

        final byte[] bytes = serializer.serialize(state);

        final KafkaSourceEnumState restoredState =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(restoredState.assignedSplits())
                .containsExactlyInAnyOrderElementsOf(state.assignedSplits());
        assertThat(restoredState.unassignedSplits())
                .containsExactlyInAnyOrderElementsOf(state.unassignedSplits());
        assertThat(restoredState.initialDiscoveryFinished()).isTrue();
    }

    @Test
    void testBackwardCompatibility() throws IOException {

        final Set<KafkaPartitionSplit> splits = constructTopicSplits(0);
        final Map<Integer, Collection<KafkaPartitionSplit>> splitAssignments =
                toSplitAssignments(splits);
        final List<SplitAndAssignmentStatus> splitAndAssignmentStatuses =
                splits.stream()
                        .map(
                                split ->
                                        new SplitAndAssignmentStatus(
                                                split, getAssignmentStatus(split)))
                        .collect(Collectors.toList());
        final Set<SplitAndAssignmentStatus> splitAndAssignmentStatusesSet =
                splits.stream()
                        .map(
                                split ->
                                        new SplitAndAssignmentStatus(
                                                split, getAssignmentStatus(split)))
                        .collect(Collectors.toSet());
        final Map<String, String> trackedTopicIdsByName =
                splits.stream()
                        .map(KafkaPartitionSplit::getTopic)
                        .distinct()
                        .collect(
                                Collectors.toMap(
                                        topic -> topic, topic -> Uuid.randomUuid().toString()));
        // Create bytes in the way of KafkaEnumStateSerializer version 0 doing serialization
        final byte[] bytesV0 =
                SerdeUtils.serializeSplitAssignments(
                        splitAssignments, new KafkaPartitionSplitSerializer());
        // Create bytes in the way of KafkaEnumStateSerializer version 1 doing serialization
        final byte[] bytesV1 = KafkaSourceEnumStateSerializer.serializeV1(splits);
        final byte[] bytesV2 =
                KafkaSourceEnumStateSerializer.serializeV2(splitAndAssignmentStatuses, false);
        final byte[] bytesV3 =
                KafkaSourceEnumStateSerializer.serializeV3(
                        new KafkaSourceEnumState(splitAndAssignmentStatusesSet, false));
        final byte[] bytesV4 =
                KafkaSourceEnumStateSerializer.serializeV4(
                        new KafkaSourceEnumState(
                                splitAndAssignmentStatusesSet, false, trackedTopicIdsByName));

        // Deserialize above bytes with KafkaEnumStateSerializer version 2 to check backward
        // compatibility
        final KafkaSourceEnumState kafkaSourceEnumStateV0 =
                new KafkaSourceEnumStateSerializer().deserialize(0, bytesV0);
        final KafkaSourceEnumState kafkaSourceEnumStateV1 =
                new KafkaSourceEnumStateSerializer().deserialize(1, bytesV1);
        final KafkaSourceEnumState kafkaSourceEnumStateV2 =
                new KafkaSourceEnumStateSerializer().deserialize(2, bytesV2);
        final KafkaSourceEnumState kafkaSourceEnumStateV3 =
                new KafkaSourceEnumStateSerializer().deserialize(3, bytesV3);
        final KafkaSourceEnumState kafkaSourceEnumStateV4 =
                new KafkaSourceEnumStateSerializer().deserialize(4, bytesV4);

        assertThat(kafkaSourceEnumStateV0.assignedSplits())
                .containsExactlyInAnyOrderElementsOf(splits);
        assertThat(kafkaSourceEnumStateV0.unassignedSplits()).isEmpty();
        assertThat(kafkaSourceEnumStateV0.initialDiscoveryFinished()).isTrue();

        assertThat(kafkaSourceEnumStateV1.assignedSplits())
                .containsExactlyInAnyOrderElementsOf(splits);
        assertThat(kafkaSourceEnumStateV1.unassignedSplits()).isEmpty();
        assertThat(kafkaSourceEnumStateV1.initialDiscoveryFinished()).isTrue();

        final Map<AssignmentStatus, Set<KafkaPartitionSplit>> splitsByStatus =
                splitAndAssignmentStatuses.stream()
                        .collect(
                                Collectors.groupingBy(
                                        SplitAndAssignmentStatus::assignmentStatus,
                                        Collectors.mapping(
                                                SplitAndAssignmentStatus::split,
                                                Collectors.toSet())));
        assertThat(kafkaSourceEnumStateV2.assignedSplits())
                .containsExactlyInAnyOrderElementsOf(splitsByStatus.get(AssignmentStatus.ASSIGNED));
        assertThat(kafkaSourceEnumStateV2.unassignedSplits())
                .containsExactlyInAnyOrderElementsOf(
                        splitsByStatus.get(AssignmentStatus.UNASSIGNED));
        assertThat(kafkaSourceEnumStateV2.initialDiscoveryFinished()).isFalse();

        assertThat(kafkaSourceEnumStateV3.assignedSplits())
                .containsExactlyInAnyOrderElementsOf(splitsByStatus.get(AssignmentStatus.ASSIGNED));
        assertThat(kafkaSourceEnumStateV3.unassignedSplits())
                .containsExactlyInAnyOrderElementsOf(
                        splitsByStatus.get(AssignmentStatus.UNASSIGNED));
        assertThat(kafkaSourceEnumStateV3.initialDiscoveryFinished()).isFalse();

        assertThat(kafkaSourceEnumStateV4.assignedSplits())
                .containsExactlyInAnyOrderElementsOf(splitsByStatus.get(AssignmentStatus.ASSIGNED));
        assertThat(kafkaSourceEnumStateV4.unassignedSplits())
                .containsExactlyInAnyOrderElementsOf(
                        splitsByStatus.get(AssignmentStatus.UNASSIGNED));
        assertThat(kafkaSourceEnumStateV4.initialDiscoveryFinished()).isFalse();
        assertThat(kafkaSourceEnumStateV4.trackedTopicIdsByName()).isEqualTo(trackedTopicIdsByName);
    }

    @Test
    void testV5SerdeWithOwners() throws IOException {
        final TopicPartition p0 = new TopicPartition("topic-a", 0);
        final TopicPartition p1 = new TopicPartition("topic-a", 1);
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        owners.put(p0, 1);
        owners.put(p1, 0);
        final KafkaSourceEnumState state =
                new KafkaSourceEnumState(
                        Collections.singletonList(new KafkaPartitionSplit(p0, 10L)),
                        Collections.singletonList(new KafkaPartitionSplit(p1, 20L)),
                        true,
                        Collections.singletonMap("topic-a", "id-a"),
                        owners,
                        2);
        final KafkaSourceEnumStateSerializer serializer = new KafkaSourceEnumStateSerializer();

        final KafkaSourceEnumState restored =
                serializer.deserialize(serializer.getVersion(), serializer.serialize(state));

        assertThat(serializer.getVersion()).isEqualTo(5);
        assertThat(restored.splitOwners()).isEqualTo(owners);
        assertThat(restored.assignmentParallelism()).isEqualTo(2);
        assertThat(restored.assignedSplits())
                .containsExactlyInAnyOrderElementsOf(state.assignedSplits());
        assertThat(restored.unassignedSplits())
                .containsExactlyInAnyOrderElementsOf(state.unassignedSplits());
        assertThat(restored.trackedTopicIdsByName()).containsEntry("topic-a", "id-a");
        assertThat(restored.initialDiscoveryFinished()).isTrue();
    }

    @Test
    void testDeserializeFixedV5BytesWithOwners() throws IOException {
        // Fixed sample written by serializeV5 with:
        // - assigned split topic-a-0 at offset 10, owner reader 1
        // - unassigned split topic-a-1 at offset 20, owner reader 0
        // - initialDiscoveryFinished=true, tracked topic topic-a=id-a, parallelism 2
        // Keeping the bytes literal makes the read path independent of the current writer.
        final String encoded =
                "AAAAAgAAAAIAAAAAAAAAHQAHdG9waWMtYQAAAAAAAAAAAAAACoAAAAAAAAAAAAAAAAAAAAEAAAAdAAd0b3BpYy1hAAAAAQAAAAAAAAAUgAAAAAAAAAAAAAABAAAAAAEAAAABAAd0b3BpYy1hAARpZC1h";
        final KafkaSourceEnumState state =
                new KafkaSourceEnumStateSerializer()
                        .deserialize(5, Base64.getDecoder().decode(encoded));
        final TopicPartition p0 = new TopicPartition("topic-a", 0);
        final TopicPartition p1 = new TopicPartition("topic-a", 1);

        assertThat(state.assignmentParallelism()).isEqualTo(2);
        assertThat(state.splitOwners()).containsEntry(p0, 1).containsEntry(p1, 0).hasSize(2);
        assertThat(state.assignedSplits()).containsExactly(new KafkaPartitionSplit(p0, 10L));
        assertThat(state.unassignedSplits()).containsExactly(new KafkaPartitionSplit(p1, 20L));
        assertThat(state.initialDiscoveryFinished()).isTrue();
        assertThat(state.trackedTopicIdsByName()).containsEntry("topic-a", "id-a");
    }

    @Test
    void testV5HashStateHasNoOwners() throws IOException {
        final KafkaSourceEnumState state =
                new KafkaSourceEnumState(
                        constructTopicSplits(0),
                        Collections.emptySet(),
                        true,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        0);
        final KafkaSourceEnumStateSerializer serializer = new KafkaSourceEnumStateSerializer();

        final byte[] bytes = serializer.serialize(state);
        final KafkaSourceEnumState restored =
                serializer.deserialize(serializer.getVersion(), bytes);

        assertThat(restored.splitOwners()).isEmpty();
        assertThat(restored.assignmentParallelism()).isEqualTo(0);
        assertThat(restored.splits()).hasSameSizeAs(state.splits());
    }

    @Test
    void testV5RejectsInvalidInputs() throws IOException {
        final KafkaSourceEnumStateSerializer serializer = new KafkaSourceEnumStateSerializer();
        // Positive parallelism without any stored owner.
        final ByteArrayOutputStream noOwnerBytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(noOwnerBytes)) {
            out.writeInt(2);
            out.writeInt(0);
            out.writeInt(0);
            out.writeBoolean(false);
            out.writeInt(0);
        }
        assertThatThrownBy(() -> serializer.deserialize(5, noOwnerBytes.toByteArray()))
                .isInstanceOf(IOException.class);

        // Negative parallelism.
        final ByteArrayOutputStream negativeBytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(negativeBytes)) {
            out.writeInt(-1);
            out.writeInt(0);
            out.writeInt(0);
            out.writeBoolean(false);
            out.writeInt(0);
        }
        assertThatThrownBy(() -> serializer.deserialize(5, negativeBytes.toByteArray()))
                .isInstanceOf(IOException.class);

        // Out-of-range owner.
        final TopicPartition p0 = new TopicPartition("topic-a", 0);
        final KafkaPartitionSplitSerializer splitSerializer = new KafkaPartitionSplitSerializer();
        final ByteArrayOutputStream ownerBytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(ownerBytes)) {
            out.writeInt(2);
            out.writeInt(1);
            out.writeInt(splitSerializer.getVersion());
            final byte[] splitBytes = splitSerializer.serialize(new KafkaPartitionSplit(p0, 0L));
            out.writeInt(splitBytes.length);
            out.write(splitBytes);
            out.writeInt(AssignmentStatus.ASSIGNED.getStatusCode());
            out.writeInt(2);
            out.writeBoolean(false);
            out.writeInt(0);
        }
        assertThatThrownBy(() -> serializer.deserialize(5, ownerBytes.toByteArray()))
                .isInstanceOf(IOException.class);

        // Duplicate physical partition.
        final ByteArrayOutputStream duplicateBytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(duplicateBytes)) {
            out.writeInt(2);
            out.writeInt(2);
            out.writeInt(splitSerializer.getVersion());
            for (int i = 0; i < 2; i++) {
                final byte[] splitBytes = splitSerializer.serialize(new KafkaPartitionSplit(p0, i));
                out.writeInt(splitBytes.length);
                out.write(splitBytes);
                out.writeInt(AssignmentStatus.ASSIGNED.getStatusCode());
                out.writeInt(i);
            }
            out.writeBoolean(false);
            out.writeInt(0);
        }
        assertThatThrownBy(() -> serializer.deserialize(5, duplicateBytes.toByteArray()))
                .isInstanceOf(IOException.class);

        // Trailing bytes after a valid payload.
        final KafkaSourceEnumState valid =
                new KafkaSourceEnumState(
                        Collections.singletonList(new KafkaPartitionSplit(p0, 0L)),
                        Collections.emptyList(),
                        true,
                        Collections.emptyMap(),
                        Collections.singletonMap(p0, 1),
                        2);
        final byte[] validBytes = serializer.serialize(valid);
        final byte[] withTrailing = new byte[validBytes.length + 1];
        System.arraycopy(validBytes, 0, withTrailing, 0, validBytes.length);
        assertThatThrownBy(() -> serializer.deserialize(5, withTrailing))
                .isInstanceOf(IOException.class);

        // Truncated payload.
        assertThatThrownBy(() -> serializer.deserialize(5, new byte[2]))
                .isInstanceOf(IOException.class);
    }

    private static AssignmentStatus getAssignmentStatus(KafkaPartitionSplit split) {
        return AssignmentStatus.values()[
                Math.abs(split.hashCode()) % AssignmentStatus.values().length];
    }

    private Set<KafkaPartitionSplit> constructTopicSplits(int startPartition) {
        // Create topic partitions for readers.
        // Reader i will be assigned with NUM_PARTITIONS_PER_TOPIC splits, with topic name
        // "topic-{i}" and
        // NUM_PARTITIONS_PER_TOPIC partitions. The starting partition number is startPartition
        // Totally NUM_READERS * NUM_PARTITIONS_PER_TOPIC partitions will be created.
        Set<KafkaPartitionSplit> topicPartitions = new HashSet<>();
        for (int readerId = 0; readerId < NUM_READERS; readerId++) {
            for (int partition = startPartition;
                    partition < startPartition + NUM_PARTITIONS_PER_TOPIC;
                    partition++) {
                topicPartitions.add(
                        new KafkaPartitionSplit(
                                new TopicPartition(TOPIC_PREFIX + readerId, partition),
                                KafkaPartitionSplit.MIGRATED));
            }
        }
        return topicPartitions;
    }

    private Map<Integer, Collection<KafkaPartitionSplit>> toSplitAssignments(
            Collection<KafkaPartitionSplit> splits) {
        // Assign splits to readers according to topic name. For example, topic "topic-5" will be
        // assigned to reader with ID=5
        Map<Integer, Collection<KafkaPartitionSplit>> splitAssignments = new HashMap<>();
        for (KafkaPartitionSplit split : splits) {
            splitAssignments
                    .computeIfAbsent(
                            Integer.valueOf(split.getTopic().substring(TOPIC_PREFIX.length())),
                            HashSet::new)
                    .add(split);
        }
        return splitAssignments;
    }
}
