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

import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the split owner assigners and the assigner type property parsing. */
public class KafkaSplitOwnerAssignerTest {

    @Test
    public void assignerTypeDefaultsToHashAndRejectsUnknownValues() {
        final Properties properties = new Properties();
        assertThat(KafkaSplitAssignerType.fromProperties(properties))
                .isEqualTo(KafkaSplitAssignerType.HASH);

        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), " ROUND-ROBIN ");
        assertThat(KafkaSplitAssignerType.fromProperties(properties))
                .isEqualTo(KafkaSplitAssignerType.ROUND_ROBIN);

        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), "   ");
        assertThatThrownBy(() -> KafkaSplitAssignerType.fromProperties(properties))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(KafkaSourceOptions.SPLIT_ASSIGNER.key())
                .hasMessageContaining("blank");

        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), "balanced");
        assertThatThrownBy(() -> KafkaSplitAssignerType.fromProperties(properties))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("balanced")
                .hasMessageContaining("hash")
                .hasMessageContaining("round-robin");
    }

    @Test
    public void hashAssignerMatchesHistoricalFormula() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.HASH);
        for (String topic : new String[] {"topic-a", "topic-b", "r_ods.some_topic"}) {
            for (int partition = 0; partition < 16; partition++) {
                final TopicPartition tp = new TopicPartition(topic, partition);
                for (int readers : new int[] {1, 3, 8, 48}) {
                    final int expected = KafkaSourceEnumerator.getSplitOwner(tp, readers);
                    assertThat(
                                    assigner.assign(
                                            new KafkaPartitionSplit(tp, 0L),
                                            readers,
                                            Collections.emptyMap()))
                            .isEqualTo(expected);
                }
            }
        }
    }

    @Test
    public void hashAssignerHasHistoricalExpectedOwners() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.HASH);
        // Pinned literals of the historical hash formula, independent of getSplitOwner.
        final Map<Integer, Integer> expectedTopicA = new HashMap<>();
        expectedTopicA.put(3, 1);
        expectedTopicA.put(8, 5);
        expectedTopicA.put(48, 13);
        for (Map.Entry<Integer, Integer> entry : expectedTopicA.entrySet()) {
            assertThat(assigner.assign(split("topic-a", 0), entry.getKey(), Collections.emptyMap()))
                    .isEqualTo(entry.getValue());
        }
        assertThat(assigner.assign(split("topic-a", 1), 48, Collections.emptyMap())).isEqualTo(14);
        assertThat(assigner.assign(split("topic-b", 0), 48, Collections.emptyMap())).isEqualTo(44);
        assertThat(assigner.assign(split("r_ods.some_topic", 2), 8, Collections.emptyMap()))
                .isEqualTo(1);
        assertThat(assigner.assign(split("topic-a", 0), 1, Collections.emptyMap())).isEqualTo(0);
    }

    @Test
    public void roundRobinAssignerRoundRobinsNewPartitionsAndKeepsExistingOwners() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.ROUND_ROBIN);
        final TopicPartition p0 = new TopicPartition("a", 0);
        final TopicPartition p1 = new TopicPartition("a", 1);
        final TopicPartition p2 = new TopicPartition("b", 0);
        final TopicPartition p3 = new TopicPartition("b", 1);
        final TopicPartition p4 = new TopicPartition("c", 0);
        final Map<TopicPartition, Integer> assignment = new HashMap<>();

        assign(assigner, p0, 2, assignment);
        assertThat(assignment).containsEntry(p0, 0);
        assign(assigner, p1, 2, assignment);
        assertThat(assignment).containsEntry(p1, 1);
        // Existing owner is kept on reassignment and does not advance the round.
        assertThat(assigner.assign(new KafkaPartitionSplit(p0, 0L), 2, assignment)).isEqualTo(0);
        assign(assigner, p2, 2, assignment);
        assertThat(assignment).containsEntry(p2, 0);
        assign(assigner, p3, 2, assignment);
        assertThat(assignment).containsEntry(p3, 1);
        assign(assigner, p4, 2, assignment);
        assertThat(assignment).containsEntry(p4, 0);

        // A different assignment map restarts the sequence from its own owners.
        assertThat(assigner.assign(new KafkaPartitionSplit(p0, 0L), 2, Collections.emptyMap()))
                .isEqualTo(0);
    }

    @Test
    public void roundRobinAssignerUsesRestoredOwnersAndTheirCount() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignerType.ROUND_ROBIN);
        final TopicPartition p0 = new TopicPartition("a", 0);
        final TopicPartition p1 = new TopicPartition("a", 1);
        final TopicPartition p2 = new TopicPartition("a", 2);
        final Map<TopicPartition, Integer> restored = new HashMap<>();
        restored.put(p0, 1);
        restored.put(p1, 0);

        assertThat(assigner.assign(new KafkaPartitionSplit(p0, 0L), 2, restored)).isEqualTo(1);
        // Two restored owners advance the round-robin sequence by two.
        assertThat(assigner.assign(new KafkaPartitionSplit(p2, 0L), 2, restored)).isEqualTo(0);
    }

    private static void assign(
            KafkaSplitOwnerAssigner assigner,
            TopicPartition partition,
            int readers,
            Map<TopicPartition, Integer> assignment) {
        final int owner =
                assigner.assign(new KafkaPartitionSplit(partition, 0L), readers, assignment);
        assignment.put(partition, owner);
    }

    private static KafkaPartitionSplit split(String topic, int partition) {
        return new KafkaPartitionSplit(new TopicPartition(topic, partition), 0L);
    }
}
