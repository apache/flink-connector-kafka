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

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the split owner assigners and the strategy property parsing. */
public class KafkaSplitOwnerAssignerTest {

    @Test
    public void strategyDefaultsToHashAndRejectsUnknownValues() {
        final Properties properties = new Properties();
        assertThat(KafkaSplitAssignStrategy.fromProperties(properties))
                .isEqualTo(KafkaSplitAssignStrategy.HASH);

        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNMENT_STRATEGY.key(), " BALANCED ");
        assertThat(KafkaSplitAssignStrategy.fromProperties(properties))
                .isEqualTo(KafkaSplitAssignStrategy.BALANCED);

        properties.setProperty(KafkaSourceOptions.SPLIT_ASSIGNMENT_STRATEGY.key(), "round-robin");
        assertThatThrownBy(() -> KafkaSplitAssignStrategy.fromProperties(properties))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("round-robin")
                .hasMessageContaining("hash")
                .hasMessageContaining("balanced");
    }

    @Test
    public void hashAssignerMatchesHistoricalFormula() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignStrategy.HASH);
        for (String topic : new String[] {"topic-a", "topic-b", "r_ods.some_topic"}) {
            for (int partition = 0; partition < 16; partition++) {
                final TopicPartition tp = new TopicPartition(topic, partition);
                for (int readers : new int[] {1, 3, 8, 48}) {
                    final int expected = KafkaSourceEnumerator.getSplitOwner(tp, readers);
                    assertThat(assigner.assign(new KafkaPartitionSplit(tp, 0L), readers))
                            .isEqualTo(expected);
                    assertThat(assigner.ownerOf(tp, readers)).isEqualTo(expected);
                }
            }
        }
        assigner.reset();
        assertThat(assigner.ownerOf(new TopicPartition("topic-a", 0), 8))
                .isEqualTo(
                        KafkaSourceEnumerator.getSplitOwner(new TopicPartition("topic-a", 0), 8));
    }

    @Test
    public void hashAssignerHasHistoricalExpectedOwners() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignStrategy.HASH);
        // Pinned literals of the historical hash formula, independent of getSplitOwner.
        final Map<Integer, Integer> expectedTopicA = new HashMap<>();
        expectedTopicA.put(3, 1);
        expectedTopicA.put(8, 5);
        expectedTopicA.put(48, 13);
        for (Map.Entry<Integer, Integer> entry : expectedTopicA.entrySet()) {
            assertThat(assigner.assign(split("topic-a", 0), entry.getKey()))
                    .isEqualTo(entry.getValue());
        }
        assertThat(assigner.assign(split("topic-a", 1), 48)).isEqualTo(14);
        assertThat(assigner.assign(split("topic-b", 0), 48)).isEqualTo(44);
        assertThat(assigner.assign(split("r_ods.some_topic", 2), 8)).isEqualTo(1);
        assertThat(assigner.assign(split("topic-a", 0), 1)).isEqualTo(0);
    }

    @Test
    public void balancedAssignerRoundRobinsNewPartitionsAndKeepsExistingOwners() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignStrategy.BALANCED);
        final TopicPartition p0 = new TopicPartition("a", 0);
        final TopicPartition p1 = new TopicPartition("a", 1);
        final TopicPartition p2 = new TopicPartition("b", 0);
        final TopicPartition p3 = new TopicPartition("b", 1);
        final TopicPartition p4 = new TopicPartition("c", 0);

        assertThat(assigner.assign(new KafkaPartitionSplit(p0, 0L), 2)).isEqualTo(0);
        assertThat(assigner.assign(new KafkaPartitionSplit(p1, 0L), 2)).isEqualTo(1);
        // Existing owner is kept on reassignment and does not advance the round.
        assertThat(assigner.assign(new KafkaPartitionSplit(p0, 0L), 2)).isEqualTo(0);
        assertThat(assigner.assign(new KafkaPartitionSplit(p2, 0L), 2)).isEqualTo(0);
        assertThat(assigner.assign(new KafkaPartitionSplit(p3, 0L), 2)).isEqualTo(1);
        assertThat(assigner.assign(new KafkaPartitionSplit(p4, 0L), 2)).isEqualTo(0);

        assertThat(assigner.ownerOf(p0, 2)).isEqualTo(0);
        assertThat(assigner.ownerOf(p4, 2)).isEqualTo(0);
        // Lookup must not change state or advance the round.
        assertThat(assigner.assign(new KafkaPartitionSplit(p1, 0L), 2)).isEqualTo(1);
        assertThat(assigner.assign(split("d", 0), 2)).isEqualTo(1);
    }

    @Test
    public void balancedAssignerReturnsMinusOneForUnknownPartition() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignStrategy.BALANCED);
        final TopicPartition p0 = new TopicPartition("a", 0);
        assertThat(assigner.ownerOf(p0, 4)).isEqualTo(-1);
        assertThat(assigner.ownerOf(p0, 4)).isEqualTo(-1);
    }

    @Test
    public void balancedAssignerResetsOnResetAndOnReaderCountChange() {
        final KafkaSplitOwnerAssigner assigner =
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignStrategy.BALANCED);
        final TopicPartition p0 = new TopicPartition("a", 0);
        final TopicPartition p1 = new TopicPartition("a", 1);
        assertThat(assigner.assign(new KafkaPartitionSplit(p0, 0L), 2)).isEqualTo(0);
        assertThat(assigner.assign(new KafkaPartitionSplit(p1, 0L), 2)).isEqualTo(1);

        assigner.reset();
        assertThat(assigner.ownerOf(p0, 2)).isEqualTo(-1);
        assertThat(assigner.assign(new KafkaPartitionSplit(p0, 0L), 2)).isEqualTo(0);

        // Parallelism change invalidates the recorded owners.
        assertThat(assigner.ownerOf(p0, 4)).isEqualTo(-1);
        final Map<TopicPartition, Integer> assigned = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            final TopicPartition tp = new TopicPartition("a", i);
            final int owner = assigner.assign(new KafkaPartitionSplit(tp, 0L), 4);
            assigned.put(tp, owner);
        }
        assertThat(assigned.values()).containsExactlyInAnyOrder(0, 1, 2, 3);
        assertThat(assigner.ownerOf(p0, 4)).isEqualTo(assigned.get(p0));
    }

    private static KafkaPartitionSplit split(String topic, int partition) {
        return new KafkaPartitionSplit(new TopicPartition(topic, partition), 0L);
    }
}
