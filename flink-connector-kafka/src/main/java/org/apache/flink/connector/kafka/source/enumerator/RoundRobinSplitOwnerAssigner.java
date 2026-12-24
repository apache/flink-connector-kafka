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

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import org.apache.kafka.common.TopicPartition;

import java.util.Map;

/**
 * Assigns each new partition to the next reader in round-robin order, starting from the lowest
 * subtask id. The assignment is kept by {@link KafkaPendingSplitAssignments}.
 *
 * <p>Each new partition advances the round-robin sequence by one: after {@code k} distinct
 * partitions the next reader is {@code k % numReaders}. Assigning a partition that already has an
 * owner returns that owner without advancing the sequence. The count includes partitions that are
 * not assigned to readers yet, so it reflects the number of partitions per reader rather than their
 * load.
 */
@Internal
final class RoundRobinSplitOwnerAssigner implements KafkaSplitOwnerAssigner {

    @Override
    public int assign(
            KafkaPartitionSplit split, int numReaders, Map<TopicPartition, Integer> assignment) {
        final Integer owner = assignment.get(split.getTopicPartition());
        return owner != null ? owner : assignment.size() % numReaders;
    }

    @Override
    public KafkaSplitAssignerType assignerType() {
        return KafkaSplitAssignerType.ROUND_ROBIN;
    }
}
