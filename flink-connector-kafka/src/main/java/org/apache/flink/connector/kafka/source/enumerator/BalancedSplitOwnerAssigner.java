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

import java.util.HashMap;
import java.util.Map;

/**
 * Assigns a new partition to the reader with the fewest partitions, breaking ties by the lowest
 * subtask id. Existing owners are kept until {@link #reset()} is called.
 *
 * <p>Owners are only added, never removed individually. After each complete round all readers have
 * the same load, so the lowest id among the least loaded readers is the number of distinct
 * partitions modulo the parallelism. A returned split does not advance the round.
 */
@Internal
final class BalancedSplitOwnerAssigner implements KafkaSplitOwnerAssigner {

    private final Map<TopicPartition, Integer> owners = new HashMap<>();

    private int parallelism;

    @Override
    public int assign(KafkaPartitionSplit split, int numReaders) {
        if (parallelism != numReaders) {
            owners.clear();
            parallelism = numReaders;
        }
        return owners.computeIfAbsent(
                split.getTopicPartition(), ignored -> owners.size() % numReaders);
    }

    @Override
    public int ownerOf(TopicPartition partition, int numReaders) {
        return parallelism == numReaders ? owners.getOrDefault(partition, -1) : -1;
    }

    @Override
    public void reset() {
        owners.clear();
        parallelism = 0;
    }

    @Override
    public String strategyName() {
        return KafkaSplitAssignStrategy.BALANCED.value();
    }
}
