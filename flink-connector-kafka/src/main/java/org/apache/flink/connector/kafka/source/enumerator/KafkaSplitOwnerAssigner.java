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

import javax.annotation.Nullable;

import java.util.Map;

/**
 * Selects the owner reader for a partition split on the coordinator thread. Built-in assigners
 * implement this interface; a dynamic source adapts its {@link
 * KafkaSourceEnumerator.SplitOwnerSelector} to it.
 */
@Internal
@FunctionalInterface
interface KafkaSplitOwnerAssigner {

    /**
     * Selects the owner of {@code split}. {@code assignment} maps already assigned partitions to
     * their owners at the current parallelism; assigners that keep state across splits read and
     * rely on it.
     */
    int assign(KafkaPartitionSplit split, int numReaders, Map<TopicPartition, Integer> assignment);

    /**
     * Returns the built-in assigner type, or {@code null} when this assigner is a custom selector,
     * such as the one used by a dynamic source.
     */
    @Nullable
    default KafkaSplitAssignerType assignerType() {
        return null;
    }

    static KafkaSplitOwnerAssigner create(KafkaSplitAssignerType assignerType) {
        return assignerType == KafkaSplitAssignerType.ROUND_ROBIN
                ? new RoundRobinSplitOwnerAssigner()
                : new HashSplitOwnerAssigner();
    }
}
