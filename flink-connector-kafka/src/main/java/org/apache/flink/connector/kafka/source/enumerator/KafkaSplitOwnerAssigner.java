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

/**
 * Selects owners on the coordinator thread. A dynamic source supplies its own selector; only the
 * built-in strategies need to look up owners beyond those recorded by the enumerator.
 */
@Internal
@FunctionalInterface
interface KafkaSplitOwnerAssigner {

    int assign(KafkaPartitionSplit split, int numReaders);

    /** Looks up an owner without invoking a stateful selector. */
    default int ownerOf(TopicPartition partition, int numReaders) {
        return -1;
    }

    default void reset() {}

    default boolean requiresPartitionOrder() {
        return true;
    }

    default String strategyName() {
        return "custom";
    }

    static KafkaSplitOwnerAssigner create(KafkaSplitAssignStrategy strategy) {
        return strategy == KafkaSplitAssignStrategy.BALANCED
                ? new BalancedSplitOwnerAssigner()
                : new HashSplitOwnerAssigner();
    }
}
