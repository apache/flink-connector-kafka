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
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;

import java.util.Locale;
import java.util.Properties;

/**
 * Strategy used by {@link KafkaSourceEnumerator} to choose the reader that owns a partition split.
 */
@Internal
public enum KafkaSplitAssignStrategy {
    /**
     * Owner derived from the topic hash and the partition id. Keeps the historical behavior and is
     * the default.
     */
    HASH("hash"),

    /**
     * Partitions are sorted by topic and partition and assigned to readers round-robin. Restored
     * splits are fully reassigned when the recovery gate opens.
     */
    BALANCED("balanced");

    private final String value;

    KafkaSplitAssignStrategy(String value) {
        this.value = value;
    }

    public String value() {
        return value;
    }

    /**
     * Parses the strategy from the connector properties, defaulting to {@link #HASH} when the
     * property is absent or blank.
     *
     * @throws IllegalArgumentException if the value is not supported.
     */
    public static KafkaSplitAssignStrategy fromProperties(Properties properties) {
        final String raw =
                properties.getProperty(KafkaSourceOptions.SPLIT_ASSIGNMENT_STRATEGY.key());
        if (raw == null || raw.trim().isEmpty()) {
            return HASH;
        }
        final String normalized = raw.trim().toLowerCase(Locale.ROOT);
        for (KafkaSplitAssignStrategy strategy : values()) {
            if (strategy.value.equals(normalized)) {
                return strategy;
            }
        }
        throw new IllegalArgumentException(
                String.format(
                        "Unsupported value '%s' for property '%s'. Supported values are 'hash'"
                                + " and 'balanced'.",
                        raw, KafkaSourceOptions.SPLIT_ASSIGNMENT_STRATEGY.key()));
    }
}
