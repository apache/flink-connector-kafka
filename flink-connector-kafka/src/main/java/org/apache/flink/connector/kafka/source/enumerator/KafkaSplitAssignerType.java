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
 * Split assigner types configured by {@link KafkaSourceOptions#SPLIT_ASSIGNER}. The type decides
 * how {@link KafkaSourceEnumerator} selects the owner reader of each partition split.
 */
@Internal
public enum KafkaSplitAssignerType {
    /**
     * Computes the owner from the topic name hash and the partition id, see {@link
     * KafkaSourceEnumerator#getSplitOwner}. The owner depends only on the partition and the
     * parallelism. This is the default.
     */
    HASH("hash"),

    /**
     * Sorts each batch of partitions by topic name and partition id and assigns them to readers in
     * round-robin order, so the total number of partitions per reader stays balanced and within a
     * batch each topic is spread evenly. Recommended when reading multiple topics. Partitions that
     * already have an owner keep it. Owners are stored in the enumerator state, so restored
     * partitions keep their owner when the parallelism is unchanged. When the parallelism changes,
     * or when restoring a checkpoint without stored owners, splits are assigned again in one batch
     * after all readers have registered.
     */
    ROUND_ROBIN("round-robin");

    private final String value;

    KafkaSplitAssignerType(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }

    /**
     * Parses the assigner type from the connector properties. Values are trimmed and matched
     * case-insensitively. Returns {@link #HASH} when the property is absent.
     *
     * @throws IllegalArgumentException if the value is blank or not supported.
     */
    public static KafkaSplitAssignerType fromProperties(Properties properties) {
        final String key = KafkaSourceOptions.SPLIT_ASSIGNER.key();
        final String raw = properties.getProperty(key);
        if (raw == null) {
            return HASH;
        }
        final String normalized = raw.trim().toLowerCase(Locale.ROOT);
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Value for property '%s' must not be blank and must be 'hash' or"
                                    + " 'round-robin'.",
                            key));
        }
        for (KafkaSplitAssignerType type : values()) {
            if (type.value.equals(normalized)) {
                return type;
            }
        }
        throw new IllegalArgumentException(
                String.format(
                        "Unsupported value '%s' for property '%s'. Supported values are 'hash'"
                                + " and 'round-robin'.",
                        raw, key));
    }
}
