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

package org.apache.flink.connector.kafka.dynamic.source;

import org.apache.flink.connector.kafka.dynamic.metadata.KafkaMetadataService;
import org.apache.flink.connector.kafka.dynamic.metadata.KafkaStream;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DynamicKafkaSourceBuilder}. */
class DynamicKafkaSourceBuilderTest {

    @Test
    void testAutoOffsetResetIsNotMaterializedWhenAbsent() {
        assertThat(
                        baseBuilder()
                                .build()
                                .getProperties()
                                .getProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG))
                .isNull();
    }

    @Test
    void testTopicIntegrityCheckIsDisabledByDefault() {
        assertThat(
                        baseBuilder()
                                .build()
                                .getProperties()
                                .getProperty(
                                        KafkaSourceOptions.TOPIC_INTEGRITY_CHECK_ENABLED.key()))
                .isNull();
    }

    @Test
    void testEnableTopicIntegrityCheck() {
        assertThat(
                        baseBuilder()
                                .enableTopicIntegrityCheck()
                                .build()
                                .getProperties()
                                .getProperty(
                                        KafkaSourceOptions.TOPIC_INTEGRITY_CHECK_ENABLED.key()))
                .isEqualTo("true");
    }

    @Test
    void testAutoOffsetResetUsesExplicitProperty() {
        assertThat(
                        baseBuilder()
                                .setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                                .build()
                                .getProperties()
                                .getProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG))
                .isEqualTo("none");
    }

    @Test
    void testAutoOffsetResetAcceptsByDuration() {
        assertThat(
                        baseBuilder()
                                .setProperty(
                                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "by_duration:PT1H")
                                .build()
                                .getProperties()
                                .getProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG))
                .isEqualTo("by_duration:PT1H");
    }

    @Test
    void testAutoOffsetResetRejectsValueTheConsumerRejects() {
        assertThatThrownBy(
                        () ->
                                baseBuilder()
                                        .setProperty(
                                                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                                                "by_duration:1h")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("auto.offset.reset can not be set to by_duration:1h.");
    }

    @Test
    void testAutoOffsetResetExplicitPropertyOverridesInitializerStrategy() {
        assertThat(
                        baseBuilder()
                                .setStartingOffsets(OffsetsInitializer.latest())
                                .setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                                .build()
                                .getProperties()
                                .getProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG))
                .isEqualTo("none");
    }

    private DynamicKafkaSourceBuilder<Integer> baseBuilder() {
        return DynamicKafkaSource.<Integer>builder()
                .setStreamIds(Collections.singleton("stream-1"))
                .setKafkaMetadataService(NoOpKafkaMetadataService.INSTANCE)
                .setDeserializer(
                        KafkaRecordDeserializationSchema.valueOnly(IntegerDeserializer.class));
    }

    private enum NoOpKafkaMetadataService implements KafkaMetadataService {
        INSTANCE;

        @Override
        public Set<KafkaStream> getAllStreams() {
            return Collections.emptySet();
        }

        @Override
        public Map<String, KafkaStream> describeStreams(Collection<String> streamIds) {
            return Collections.emptyMap();
        }

        @Override
        public boolean isClusterActive(String kafkaClusterId) {
            return true;
        }

        @Override
        public void close() {}
    }
}
