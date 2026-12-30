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

package org.apache.flink.connector.kafka.source;

import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.enumerator.subscriber.KafkaSubscriber;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link KafkaSourceBuilder}. */
public class KafkaSourceBuilderTest {

    @Test
    public void testBuildSourceWithGroupId() {
        final KafkaSource<String> kafkaSource = getBasicBuilder().setGroupId("groupId").build();
        // Commit on checkpoint should be enabled by default
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT))
                .isTrue();
        // Auto commit should be disabled by default
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(
                                        ConfigOptions.key(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)
                                                .booleanType()
                                                .noDefaultValue()))
                .isFalse();
    }

    @Test
    public void testBuildSourceWithoutGroupId() {
        final KafkaSource<String> kafkaSource = getBasicBuilder().build();
        // Commit on checkpoint and auto commit should be disabled because group.id is not specified
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT))
                .isFalse();
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(
                                        ConfigOptions.key(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)
                                                .booleanType()
                                                .noDefaultValue()))
                .isFalse();
    }

    @Test
    public void testAutoOffsetResetDefaultsToInitializerStrategy() {
        assertThat(getAutoOffsetResetStrategy(getBasicBuilder().build())).isEqualTo("earliest");
    }

    @Test
    public void testAutoOffsetResetUsesExplicitProperty() {
        KafkaSource<String> kafkaSource =
                getBasicBuilder()
                        .setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                        .build();

        assertThat(getAutoOffsetResetStrategy(kafkaSource)).isEqualTo("none");
    }

    @Test
    public void testAutoOffsetResetNormalizesExplicitProperty() {
        KafkaSource<String> kafkaSource =
                getBasicBuilder()
                        .setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "EARLIEST")
                        .build();

        assertThat(getAutoOffsetResetStrategy(kafkaSource)).isEqualTo("earliest");
    }

    @Test
    public void testAutoOffsetResetAcceptsByDuration() {
        KafkaSource<String> kafkaSource =
                getBasicBuilder()
                        .setGroupId("groupId")
                        .setStartingOffsets(OffsetsInitializer.committedOffsets())
                        .setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "by_duration:PT1H")
                        .build();

        assertThat(getAutoOffsetResetStrategy(kafkaSource)).isEqualTo("by_duration:PT1H");
    }

    @Test
    public void testAutoOffsetResetRejectsValueTheConsumerRejects() {
        assertThatThrownBy(
                        () ->
                                getBasicBuilder()
                                        .setProperty(
                                                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                                                "by_duration:")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("auto.offset.reset can not be set to by_duration:.");
    }

    @Test
    public void testAutoOffsetResetExplicitPropertyOverridesInitializerStrategy() {
        KafkaSource<String> kafkaSource =
                getBasicBuilder()
                        .setStartingOffsets(OffsetsInitializer.latest())
                        .setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                        .build();

        assertThat(getAutoOffsetResetStrategy(kafkaSource)).isEqualTo("none");
    }

    @Test
    public void testEnableCommitOnCheckpointWithoutGroupId() {
        assertThatThrownBy(
                        () ->
                                getBasicBuilder()
                                        .setProperty(
                                                KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT
                                                        .key(),
                                                "true")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Property group.id is required when offset commit is enabled");
    }

    @Test
    public void testEnableAutoCommitWithoutGroupId() {
        assertThatThrownBy(
                        () ->
                                getBasicBuilder()
                                        .setProperty(
                                                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Property group.id is required when offset commit is enabled");
    }

    @Test
    public void testDisableOffsetCommitWithoutGroupId() {
        getBasicBuilder()
                .setProperty(KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT.key(), "false")
                .build();
        getBasicBuilder().setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false").build();
    }

    @Test
    public void testUsingCommittedOffsetsInitializerWithoutGroupId() {
        // Using OffsetsInitializer#committedOffsets as starting offsets
        assertThatThrownBy(
                        () ->
                                getBasicBuilder()
                                        .setStartingOffsets(OffsetsInitializer.committedOffsets())
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Property group.id is required when using committed offset for offsets initializer");

        // Using OffsetsInitializer#committedOffsets as stopping offsets
        assertThatThrownBy(
                        () ->
                                getBasicBuilder()
                                        .setBounded(OffsetsInitializer.committedOffsets())
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Property group.id is required when using committed offset for offsets initializer");

        // Using OffsetsInitializer#offsets to manually specify committed offset as starting offset
        assertThatThrownBy(
                        () -> {
                            final Map<TopicPartition, Long> offsetMap = new HashMap<>();
                            offsetMap.put(
                                    new TopicPartition("topic", 0),
                                    KafkaPartitionSplit.COMMITTED_OFFSET);
                            getBasicBuilder()
                                    .setStartingOffsets(OffsetsInitializer.offsets(offsetMap))
                                    .build();
                        })
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Property group.id is required because partition topic-0 is initialized with committed offset");
    }

    @Test
    public void testSettingCustomKafkaSubscriber() {
        ExampleCustomSubscriber exampleCustomSubscriber = new ExampleCustomSubscriber();
        KafkaSourceBuilder<String> customKafkaSubscriberBuilder =
                new KafkaSourceBuilder<String>()
                        .setBootstrapServers("testServer")
                        .setKafkaSubscriber(exampleCustomSubscriber)
                        .setDeserializer(
                                KafkaRecordDeserializationSchema.valueOnly(
                                        StringDeserializer.class));

        assertThat(customKafkaSubscriberBuilder.build().getKafkaSubscriber())
                .isEqualTo(exampleCustomSubscriber);

        assertThatThrownBy(() -> customKafkaSubscriberBuilder.setTopics("topic"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Cannot use topics for consumption because a ExampleCustomSubscriber is already set for consumption.");

        assertThatThrownBy(
                        () -> customKafkaSubscriberBuilder.setTopicPattern(Pattern.compile(".+")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Cannot use topic pattern for consumption because a ExampleCustomSubscriber is already set for consumption.");

        assertThatThrownBy(
                        () ->
                                customKafkaSubscriberBuilder.setPartitions(
                                        Collections.singleton(new TopicPartition("topic", 0))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Cannot use partitions for consumption because a ExampleCustomSubscriber is already set for consumption.");
    }

    @ParameterizedTest
    @MethodSource("provideSettingCustomDeserializerTestParameters")
    public void testSettingCustomDeserializer(String propertyKey, String propertyValue) {
        final KafkaSource<String> kafkaSource =
                getBasicBuilder().setProperty(propertyKey, propertyValue).build();
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(ConfigOptions.key(propertyKey).stringType().noDefaultValue()))
                .isEqualTo(propertyValue);
    }

    @ParameterizedTest
    @MethodSource("provideInvalidCustomDeserializersTestParameters")
    public void testSettingInvalidCustomDeserializers(
            String propertyKey, String propertyValue, String expectedError) {
        assertThatThrownBy(() -> getBasicBuilder().setProperty(propertyKey, propertyValue).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(expectedError);
    }

    @Test
    public void testDefaultPartitionDiscovery() {
        final KafkaSource<String> kafkaSource = getBasicBuilder().build();
        // Commit on checkpoint and auto commit should be disabled because group.id is not specified
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS))
                .isEqualTo(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.defaultValue());
    }

    @Test
    public void testPeriodPartitionDiscovery() {
        final KafkaSource<String> kafkaSource =
                getBasicBuilder().setBounded(OffsetsInitializer.latest()).build();
        // Commit on checkpoint and auto commit should be disabled because group.id is not specified
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS))
                .isEqualTo(-1L);
    }

    @Test
    public void testDefaultCheckSourceIntegrity() {
        final KafkaSource<String> kafkaSource = getBasicBuilder().build();
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(KafkaSourceOptions.TOPIC_INTEGRITY_CHECK_ENABLED))
                .isEqualTo(KafkaSourceOptions.TOPIC_INTEGRITY_CHECK_ENABLED.defaultValue());
    }

    @Test
    public void testCheckSourceIntegrityEnabled() {
        boolean checkSourceIntegrity = true;
        final KafkaSource<String> kafkaSource =
                getBasicBuilder()
                        .setProperty(
                                KafkaSourceOptions.TOPIC_INTEGRITY_CHECK_ENABLED.key(),
                                Boolean.toString(checkSourceIntegrity))
                        .build();
        assertThat(
                        kafkaSource
                                .getConfiguration()
                                .get(KafkaSourceOptions.TOPIC_INTEGRITY_CHECK_ENABLED))
                .isEqualTo(checkSourceIntegrity);
    }

    @Test
    public void testTopicIntegrityCheckEnabledWithoutTopicIntegrityAwareSubscriber() {
        assertThatThrownBy(
                        () ->
                                new KafkaSourceBuilder<String>()
                                        .setBootstrapServers("testServer")
                                        .setDeserializer(
                                                KafkaRecordDeserializationSchema.valueOnly(
                                                        StringDeserializer.class))
                                        .enableTopicIntegrityCheck()
                                        .setKafkaSubscriber(
                                                new KafkaSubscriber() {
                                                    @Override
                                                    public Set<TopicPartition>
                                                            getSubscribedTopicPartitions(
                                                                    AdminClient adminClient) {
                                                        return null;
                                                    }
                                                })
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Topic integrity check is not supported for non TopicMetadataSettable subscriber");
    }

    @Test
    public void testRejectsInvalidPartitionDiscoveryRetryOptions() {
        assertThatThrownBy(
                        () ->
                                getBasicBuilder()
                                        .setProperty(
                                                KafkaSourceOptions.PARTITION_DISCOVERY_RETRIES
                                                        .key(),
                                                "3")
                                        .setProperty(
                                                KafkaSourceOptions
                                                        .PARTITION_DISCOVERY_RETRY_BACKOFF_MS
                                                        .key(),
                                                "20000")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        KafkaSourceOptions.PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS.key());
    }

    private KafkaSourceBuilder<String> getBasicBuilder() {
        return new KafkaSourceBuilder<String>()
                .setBootstrapServers("testServer")
                .setTopics("topic")
                .setDeserializer(
                        KafkaRecordDeserializationSchema.valueOnly(StringDeserializer.class));
    }

    private String getAutoOffsetResetStrategy(KafkaSource<?> kafkaSource) {
        return kafkaSource
                .getConfiguration()
                .get(
                        ConfigOptions.key(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG)
                                .stringType()
                                .noDefaultValue());
    }

    private static class ExampleCustomSubscriber implements KafkaSubscriber {

        @Override
        public Set<TopicPartition> getSubscribedTopicPartitions(AdminClient adminClient) {
            return Collections.singleton(new TopicPartition("topic", 0));
        }
    }

    private static Stream<Arguments> provideSettingCustomDeserializerTestParameters() {
        return Stream.of(
                Arguments.of(
                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                        TestByteArrayDeserializer.class.getName()),
                Arguments.of(
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                        TestByteArrayDeserializer.class.getName()));
    }

    private static Stream<Arguments> provideInvalidCustomDeserializersTestParameters() {
        String deserOne = String.class.getName();
        String deserTwo = "NoneExistentClass";
        String deserThree = StringDeserializer.class.getName();
        return Stream.of(
                Arguments.of(
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                        deserOne,
                        String.format(
                                "Deserializer class %s is not a subclass of org.apache.kafka.common.serialization.Deserializer",
                                deserOne)),
                Arguments.of(
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                        deserTwo,
                        String.format("Deserializer class %s not found", deserTwo)),
                Arguments.of(
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                        deserThree,
                        String.format(
                                "Deserializer class %s does not deserialize byte[]", deserThree)),
                Arguments.of(
                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                        deserThree,
                        String.format(
                                "Deserializer class %s does not deserialize byte[]", deserThree)));
    }

    private class TestByteArrayDeserializer extends ByteArrayDeserializer {}
}
