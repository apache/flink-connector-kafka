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

package org.apache.flink.connector.kafka.source;

import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link KafkaPropertiesUtil}. */
class KafkaPropertiesUtilTest {

    @Test
    void testUsesInitializerStrategyWhenResetPropertiesAreAbsent() {
        assertThat(
                        KafkaPropertiesUtil.resolveAutoOffsetResetStrategy(
                                new Properties(), new Properties(), OffsetsInitializer.earliest()))
                .isEqualTo(OffsetResetStrategy.EARLIEST);

        assertThat(
                        KafkaPropertiesUtil.resolveAutoOffsetResetStrategy(
                                new Properties(), new Properties(), OffsetsInitializer.latest()))
                .isEqualTo(OffsetResetStrategy.EARLIEST);
    }

    @Test
    void testClusterResetPropertyOverridesInitializerStrategy() {
        assertThat(
                        KafkaPropertiesUtil.resolveAutoOffsetResetStrategy(
                                new Properties(),
                                resetProperties("none"),
                                OffsetsInitializer.earliest()))
                .isEqualTo(OffsetResetStrategy.NONE);
    }

    @Test
    void testClusterResetPropertyOverridesGlobalAndInitializerStrategies() {
        assertThat(
                        KafkaPropertiesUtil.resolveAutoOffsetResetStrategy(
                                resetProperties("none"),
                                resetProperties("earliest"),
                                OffsetsInitializer.latest()))
                .isEqualTo(OffsetResetStrategy.EARLIEST);
    }

    @Test
    void testDetectsDurationBasedResetStrategies() {
        assertThat(KafkaPropertiesUtil.isDurationBasedReset("by_duration:PT1H")).isTrue();
        assertThat(KafkaPropertiesUtil.isDurationBasedReset("BY_DURATION:PT1H")).isTrue();
        assertThat(KafkaPropertiesUtil.isDurationBasedReset("By_Duration:PT1H")).isTrue();
        assertThat(KafkaPropertiesUtil.isDurationBasedReset("earliest")).isFalse();
        assertThat(KafkaPropertiesUtil.isDurationBasedReset("latest")).isFalse();
        assertThat(KafkaPropertiesUtil.isDurationBasedReset("none")).isFalse();
        assertThat(KafkaPropertiesUtil.isDurationBasedReset("by_duratio")).isFalse();
    }

    @Test
    void testNormalizesDurationBasedResetStrategyPrefixOnly() {
        assertThat(KafkaPropertiesUtil.normalizeDurationBasedReset("by_duration:PT1H30M"))
                .isEqualTo("by_duration:PT1H30M");
        assertThat(KafkaPropertiesUtil.normalizeDurationBasedReset("BY_DURATION:PT1H30M"))
                .isEqualTo("by_duration:PT1H30M");
        assertThat(KafkaPropertiesUtil.normalizeDurationBasedReset("By_Duration:PT30M"))
                .isEqualTo("by_duration:PT30M");
    }

    @Test
    void testRejectsInvalidDuration() {
        assertThatThrownBy(
                        () -> KafkaPropertiesUtil.normalizeDurationBasedReset("by_duration:PT1H30"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("can not be set to by_duration:PT1H30");

        assertThatThrownBy(() -> KafkaPropertiesUtil.normalizeDurationBasedReset("by_duration:"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @MethodSource("allOffsetResetStrategyPairs")
    void testDetectsOnlyOpposingPositionalResetStrategies(
            OffsetResetStrategy configuredResetStrategy,
            OffsetResetStrategy initializerResetStrategy) {
        boolean expected =
                (configuredResetStrategy == OffsetResetStrategy.EARLIEST
                                && initializerResetStrategy == OffsetResetStrategy.LATEST)
                        || (configuredResetStrategy == OffsetResetStrategy.LATEST
                                && initializerResetStrategy == OffsetResetStrategy.EARLIEST);

        assertThat(
                        KafkaPropertiesUtil.hasOpposingOffsetResetStrategies(
                                configuredResetStrategy,
                                OffsetsInitializer.committedOffsets(initializerResetStrategy)))
                .isEqualTo(expected);
    }

    @Test
    void testDoesNotDetectOpposingStrategiesForInitializersResolvingConcreteOffsets() {
        TopicPartition tp = new TopicPartition("topic", 0);
        assertThat(
                        Stream.of(
                                OffsetsInitializer.latest(),
                                OffsetsInitializer.timestamp(0L),
                                OffsetsInitializer.offsets(Collections.singletonMap(tp, 0L))))
                .allSatisfy(
                        initializer ->
                                assertThat(
                                                KafkaPropertiesUtil
                                                        .hasOpposingOffsetResetStrategies(
                                                                OffsetResetStrategy.LATEST,
                                                                initializer))
                                        .isFalse());
    }

    private static Stream<Arguments> allOffsetResetStrategyPairs() {
        return Arrays.stream(OffsetResetStrategy.values())
                .flatMap(
                        configuredResetStrategy ->
                                Arrays.stream(OffsetResetStrategy.values())
                                        .map(
                                                initializerResetStrategy ->
                                                        Arguments.of(
                                                                configuredResetStrategy,
                                                                initializerResetStrategy)));
    }

    private static Properties resetProperties(String resetStrategy) {
        Properties properties = new Properties();
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, resetStrategy);
        return properties;
    }
}
