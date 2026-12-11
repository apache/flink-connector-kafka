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

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import javax.annotation.Nonnull;

import java.util.Arrays;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;

/** Utility class for modify Kafka properties. */
@Internal
public class KafkaPropertiesUtil {

    private KafkaPropertiesUtil() {}

    public static void copyProperties(@Nonnull Properties from, @Nonnull Properties to) {
        for (String key : from.stringPropertyNames()) {
            to.setProperty(key, from.getProperty(key));
        }
    }

    /**
     * Resolves an explicit cluster or global {@code auto.offset.reset} before the initializer
     * default, and returns it in the form {@link #normalizeAutoOffsetReset(String)} produces.
     */
    public static String resolveAutoOffsetReset(
            @Nonnull Properties globalProperties,
            @Nonnull Properties clusterProperties,
            @Nonnull OffsetsInitializer startingOffsetsInitializer) {
        return normalizeAutoOffsetReset(
                clusterProperties.getProperty(
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                        globalProperties.getProperty(
                                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                                startingOffsetsInitializer.getAutoOffsetResetStrategy().name())));
    }

    /**
     * Validates a configured {@code auto.offset.reset} and returns the value to pass to the
     * consumer.
     *
     * <p>Leading and trailing whitespace is removed first, as the consumer does. {@code earliest},
     * {@code latest} and {@code none} are accepted in any case and returned in lower case. Any
     * other value, such as {@code by_duration:PT1H}, is checked by the validator of the {@code
     * kafka-clients} version on the classpath and returned otherwise unchanged, so the connector
     * accepts exactly the strategies the consumer accepts.
     *
     * @throws IllegalArgumentException if the consumer would reject the value
     */
    public static String normalizeAutoOffsetReset(@Nonnull String offsetResetConfig) {
        String trimmed = offsetResetConfig.trim();
        Optional<OffsetResetStrategy> strategy = parseOffsetResetStrategy(trimmed);
        if (strategy.isPresent()) {
            return strategy.get().name().toLowerCase(Locale.ROOT);
        }
        ConfigDef.Validator validator =
                ConsumerConfig.configDef()
                        .configKeys()
                        .get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG)
                        .validator;
        try {
            validator.ensureValid(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, trimmed);
        } catch (ConfigException e) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s can not be set to %s. Valid values: %s",
                            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetResetConfig, validator),
                    e);
        }
        return trimmed;
    }

    /**
     * Returns the {@link OffsetResetStrategy} named by {@code offsetResetConfig}, ignoring case and
     * surrounding whitespace, or an empty result for a strategy the enum cannot represent, such as
     * {@code by_duration}. It does not validate the value; see {@link
     * #normalizeAutoOffsetReset(String)}.
     */
    public static Optional<OffsetResetStrategy> parseOffsetResetStrategy(
            @Nonnull String offsetResetConfig) {
        return Arrays.stream(OffsetResetStrategy.values())
                .filter(strategy -> strategy.name().equalsIgnoreCase(offsetResetConfig.trim()))
                .findAny();
    }

    /**
     * Returns whether the configured reset opposes a positional initializer strategy. A {@code
     * by_duration} reset opposes both {@code earliest} and {@code latest}, since it starts at
     * neither end. Never true for an initializer that {@link
     * OffsetsInitializer#resolvesConcreteOffsets() resolves concrete offsets}, whose reset strategy
     * does not decide where a split starts.
     *
     * <p>{@code configuredOffsetReset} must come from {@link #normalizeAutoOffsetReset(String)}:
     * any value outside the enum is taken to be a valid {@code by_duration} strategy.
     */
    public static boolean hasOpposingOffsetResetStrategies(
            @Nonnull String configuredOffsetReset,
            @Nonnull OffsetsInitializer startingOffsetsInitializer) {
        if (startingOffsetsInitializer.resolvesConcreteOffsets()) {
            return false;
        }
        OffsetResetStrategy initializerResetStrategy =
                startingOffsetsInitializer.getAutoOffsetResetStrategy();
        if (!isPositionalResetStrategy(initializerResetStrategy)) {
            return false;
        }
        return parseOffsetResetStrategy(configuredOffsetReset)
                .map(
                        configuredResetStrategy ->
                                isPositionalResetStrategy(configuredResetStrategy)
                                        && configuredResetStrategy != initializerResetStrategy)
                // by_duration
                .orElse(true);
    }

    private static boolean isPositionalResetStrategy(OffsetResetStrategy resetStrategy) {
        return resetStrategy == OffsetResetStrategy.EARLIEST
                || resetStrategy == OffsetResetStrategy.LATEST;
    }

    /**
     * client.id is used for Kafka server side logging, see
     * https://docs.confluent.io/platform/current/installation/configuration/consumer-configs.html#consumerconfigs_client.id
     *
     * <p>Set client id prefix to avoid mbean collision warning logs. There are multiple instances
     * of the AdminClient/KafkaConsumer so each instance requires a different client id (i.e. also
     * per cluster).
     *
     * <p>Flink internally configures the clientId, making this the only way to customize the Kafka
     * client id parameter.
     *
     * <p>If this is not done, we will encounter warning logs of the form:
     *
     * <p>WARN org.apache.kafka.common.utils.AppInfoParser [] - Error registering AppInfo mbean
     * javax.management.InstanceAlreadyExistsException:
     * kafka.consumer:type=app-info,id=null-enumerator-consumer
     *
     * <p>WARN org.apache.kafka.common.utils.AppInfoParser [] - Error registering AppInfo mbean
     * javax.management.InstanceAlreadyExistsException:
     * kafka.admin.client:type=app-info,id=null-enumerator-admin-client
     */
    public static void setClientIdPrefix(Properties properties, String kafkaClusterId) {
        String userClientIdPrefix =
                properties.getProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key());
        properties.setProperty(
                KafkaSourceOptions.CLIENT_ID_PREFIX.key(),
                userClientIdPrefix + "-" + kafkaClusterId);
    }
}
