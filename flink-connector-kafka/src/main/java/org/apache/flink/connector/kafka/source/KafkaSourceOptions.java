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
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

import java.time.Duration;
import java.util.Properties;
import java.util.function.Function;

/** Configurations for KafkaSource. */
@Internal
public class KafkaSourceOptions {

    public static final ConfigOption<String> CLIENT_ID_PREFIX =
            ConfigOptions.key("client.id.prefix")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The prefix to use for the Kafka consumers.");

    public static final ConfigOption<Long> PARTITION_DISCOVERY_INTERVAL_MS =
            ConfigOptions.key("partition.discovery.interval.ms")
                    .longType()
                    .defaultValue(Duration.ofMinutes(5).toMillis())
                    .withDescription(
                            "The interval in milliseconds for the Kafka source to discover "
                                    + "the new partitions. A non-positive value disables the partition discovery."
                                    + "The default value is 5 minutes, which is equal to the default value of metadata.max.age.ms in Kafka.");

    public static final ConfigOption<Integer> PARTITION_DISCOVERY_RETRIES =
            ConfigOptions.key("partition.discovery.retries")
                    .intType()
                    .defaultValue(0)
                    .withDescription(
                            "How many times the Kafka source enumerator retries a partition "
                                    + "discovery round that failed with a retriable Kafka error. "
                                    + "A round is the listing of the subscribed partitions or the "
                                    + "offset initialization of the partitions it found, and "
                                    + "every round starts with the full number of retries. The "
                                    + "job fails when a round uses up its retries or its time "
                                    + "budget, and right away on an error that is not retriable. "
                                    + "0 disables the retries. Must not be negative.");

    public static final ConfigOption<Long> PARTITION_DISCOVERY_RETRY_BACKOFF_MS =
            ConfigOptions.key("partition.discovery.retry.backoff.ms")
                    .longType()
                    .defaultValue(Duration.ofSeconds(1).toMillis())
                    .withDescription(
                            "The backoff in milliseconds before the first retry of a failed "
                                    + "partition discovery round. It grows exponentially on later "
                                    + "retries, and jitter is applied to it.");

    public static final ConfigOption<Long> PARTITION_DISCOVERY_RETRY_BACKOFF_MAX_MS =
            ConfigOptions.key("partition.discovery.retry.backoff.max.ms")
                    .longType()
                    .defaultValue(Duration.ofSeconds(10).toMillis())
                    .withDescription(
                            "The upper bound in milliseconds of the backoff between retries of a "
                                    + "failed partition discovery round, before jitter is applied.");

    public static final ConfigOption<Long> PARTITION_DISCOVERY_RETRY_TIMEOUT_MS =
            ConfigOptions.key("partition.discovery.retry.timeout.ms")
                    .longType()
                    .defaultValue(Duration.ofMinutes(2).toMillis())
                    .withDescription(
                            "The time budget in milliseconds for the retries of one partition "
                                    + "discovery round, counted from the start of its first "
                                    + "attempt. Once it is used up no retry is started and the "
                                    + "job fails, even if retries are left. A backoff that would "
                                    + "end after the budget is shortened, so the last retry "
                                    + "starts no later than the end of the budget. A running "
                                    + "attempt is not cut short, it is bounded by the timeouts of "
                                    + "the Kafka admin client. Keep the budget plus one admin "
                                    + "client API timeout below partition.discovery.interval.ms: "
                                    + "discovery runs at a fixed rate on a single thread, so a "
                                    + "round that overruns the interval makes the following "
                                    + "rounds run back to back.");

    public static final ConfigOption<Boolean> REGISTER_KAFKA_CONSUMER_METRICS =
            ConfigOptions.key("register.consumer.metrics")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to register metrics of KafkaConsumer into Flink metric group");

    public static final ConfigOption<Boolean> COMMIT_OFFSETS_ON_CHECKPOINT =
            ConfigOptions.key("commit.offsets.on.checkpoint")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Whether to commit consuming offset on checkpoint.");

    public static final ConfigOption<Long> POLL_TIMEOUT_MS =
            ConfigOptions.key("poll.timeout.ms")
                    .longType()
                    .defaultValue(Duration.ofSeconds(10).toMillis())
                    .withDescription(
                            "The maximum time in milliseconds the Kafka consumer blocks in a single "
                                    + "poll() call while waiting for records. Since the poll returns "
                                    + "as soon as records are available, a smaller value mainly makes "
                                    + "an idle split reader react faster to split changes, at the cost "
                                    + "of polling more often. 0 polls without blocking. Must not be "
                                    + "negative.");

    public static final ConfigOption<Boolean> TOPIC_INTEGRITY_CHECK_ENABLED =
            ConfigOptions.key("scan.topic-integrity-check.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to verify topic id during runtime and fail if the topic is missing or recreated");

    @SuppressWarnings("unchecked")
    public static <T> T getOption(
            Properties props, ConfigOption<?> configOption, Function<String, T> parser) {
        String value = props.getProperty(configOption.key());
        return (T) (value == null ? configOption.defaultValue() : parser.apply(value));
    }
}
