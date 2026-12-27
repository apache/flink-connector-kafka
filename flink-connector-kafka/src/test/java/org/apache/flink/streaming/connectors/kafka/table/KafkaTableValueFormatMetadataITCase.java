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

package org.apache.flink.streaming.connectors.kafka.table;

import org.apache.flink.connector.kafka.testutils.KafkaUtil;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.util.TestLoggerExtension;

import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.apache.flink.streaming.connectors.kafka.table.KafkaTableTestUtils.collectAllRows;
import static org.assertj.core.api.Assertions.assertThat;

/** IT case for metadata columns of the value format in the Kafka table source. */
@Testcontainers
@ExtendWith({MiniClusterExtension.class, TestLoggerExtension.class})
class KafkaTableValueFormatMetadataITCase {

    @Container
    private static final KafkaContainer KAFKA_CONTAINER =
            KafkaUtil.createKafkaContainer(KafkaTableValueFormatMetadataITCase.class);

    @ParameterizedTest(name = "value.fields-include: {0}")
    @ValueSource(strings = {"ALL", "EXCEPT_KEY"})
    void testValueFormatMetadataWithKeyFields(final String valueFieldsInclude) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        final StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        final String topic = "value_format_metadata_topic_" + UUID.randomUUID();
        final String bootstraps = KAFKA_CONTAINER.getBootstrapServers();

        // write the key and the Debezium value as raw bytes
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE raw_writer (\n"
                                + "  `k` STRING,\n"
                                + "  `v` STRING\n"
                                + ") WITH (\n"
                                + "  'connector' = 'kafka',\n"
                                + "  'topic' = '%s',\n"
                                + "  'properties.bootstrap.servers' = '%s',\n"
                                + "  'key.format' = 'raw',\n"
                                + "  'key.fields' = 'k',\n"
                                + "  'value.format' = 'raw',\n"
                                + "  'value.fields-include' = 'EXCEPT_KEY'\n"
                                + ")",
                        topic, bootstraps));
        tEnv.executeSql(
                        "INSERT INTO raw_writer VALUES ('{\"id\":1}', "
                                + "'{\"before\":null,\"after\":{\"id\":1,\"name\":\"a\"},"
                                + "\"source\":{\"ts_ms\":1700000000000,\"db\":\"inventory\"},"
                                + "\"op\":\"c\"}')")
                .await();

        tEnv.executeSql(
                String.format(
                        "CREATE TABLE kafka (\n"
                                + "  `id` INT,\n"
                                + "  `name` STRING,\n"
                                + "  `src_ts` TIMESTAMP_LTZ(3) METADATA FROM 'value.source.timestamp' VIRTUAL,\n"
                                + "  `src_offset` BIGINT METADATA FROM 'offset' VIRTUAL,\n"
                                + "  `src_db` STRING METADATA FROM 'value.source.database' VIRTUAL\n"
                                + ") WITH (\n"
                                + "  'connector' = 'kafka',\n"
                                + "  'topic' = '%s',\n"
                                + "  'properties.bootstrap.servers' = '%s',\n"
                                + "  'properties.group.id' = 'flink-tests',\n"
                                + "  'scan.startup.mode' = 'earliest-offset',\n"
                                + "  'scan.bounded.mode' = 'latest-offset',\n"
                                + "  'key.format' = 'json',\n"
                                + "  'key.fields' = 'id',\n"
                                + "  'value.format' = 'debezium-json',\n"
                                + "  'value.fields-include' = '%s'\n"
                                + ")",
                        topic, bootstraps, valueFieldsInclude));

        final List<Row> result = collectAllRows(tEnv.sqlQuery("SELECT * FROM kafka"));

        assertThat(result)
                .containsExactly(
                        Row.of(1, "a", Instant.ofEpochMilli(1_700_000_000_000L), 0L, "inventory"));
    }
}
