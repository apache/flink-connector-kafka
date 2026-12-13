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

package org.apache.flink.connector.kafka.source.metrics;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

import static org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics.CONSUMER_FETCH_MANAGER_GROUP;
import static org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics.PARTITION_GROUP;
import static org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics.RECORDS_LAG;
import static org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics.TOPIC_GROUP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit test for {@link KafkaSourceReaderMetrics}. */
class KafkaSourceReaderMetricsTest {

    private static final TopicPartition FOO_0 = new TopicPartition("foo", 0);
    private static final TopicPartition FOO_1 = new TopicPartition("foo", 1);
    private static final TopicPartition BAR_0 = new TopicPartition("bar", 0);
    private static final TopicPartition BAR_1 = new TopicPartition("bar", 1);

    @Test
    void testCurrentOffsetTracking() {
        MetricListener metricListener = new MetricListener();

        final KafkaSourceReaderMetrics kafkaSourceReaderMetrics =
                new KafkaSourceReaderMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));

        kafkaSourceReaderMetrics.registerTopicPartition(FOO_0);
        kafkaSourceReaderMetrics.registerTopicPartition(FOO_1);
        kafkaSourceReaderMetrics.registerTopicPartition(BAR_0);
        kafkaSourceReaderMetrics.registerTopicPartition(BAR_1);

        kafkaSourceReaderMetrics.recordCurrentOffset(FOO_0, 15213L);
        kafkaSourceReaderMetrics.recordCurrentOffset(FOO_1, 18213L);
        kafkaSourceReaderMetrics.recordCurrentOffset(BAR_0, 18613L);
        kafkaSourceReaderMetrics.recordCurrentOffset(BAR_1, 15513L);

        assertCurrentOffset(FOO_0, 15213L, metricListener);
        assertCurrentOffset(FOO_1, 18213L, metricListener);
        assertCurrentOffset(BAR_0, 18613L, metricListener);
        assertCurrentOffset(BAR_1, 15513L, metricListener);
    }

    @Test
    void testCommitOffsetTracking() {
        MetricListener metricListener = new MetricListener();

        final KafkaSourceReaderMetrics kafkaSourceReaderMetrics =
                new KafkaSourceReaderMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));

        kafkaSourceReaderMetrics.registerTopicPartition(FOO_0);
        kafkaSourceReaderMetrics.registerTopicPartition(FOO_1);
        kafkaSourceReaderMetrics.registerTopicPartition(BAR_0);
        kafkaSourceReaderMetrics.registerTopicPartition(BAR_1);

        kafkaSourceReaderMetrics.recordCommittedOffset(FOO_0, 15213L);
        kafkaSourceReaderMetrics.recordCommittedOffset(FOO_1, 18213L);
        kafkaSourceReaderMetrics.recordCommittedOffset(BAR_0, 18613L);
        kafkaSourceReaderMetrics.recordCommittedOffset(BAR_1, 15513L);

        assertCommittedOffset(FOO_0, 15213L, metricListener);
        assertCommittedOffset(FOO_1, 18213L, metricListener);
        assertCommittedOffset(BAR_0, 18613L, metricListener);
        assertCommittedOffset(BAR_1, 15513L, metricListener);

        final Optional<Counter> commitsSucceededCounter =
                metricListener.getCounter(
                        KafkaSourceReaderMetrics.KAFKA_SOURCE_READER_METRIC_GROUP,
                        KafkaSourceReaderMetrics.COMMITS_SUCCEEDED_METRIC_COUNTER);
        assertThat(commitsSucceededCounter).isPresent();
        assertThat(commitsSucceededCounter.get().getCount()).isEqualTo(0L);

        kafkaSourceReaderMetrics.recordSucceededCommit();

        assertThat(commitsSucceededCounter.get().getCount()).isEqualTo(1L);
    }

    @Test
    void testNonTrackingTopicPartition() {
        MetricListener metricListener = new MetricListener();
        final KafkaSourceReaderMetrics kafkaSourceReaderMetrics =
                new KafkaSourceReaderMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
        assertThatThrownBy(() -> kafkaSourceReaderMetrics.recordCurrentOffset(FOO_0, 15213L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> kafkaSourceReaderMetrics.recordCommittedOffset(FOO_0, 15213L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testFailedCommit() {
        MetricListener metricListener = new MetricListener();
        final KafkaSourceReaderMetrics kafkaSourceReaderMetrics =
                new KafkaSourceReaderMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
        kafkaSourceReaderMetrics.recordFailedCommit();
        final Optional<Counter> commitsFailedCounter =
                metricListener.getCounter(
                        KafkaSourceReaderMetrics.KAFKA_SOURCE_READER_METRIC_GROUP,
                        KafkaSourceReaderMetrics.COMMITS_FAILED_METRIC_COUNTER);
        assertThat(commitsFailedCounter).isPresent();
        assertThat(commitsFailedCounter.get().getCount()).isEqualTo(1L);
    }

    @Test
    void testRecordsLagTracking() {
        MetricListener metricListener = new MetricListener();
        final KafkaSourceReaderMetrics kafkaSourceReaderMetrics =
                new KafkaSourceReaderMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));

        kafkaSourceReaderMetrics.registerTopicPartition(FOO_0);
        kafkaSourceReaderMetrics.registerTopicPartition(FOO_1);
        kafkaSourceReaderMetrics.registerTopicPartition(BAR_0);

        // No partition has returned records yet, so none has a records-lag metric.
        assertRecordsLag(FOO_0, 0L, metricListener);

        try (RecordsLagConsumer consumer = new RecordsLagConsumer()) {
            consumer.setRecordsLag(FOO_0, 7);
            consumer.setRecordsLag(FOO_1, 3);
            consumer.setRecordsLag(BAR_0, 11);
            kafkaSourceReaderMetrics.maybeAddRecordsLagMetric(consumer, FOO_0);
            kafkaSourceReaderMetrics.maybeAddRecordsLagMetric(consumer, FOO_1);
            kafkaSourceReaderMetrics.maybeAddRecordsLagMetric(consumer, BAR_0);

            assertRecordsLag(FOO_0, 7L, metricListener);
            assertRecordsLag(FOO_1, 3L, metricListener);
            assertRecordsLag(BAR_0, 11L, metricListener);
            assertPendingRecords(21L, metricListener);

            // The gauges follow the live Kafka metric.
            consumer.setRecordsLag(FOO_0, 2);
            assertRecordsLag(FOO_0, 2L, metricListener);
            assertPendingRecords(16L, metricListener);

            // A partition that is no longer tracked reports 0 and leaves the total.
            kafkaSourceReaderMetrics.removeRecordsLagMetric(FOO_1);
            assertRecordsLag(FOO_1, 0L, metricListener);
            assertPendingRecords(13L, metricListener);
        }
    }

    // ----------- Assertions --------------

    private void assertCurrentOffset(
            TopicPartition tp, long expectedOffset, MetricListener metricListener) {
        final Optional<Gauge<Long>> currentOffsetGauge =
                metricListener.getGauge(
                        KafkaSourceReaderMetrics.KAFKA_SOURCE_READER_METRIC_GROUP,
                        TOPIC_GROUP,
                        tp.topic(),
                        PARTITION_GROUP,
                        String.valueOf(tp.partition()),
                        KafkaSourceReaderMetrics.CURRENT_OFFSET_METRIC_GAUGE);
        assertThat(currentOffsetGauge).isPresent();
        assertThat((long) currentOffsetGauge.get().getValue()).isEqualTo(expectedOffset);
    }

    private void assertCommittedOffset(
            TopicPartition tp, long expectedOffset, MetricListener metricListener) {
        final Optional<Gauge<Long>> committedOffsetGauge =
                metricListener.getGauge(
                        KafkaSourceReaderMetrics.KAFKA_SOURCE_READER_METRIC_GROUP,
                        TOPIC_GROUP,
                        tp.topic(),
                        PARTITION_GROUP,
                        String.valueOf(tp.partition()),
                        KafkaSourceReaderMetrics.COMMITTED_OFFSET_METRIC_GAUGE);
        assertThat(committedOffsetGauge).isPresent();
        assertThat((long) committedOffsetGauge.get().getValue()).isEqualTo(expectedOffset);
    }

    private void assertRecordsLag(
            TopicPartition tp, long expectedLag, MetricListener metricListener) {
        final Optional<Gauge<Long>> recordsLagGauge =
                metricListener.getGauge(
                        KafkaSourceReaderMetrics.KAFKA_SOURCE_READER_METRIC_GROUP,
                        TOPIC_GROUP,
                        tp.topic(),
                        PARTITION_GROUP,
                        String.valueOf(tp.partition()),
                        KafkaSourceReaderMetrics.RECORDS_LAG_METRIC_GAUGE);
        assertThat(recordsLagGauge).isPresent();
        assertThat((long) recordsLagGauge.get().getValue()).isEqualTo(expectedLag);
    }

    private void assertPendingRecords(long expectedPendingRecords, MetricListener metricListener) {
        final Optional<Gauge<Long>> pendingRecordsGauge =
                metricListener.getGauge(MetricNames.PENDING_RECORDS);
        assertThat(pendingRecordsGauge).isPresent();
        assertThat((long) pendingRecordsGauge.get().getValue()).isEqualTo(expectedPendingRecords);
    }

    /** A consumer that reports the records-lag metrics the test sets; it never connects. */
    private static final class RecordsLagConsumer extends KafkaConsumer<byte[], byte[]> {
        private final Map<MetricName, RecordsLagMetric> metrics = new HashMap<>();

        RecordsLagConsumer() {
            super(consumerProperties(), new ByteArrayDeserializer(), new ByteArrayDeserializer());
        }

        private static Properties consumerProperties() {
            final Properties properties = new Properties();
            properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
            return properties;
        }

        void setRecordsLag(TopicPartition tp, double lag) {
            final Map<String, String> tags = new HashMap<>();
            tags.put("topic", tp.topic());
            tags.put("partition", String.valueOf(tp.partition()));
            final MetricName name =
                    new MetricName(RECORDS_LAG, CONSUMER_FETCH_MANAGER_GROUP, "", tags);
            metrics.computeIfAbsent(name, RecordsLagMetric::new).lag = lag;
        }

        @Override
        public Map<MetricName, ? extends Metric> metrics() {
            return metrics;
        }
    }

    private static final class RecordsLagMetric implements Metric {
        private final MetricName name;
        private double lag;

        RecordsLagMetric(MetricName name) {
            this.name = name;
        }

        @Override
        public MetricName metricName() {
            return name;
        }

        @Override
        public Object metricValue() {
            return lag;
        }
    }
}
