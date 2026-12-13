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

package org.apache.flink.connector.kafka.sink.internal;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the parts of {@link ProducerPoolImpl} that need no broker. */
class ProducerPoolImplTest {

    private static final String TRANSACTIONAL_ID = "test-transactional-id";

    private final List<FlinkKafkaInternalProducer<byte[], byte[]>> createdProducers =
            new ArrayList<>();
    private final IllegalStateException initFailure = new IllegalStateException("init failed");
    private final Consumer<FlinkKafkaInternalProducer<byte[], byte[]>> failingInit =
            producer -> {
                createdProducers.add(producer);
                throw initFailure;
            };

    @Test
    void closesNewProducerWhenInitFails() throws Exception {
        try (ProducerPoolImpl producerPool =
                new ProducerPoolImpl(getProducerConfig(), failingInit, Collections.emptyList())) {
            assertThatThrownBy(() -> producerPool.getTransactionalProducer(TRANSACTIONAL_ID, 1L))
                    .isSameAs(initFailure);

            assertThat(createdProducers)
                    .singleElement()
                    .satisfies(producer -> assertThat(producer.isClosed()).isTrue());
            assertThat(producerPool.getProducers()).isEmpty();
            assertThat(producerPool.getOngoingTransactions()).isEmpty();
        }
    }

    @Test
    void closesNewProducerWhenInitFailsWhileAbortingRestoredTransaction() throws Exception {
        CheckpointTransaction restored = new CheckpointTransaction(TRANSACTIONAL_ID, 1L);
        try (ProducerPoolImpl producerPool =
                new ProducerPoolImpl(
                        getProducerConfig(), failingInit, Collections.singletonList(restored))) {
            assertThatThrownBy(() -> producerPool.abortRestoredTransaction(TRANSACTIONAL_ID))
                    .isSameAs(initFailure);

            assertThat(createdProducers)
                    .singleElement()
                    .satisfies(producer -> assertThat(producer.isClosed()).isTrue());
            assertThat(producerPool.getProducers()).isEmpty();
            // the id stays reserved for the committer
            assertThat(producerPool.getOngoingTransactions()).containsExactly(restored);
        }
    }

    /** No broker is needed: the pool fails before it initializes a transaction. */
    private static Properties getProducerConfig() {
        Properties kafkaProducerConfig = new Properties();
        kafkaProducerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        kafkaProducerConfig.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        kafkaProducerConfig.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        return kafkaProducerConfig;
    }
}
