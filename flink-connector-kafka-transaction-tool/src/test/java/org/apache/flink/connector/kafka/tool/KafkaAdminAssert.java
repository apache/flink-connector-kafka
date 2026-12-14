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

package org.apache.flink.connector.kafka.tool;

import org.apache.flink.connector.kafka.testutils.TestKafkaContainer;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.admin.TransactionState;
import org.assertj.core.api.AbstractAssert;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.MapAssert;

import java.util.Collection;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

/** Assertions on Kafka transactions reported by the broker. */
public class KafkaAdminAssert extends AbstractAssert<KafkaAdminAssert, Admin>
        implements AutoCloseable {

    private KafkaAdminAssert(Admin admin) {
        super(admin, KafkaAdminAssert.class);
    }

    /** Creates an Admin client and closes it when the assertion is closed. */
    public static KafkaAdminAssert assertThat(TestKafkaContainer kafkaContainer) {
        final Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        return new KafkaAdminAssert(Admin.create(props));
    }

    public MapAssert<String, TransactionState> transactionStates() {
        try {
            final Collection<TransactionListing> listings = actual.listTransactions().all().get();
            final Map<String, TransactionState> states =
                    listings.stream()
                            .collect(
                                    Collectors.toMap(
                                            TransactionListing::transactionalId,
                                            TransactionListing::state));
            return Assertions.assertThat(states);
        } catch (Exception e) {
            throw new RuntimeException("Failed to list transactions from Kafka", e);
        }
    }

    @Override
    public void close() {
        actual.close();
    }
}
