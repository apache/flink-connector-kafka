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

import org.apache.kafka.clients.admin.TransactionDescription;
import org.apache.kafka.clients.admin.TransactionState;

import java.util.Collections;
import java.util.Map;
import java.util.OptionalLong;

/** Broker states for tests that run {@link KafkaTransactionManager} without a broker. */
final class TransactionLookups {

    private TransactionLookups() {}

    static KafkaTransactionManager.TransactionLookup ongoing(long producerId, int epoch) {
        return inState(TransactionState.ONGOING, producerId, epoch);
    }

    static KafkaTransactionManager.TransactionLookup inState(
            TransactionState state, long producerId, int epoch) {
        return (adminProperties, transactionalId, expectedProducerId, timeoutMs) ->
                Map.entry(transactionalId, description(state, producerId, epoch));
    }

    static TransactionDescription description(TransactionState state, long producerId, int epoch) {
        return new TransactionDescription(
                0, state, producerId, epoch, 60_000L, OptionalLong.empty(), Collections.emptySet());
    }
}
