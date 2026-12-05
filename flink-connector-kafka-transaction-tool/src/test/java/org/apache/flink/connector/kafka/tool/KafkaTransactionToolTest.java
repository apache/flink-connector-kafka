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

import org.apache.flink.connector.kafka.sink.internal.FlinkKafkaInternalProducer;
import org.apache.flink.testutils.logging.LoggerAuditingExtension;

import org.apache.commons.cli.ParseException;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.slf4j.event.Level.ERROR;

/** Tests for {@link KafkaTransactionTool} CLI argument parsing. */
class KafkaTransactionToolTest {

    @RegisterExtension
    final LoggerAuditingExtension errorLogger =
            new LoggerAuditingExtension(KafkaTransactionTool.class, ERROR);

    @TempDir private Path temporaryDirectory;

    @ParameterizedTest
    @CsvSource({"producer-id, 100", "epoch, 5", "transaction-protocol, v2"})
    void testCommitOnlyOptionsAreRejectedBeforeCreatingClients(String option, String value) {
        final AtomicBoolean managerCreated = new AtomicBoolean();
        assertThat(
                        KafkaTransactionTool.run(
                                new String[] {
                                    "--action",
                                    "abort",
                                    "--bootstrap-servers",
                                    "localhost:9092",
                                    "--transactional-id",
                                    "tx-1",
                                    "--" + option,
                                    value
                                },
                                properties -> {
                                    managerCreated.set(true);
                                    throw new AssertionError(
                                            "Commit-only options must fail before client creation");
                                }))
                .isEqualTo(1);
        assertThat(managerCreated).isFalse();
    }

    @Test
    void testAbbreviatedOptionsAreRejected() {
        assertThat(
                        KafkaTransactionTool.run(
                                new String[] {
                                    "--act", "unknown",
                                    "--bootstrap-servers", "localhost:9092",
                                    "--transactional-id", "tx-1"
                                }))
                .isEqualTo(1);
        assertThat(KafkaTransactionTool.run(new String[] {"--hel"})).isEqualTo(1);
    }

    @Test
    void testParseErrorHelpIncludesSafetyNotes() {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        final PrintStream originalOutput = System.out;
        try (PrintStream stream = new PrintStream(output, true, StandardCharsets.UTF_8)) {
            System.setOut(stream);
            assertThat(KafkaTransactionTool.run(new String[] {"--action", "abort"})).isEqualTo(1);
        } finally {
            System.setOut(originalOutput);
        }
        assertThat(output.toString(StandardCharsets.UTF_8).replaceAll("\\s+", " "))
                .contains("job is stopped", "3 = unknown commit outcome");
    }

    @Test
    void testActionIsValidatedBeforeCreatingClients() {
        for (String[] arguments :
                Arrays.asList(
                        new String[] {
                            "--action", "unknown",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1"
                        },
                        new String[] {
                            "--action", "commit",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1",
                            "--producer-id", "100"
                        },
                        new String[] {
                            "--action", "commit",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1",
                            "--producer-id", "invalid",
                            "--epoch", "5"
                        },
                        new String[] {
                            "--action", "commit",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1",
                            "--producer-id", "-1",
                            "--epoch", "5"
                        },
                        new String[] {
                            "--action", "commit",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1",
                            "--producer-id", "100",
                            "--epoch", "-1"
                        })) {
            assertThat(
                            KafkaTransactionTool.run(
                                    arguments,
                                    properties -> {
                                        throw new AssertionError(
                                                "Invalid action must fail before client creation");
                                    }))
                    .isEqualTo(2);
        }
    }

    @Test
    void testNumericValidationPrecedesCommandConfigLoading() {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        final PrintStream originalError = System.err;
        try (PrintStream stream = new PrintStream(output, true, StandardCharsets.UTF_8)) {
            System.setErr(stream);
            assertThat(
                            KafkaTransactionTool.run(
                                    new String[] {
                                        "--action",
                                        "commit",
                                        "--bootstrap-servers",
                                        "localhost:9092",
                                        "--transactional-id",
                                        "tx-1",
                                        "--producer-id",
                                        "invalid",
                                        "--epoch",
                                        "5",
                                        "--command-config",
                                        temporaryDirectory.resolve("missing.properties").toString()
                                    }))
                    .isEqualTo(2);
        } finally {
            System.setErr(originalError);
        }
        assertThat(output.toString(StandardCharsets.UTF_8)).contains("Invalid numeric value");
    }

    @Test
    void testTransactionProtocolIsValidatedBeforeCreatingClients() {
        for (String[] arguments :
                Arrays.asList(
                        new String[] {
                            "--action", "commit",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1",
                            "--producer-id", "100",
                            "--epoch", "5",
                            "--transaction-protocol", "auto"
                        },
                        new String[] {
                            "--action", "abort",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1",
                            "--transaction-protocol", "v2"
                        })) {
            assertThat(
                            KafkaTransactionTool.run(
                                    arguments,
                                    properties -> {
                                        throw new AssertionError(
                                                "Invalid protocol must fail before client creation");
                                    }))
                    .isEqualTo(1);
        }
    }

    @Test
    void testLoadsCommandConfig() throws Exception {
        final Path configuration = temporaryDirectory.resolve("client.properties");
        Files.writeString(
                configuration,
                "# Client settings\nsecurity.protocol=SASL_SSL\nsasl.mechanism=GSSAPI\nmax.block.ms=30000\n");

        assertThat(KafkaTransactionTool.loadCommandConfig(configuration.toString()))
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "GSSAPI")
                .containsEntry("max.block.ms", "30000");
    }

    @Test
    void testCommandConfigIsOptional() throws Exception {
        assertThat(KafkaTransactionTool.loadCommandConfig(null)).isEmpty();
    }

    @Test
    void testMissingCommandConfigFails() {
        assertThatThrownBy(
                        () ->
                                KafkaTransactionTool.loadCommandConfig(
                                        temporaryDirectory
                                                .resolve("missing.properties")
                                                .toString()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Cannot load --command-config");
    }

    @Test
    void testMalformedCommandConfigFails() throws Exception {
        final Path configuration = temporaryDirectory.resolve("malformed.properties");
        Files.writeString(configuration, "client.id=\\uZZZZ\n");

        assertThatThrownBy(() -> KafkaTransactionTool.loadCommandConfig(configuration.toString()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Cannot load --command-config")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testHelpDoesNotAcceptAmbiguousArguments() {
        assertThat(KafkaTransactionTool.run(new String[] {"--help", "--help"})).isEqualTo(1);
        assertThat(KafkaTransactionTool.run(new String[] {"--help", "extra"})).isEqualTo(1);
    }

    @Test
    void testCommitPassesCommandConfigToManager() throws Exception {
        final Path configuration = temporaryDirectory.resolve("client.properties");
        Files.writeString(configuration, "security.protocol=SSL\nmax.block.ms=30000\n");
        final Properties received = new Properties();

        final int exitCode =
                KafkaTransactionTool.run(
                        new String[] {
                            "--action", "commit",
                            "--bootstrap-servers", "localhost:9092",
                            "--transactional-id", "tx-1",
                            "--producer-id", "100",
                            "--epoch", "5",
                            "--command-config", configuration.toString()
                        },
                        properties -> {
                            received.putAll(properties);
                            return new KafkaTransactionManager(
                                    properties,
                                    FlinkKafkaInternalProducer::new,
                                    TransactionLookups.inState(
                                            TransactionState.COMPLETE_COMMIT, 100, 5));
                        });

        assertThat(exitCode).isZero();
        assertThat(received)
                .containsEntry("security.protocol", "SSL")
                .containsEntry("max.block.ms", "30000");
    }

    @Test
    void testLeftoverArgumentsAreRejected() {
        assertThat(
                        KafkaTransactionTool.run(
                                new String[] {
                                    "--action", "unknown",
                                    "--bootstrap-servers", "localhost:9092",
                                    "--transactional-id", "tx-1",
                                    "extra"
                                }))
                .isEqualTo(1);
    }

    @Test
    void testHelpIncludesOperationalPreconditions() {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        final PrintStream originalOutput = System.out;
        try (PrintStream stream = new PrintStream(output, true, StandardCharsets.UTF_8)) {
            System.setOut(stream);
            assertThat(KafkaTransactionTool.run(new String[] {"--help"})).isZero();
        } finally {
            System.setOut(originalOutput);
        }

        assertThat(output.toString(StandardCharsets.UTF_8).replaceAll("\\s+", " "))
                .contains(
                        "job is stopped",
                        "cannot restart",
                        "data loss",
                        "new active transaction",
                        "ongoing transaction with the supplied producer ID and epoch",
                        "v2 matches the next epoch",
                        "coordinator verifies the previous producer ID",
                        "proceeds without the state check",
                        "commit whose ID is unchanged by trimming",
                        "outcome is unknown",
                        "unknown transactional ID",
                        "0 = success or explicit help (--help or -help)",
                        "1 = empty or invalid command line",
                        "2 = operation or validation error",
                        "3 = unknown commit outcome",
                        "not proof that the transaction was not committed",
                        "--command-config");
    }

    @ParameterizedTest
    @ValueSource(strings = {"--help", "-help"})
    void testExplicitHelpReturnsZero(String option) {
        assertThat(KafkaTransactionTool.run(new String[] {option})).isZero();
    }

    @Test
    void testEmptyArgsReturnsOne() {
        assertThat(KafkaTransactionTool.run(new String[] {})).isEqualTo(1);
    }

    @Test
    void testMissingRequiredArgsReturnsOne() {
        assertThat(KafkaTransactionTool.run(new String[] {"--action", "abort"})).isEqualTo(1);
    }

    @Test
    void testUnknownActionReturnsTwo() {
        assertThat(
                        KafkaTransactionTool.run(
                                new String[] {
                                    "--action", "unknown",
                                    "--bootstrap-servers", "localhost:9092",
                                    "--transactional-id", "tx-1"
                                }))
                .isEqualTo(2);
    }

    @Test
    void testUnknownActionWithCommitOnlyOptionsIsReportedBeforeCreatingClients() {
        final AtomicBoolean managerCreated = new AtomicBoolean();
        assertThat(
                        KafkaTransactionTool.run(
                                new String[] {
                                    "--action", "foo",
                                    "--bootstrap-servers", "localhost:9092",
                                    "--transactional-id", "tx-1",
                                    "--producer-id", "1",
                                    "--epoch", "1"
                                },
                                properties -> {
                                    managerCreated.set(true);
                                    throw new AssertionError(
                                            "Unknown action must fail before client creation");
                                }))
                .isEqualTo(2);
        assertThat(managerCreated).isFalse();
        assertThat(errorLogger.getMessages())
                .contains(
                        "Kafka transaction operation failed: Unknown action: foo. Supported actions: 'abort', 'commit'.");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "action",
                "bootstrap-servers",
                "transactional-id",
                "producer-id",
                "epoch",
                "transaction-protocol",
                "command-config"
            })
    void testDuplicateOptionIsRejected(String option) {
        final List<String> arguments =
                new ArrayList<>(
                        Arrays.asList(
                                "--action", "commit",
                                "--bootstrap-servers", "localhost:9092",
                                "--transactional-id", "tx-1",
                                "--producer-id", "100",
                                "--epoch", "5",
                                "--transaction-protocol", "v1",
                                "--command-config", "missing.properties"));
        arguments.add("--" + option);
        arguments.add("unexpected");
        final String[] duplicated = arguments.toArray(new String[0]);

        assertThatThrownBy(() -> KafkaTransactionTool.parseArguments(duplicated))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("--" + option + " must be specified only once");
        // The duplicate is reported before the missing configuration file is read.
        assertThat(KafkaTransactionTool.run(duplicated)).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource({"--epoch, 5", "--producer-id, 100"})
    void testCommitWithoutProducerIdOrEpochReturnsTwo(String suppliedOption, String value) {
        assertThat(
                        KafkaTransactionTool.run(
                                new String[] {
                                    "--action",
                                    "commit",
                                    "--bootstrap-servers",
                                    "localhost:9092",
                                    "--transactional-id",
                                    "tx-1",
                                    suppliedOption,
                                    value
                                }))
                .isEqualTo(2);
    }

    @ParameterizedTest
    @CsvSource({"abc, 5", "100, 50000", "100, xyz"})
    void testInvalidProducerIdOrEpochReturnsTwo(String producerId, String epoch) {
        assertThat(
                        KafkaTransactionTool.run(
                                new String[] {
                                    "--action", "commit",
                                    "--bootstrap-servers", "localhost:9092",
                                    "--transactional-id", "tx-1",
                                    "--producer-id", producerId,
                                    "--epoch", epoch
                                }))
                .isEqualTo(2);
    }

    @Test
    void testQuotedOptionValueIsKeptUnchanged() throws ParseException {
        assertThat(
                        KafkaTransactionTool.parseArguments(
                                        new String[] {
                                            "--action", "abort",
                                            "--bootstrap-servers", "localhost:9092",
                                            "--transactional-id", "\"quoted-id\""
                                        })
                                .getOptionValue(KafkaTransactionTool.OPTION_TRANSACTIONAL_ID))
                .isEqualTo("\"quoted-id\"");
    }

    @Test
    void testCommitOfAlreadyCommittedTransactionReturnsZeroWithoutProducer() {
        assertThat(
                        runCommit(
                                (properties, id) -> {
                                    throw new AssertionError(
                                            "A committed transaction needs no producer");
                                },
                                TransactionLookups.inState(
                                        TransactionState.COMPLETE_COMMIT, 100, 5)))
                .isZero();
    }

    @Test
    void testCommitOfAbortedTransactionReturnsTwoWithoutProducer() {
        assertThat(
                        runCommit(
                                (properties, id) -> {
                                    throw new AssertionError(
                                            "A rejected commit must not create a producer");
                                },
                                TransactionLookups.inState(
                                        TransactionState.COMPLETE_ABORT, 100, 5)))
                .isEqualTo(2);
        assertThat(errorLogger.getMessages())
                .anyMatch(message -> message.contains("commit was not attempted"));
    }

    @Test
    void testProducerSetupTimeoutReturnsTwo() {
        assertThat(
                        runCommit(
                                (properties, id) -> {
                                    throw new TimeoutException("Producer setup timed out");
                                }))
                .isEqualTo(2);
    }

    @Test
    void testCommitTimeoutReturnsThree() {
        assertThat(
                        runCommitWithFailure(
                                () -> new TimeoutException("Commit acknowledgement timed out")))
                .isEqualTo(3);
    }

    @Test
    void testCommitInterruptionReturnsThreeAndRestoresInterrupt() {
        try {
            assertThat(runCommitWithFailure(() -> new InterruptException("Commit interrupted")))
                    .isEqualTo(3);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testFencedCommitReturnsTwo() {
        assertThat(runCommitWithFailure(() -> new ProducerFencedException("Producer fenced")))
                .isEqualTo(2);
    }

    private static int runCommitWithFailure(Supplier<RuntimeException> failure) {
        return runCommit(
                (props, id) ->
                        new FlinkKafkaInternalProducer<byte[], byte[]>(props, id) {
                            @Override
                            public void commitTransaction() {
                                throw failure.get();
                            }
                        });
    }

    private static int runCommit(
            BiFunction<Properties, String, FlinkKafkaInternalProducer<?, ?>> producerFactory) {
        return runCommit(producerFactory, TransactionLookups.ongoing(100, 5));
    }

    private static int runCommit(
            BiFunction<Properties, String, FlinkKafkaInternalProducer<?, ?>> producerFactory,
            KafkaTransactionManager.TransactionLookup transactionLookup) {
        return KafkaTransactionTool.run(
                new String[] {
                    "--action", "commit",
                    "--bootstrap-servers", "localhost:9092",
                    "--transactional-id", "tx-1",
                    "--producer-id", "100",
                    "--epoch", "5"
                },
                properties ->
                        new KafkaTransactionManager(
                                properties, producerFactory, transactionLookup));
    }
}
