---
title: Kafka 事务工具
weight: 4
type: docs
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Kafka 事务工具

Kafka 事务工具可以提交或中止 Flink 精确一次 Kafka sink 遗留的事务。
这类事务可能使配置了 `isolation.level=read_committed` 的消费者无法越过最后稳定偏移量。
该工具是独立的 Java 应用程序，无需运行中的 Flink 集群。

{{< hint warning >}}
仅在生产者作业已经停止且不会重启时使用此工具。如果可以通过 Flink 正常恢复作业，应由 Flink 处理事务。
提交事务会使其记录对 `read_committed` 消费者可见；中止事务会永久排除这些记录。
对错误的事务执行任一操作都可能破坏与 Flink checkpoint 的一致性。
{{< /hint >}}

## 获取工具

可执行构件的 Maven 坐标为 `org.apache.flink:flink-connector-kafka-transaction-tool`，
classifier 为 `uber-jar`。如果所选连接器发行版已将此构件发布到 Maven Central，
请将 `<version>` 替换为该发行版的版本号，然后使用 Maven 下载：

```bash
mvn dependency:copy \
  '-Dartifact=org.apache.flink:flink-connector-kafka-transaction-tool:<version>:jar:uber-jar' \
  -DoutputDirectory=.
```

下载的文件名为 `flink-connector-kafka-transaction-tool-<version>-uber-jar.jar`。
普通 JAR 不包含运行所需的依赖；较旧的连接器发行版不一定包含该工具。
对于尚未发布的版本，请按以下说明从源码构建。

要构建开发版本，请在包含 `flink-connector-kafka-transaction-tool` 模块的 Kafka 连接器源码根目录执行：

```bash
./mvnw clean package -pl flink-connector-kafka-transaction-tool -am -DskipTests
```

生成的可执行 JAR 位于 `flink-connector-kafka-transaction-tool/target/`，文件名为
`flink-connector-kafka-transaction-tool-<version>-uber-jar.jar`。`-am` 同时构建所需的 reactor 模块。
请使用所构建连接器版本支持的 Java 运行环境。以下命令中的 `TOOL_JAR` 应设置为该可执行 JAR 的路径。
先查看帮助：

```bash
java -jar "$TOOL_JAR" --help
```

## 配置 Kafka 访问

运行工具的环境必须能够连接 broker，并具有管理目标事务所需的认证信息和权限。
两种操作都会先通过 Kafka Admin API 检查事务 ID。检查需要该 ID 的 `Describe` 权限。
隔离生产者或发送提交请求还需要该 ID 的 `Write` 权限。
通过 `--command-config client.properties` 提供 Kafka 客户端属性。
例如，使用 TLS 和 PEM 格式信任库的集群可以配置：

```properties
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kafka/ca.pem
max.block.ms=60000
```

请按集群要求添加 SSL 客户端认证或 SASL 配置，例如 SASL 认证所需的 `sasl.mechanism` 和
`sasl.jaas.config`。限制对包含凭据的文件的访问。未指定 `--command-config` 时，使用 Kafka 的默认配置。

工具先加载文件属性，再用命令行指定的 bootstrap servers 和事务 ID 覆盖文件中的
`bootstrap.servers` 和 `transactional.id`。工具始终为 `key.serializer` 和 `value.serializer`
使用 `ByteArraySerializer`，覆盖文件中的对应配置，其他 producer 属性保持不变。
每次查询事务 ID、中止时初始化生产者以及提交事务，都分别以 `max.block.ms` 为等待上限。
未设置时使用 Kafka 客户端默认值。中止操作还将该值用作生产者正常关闭的等待时间。
提交操作关闭生产者时的宽限期为零。整条命令的耗时可能超过单次调用的上限。
broker 通过 `transaction.timeout.ms` 单独控制事务过期时间。

## 处理遗留事务

### 1. 停止作业并确定原始事务

确认生产者作业已停止，并禁用自动重启，包括外部调度器或 operator 发起的重启。
确保在人工处理期间没有其他生产者复用该事务 ID。

结合 Flink checkpoint/savepoint 信息和作业日志，确定准确的事务 ID，以及待处理记录对应的 checkpoint。
若要提交事务，还必须从 Flink 状态或日志中获取该原始事务记录的 producer ID 和 epoch。
该工具不会从 checkpoint 中提取这些值，也不提供事务列表功能。

| 仅提交操作可用的选项 | 默认值 | 含义 |
| --- | --- | --- |
| `--transaction-protocol` | `v1` | 用于完成事务的协议：`v1` 或 `v2`。 |

除非已核实原始事务使用 V2，否则保持默认值 `v1`。V2 要求生产者使用 Kafka 4.0 或更高版本的客户端，
且事务开始时 broker 已最终确定的 `transaction.version` 功能级别至少为 2。
请结合原始生产者的运行时版本、配置以及当时 broker 启用的功能进行确认。
仅凭集群当前启用的功能、producer epoch 或事务 describe 输出，无法确定原始协议；工具不会自动检测协议。

默认的 `v1` 可以完成进行中的 V2 事务。但是，原生 V2 提交会递增 producer epoch，
因此对已通过 V2 提交的事务使用 `v1` 提交会被拒绝；请先检查事务状态，再判断该错误的含义。
对于曾使用 V1 的事务 ID，使用 `v2` 处理其较早的 V1 事务，即使该事务已中止，工具也可能报告该事务已提交。
因此，仅对已核实的原始 V2 事务选择 `v2`。

Kafka 管理工具可以辅助检查事务状态，但作业重启后，broker 当前报告的 producer ID 和 epoch
可能属于较新的事务。不要用这些值替代原始事务的元数据。
如果无法确定事务与相关 Flink checkpoint 的对应关系，请勿手动提交。

### 2. 选择与恢复计划一致的结果

仅当记录属于已完成的 checkpoint 或 savepoint，且需要保留其输出时，才应提交事务，
同时确认后续恢复作业将如何处理这些记录。提交尚未完成 checkpoint 的事务，
可能使 Flink 恢复时重新处理的记录提前可见，从而产生重复数据。

仅当恢复计划明确要求丢弃事务中的记录时，才应中止事务。
如果 Flink 已经将对应的输入进度保存到 checkpoint，从该状态恢复时不会重新处理这些记录，
因此中止事务可能导致数据丢失。中止操作会隔离给定事务 ID 的前一个生产者，而不是选择某个旧 epoch。
重启后复用该 ID 的作业也会受到影响。

### 3. 执行所选操作

将以下示例值替换为已核实的事务信息。使用默认值 `v1` 恢复并提交原始事务：

```bash
java -jar "$TOOL_JAR" \
  --action commit \
  --bootstrap-servers broker1:9093 \
  --transactional-id flink-tx-1 \
  --producer-id 1005 \
  --epoch 4 \
  --command-config client.properties
```

对于已核实使用 V2 协议的事务，请在提交命令中添加 `--transaction-protocol v2`。
中止操作不接受此选项。

或者，隔离生产者并中止其未完成的事务：

```bash
java -jar "$TOOL_JAR" \
  --action abort \
  --bootstrap-servers broker1:9093 \
  --transactional-id flink-tx-1 \
  --command-config client.properties
```

只执行所选的一种操作。提交操作必须指定 `--producer-id` 和 `--epoch`，中止操作则拒绝这两个选项。
每个选项只能出现一次，且不接受位置参数。

两种操作都会先向 broker 查询事务 ID。若目标 ID 不存在，包括已按 `transactional.id.expiration.ms`
策略删除的 ID，工具会以退出码 `2` 终止操作。如果较旧的 broker 不支持 `DescribeTransactions`，
工具会记录警告并跳过状态检查，继续执行中止操作，或提交去除首尾空白后 ID 保持不变的事务。
在这些 broker 上，请手动核实目标 ID 和操作结果。隔离未知 ID 的生产者可能只会创建一个空事务条目。
若只需查询一个 ID，其他查询错误会使工具以退出码 `2` 终止操作。

提交时，请原样传入 checkpoint 中的事务 ID。如果 Kafka 客户端会去除 ID 首尾的空白字符，
Flink 在 broker 上使用的可能是原始 ID，也可能是去除空白后的 ID。工具会查询两种形式，
并使用 checkpoint 中的 producer ID 区分。只要其中一种形式与该 producer ID 匹配，
即使客户端没有另一种形式的 `Describe` 权限，工具也可以使用匹配的 ID。
producer ID 轮换后，checkpoint 中的 producer ID 已不再是当前值。此时，要重试带首尾空白字符的
事务 ID，必须有一种形式存在，且 broker 确认另一种形式不存在。如果 broker 不支持此查询，或仍无法
确定唯一目标，工具会在发送提交请求前以退出码 `2` 终止。

工具根据 broker 返回的状态决定是否发送提交请求。

- 若状态为 `ONGOING`，且 producer ID 和 epoch 均与给定值一致，工具会发送提交请求。
- 若状态为 `PREPARE_COMMIT` 或 `COMPLETE_COMMIT`，且 producer ID 相同，`v1` 要求 broker
  返回的 epoch 等于给定值，`v2` 要求其等于给定值加一。匹配时，工具会报告已有的提交结果，
  不发送提交请求，并以退出码 `0` 结束。请确认之后没有其他事务使用过该事务 ID。
- 当 V2 事务在 epoch `32766` 提交时，Kafka 会分配新的 producer ID。如果 broker 报告
  `COMPLETE_COMMIT`，且 producer ID 已改变、epoch 为 `0`，工具会发送 V2 提交重试请求。
  事务协调器会核对给定的 producer ID 是否为上一个 producer ID，并拒绝错误的 ID。
- 对于其他状态或不匹配的标识，工具以退出码 `2` 终止提交。

执行中止前，请在 broker 上核实事务 ID，并且仅对去除首尾空白后保持不变的 ID 使用中止操作。
执行隔离的 Kafka 生产者会去除配置中 ID 的首尾空白，因此对含首尾空白的原始 ID 执行中止可能会隔离另一个生产者。
中止操作会隔离已知事务 ID 的生产者，即使 broker 已提交或中止该事务，包括因
`transaction.timeout.ms` 超时而中止的事务。状态已不再是 `ONGOING` 时，工具会记录警告。
隔离操作会递增 epoch，保留已有的事务结果。

### 4. 处理不确定的结果

如果中止操作在存在性检查后失败，Kafka 可能已经隔离了前一个生产者。
如果初始化生产者时超时，Kafka 仍可能在超时后完成已发出的隔离请求。
在作业仍然停止的情况下，可以针对同一集群和已核实的事务 ID 安全地重复同一次中止操作。
这仅适用于重试中止；绝不能用中止操作处理结果不确定的提交。

如果状态检查、创建生产者或在本地恢复事务失败，工具返回退出码 `2`。本次调用没有尝试提交事务，但之前的提交尝试可能已经成功。

如果 Kafka 提交调用超时或被中断，工具返回退出码 `3`，表示结果**未知**。Kafka 可能已经接受或完成提交。
保持作业停止，检查 Kafka 事务状态和 broker 日志。如果需要重试，只能针对同一集群，
使用**相同的事务 ID、producer ID、epoch 和事务协议** 重试 `commit`。
提交结果不确定时，绝不能改为执行 `abort`。非零退出码并不能证明事务没有提交。

如果提交过程中工具被信号终止，例如按下 Ctrl-C 或收到 `SIGTERM`，JVM 会以该信号对应的退出码
（通常为 `130` 或 `143`）退出，且不会输出结果信息。应按退出码 `3` 处理：提交结果未知。

遇到生产者被隔离或协议相关的错误后，请保持作业停止，并检查原始生产者的日志和配置。
不要猜测或切换协议来尝试绕过错误。

工具使用以下退出码：

| 退出码 | 含义 |
| --- | --- |
| `0` | 所选操作成功完成、事务此前已提交，或通过 `--help` 或 `-help` 显式请求帮助。 |
| `1` | 命令行为空或参数解析失败。工具会显示用法。 |
| `2` | 配置、验证或其他操作错误。确定下一步操作前，应检查错误和 broker 状态。 |
| `3` | 提交超时或被中断，结果未知。不要中止事务。 |

### 5. 重启前验证

使用 Kafka 管理工具和 broker 日志确认目标事务的最终结果。
检查受影响的 `read_committed` 消费者是否继续推进，以及预期记录是否在提交后可见，或在中止后被排除。
消费者恢复推进本身不能证明处理的是正确的事务。记录事务标识、所选操作及其结果，
然后确认计划使用的 Flink 恢复点与该结果一致，再允许作业重启。
