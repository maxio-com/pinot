/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.plugin.stream.kafka30;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.Bytes;
import org.apache.pinot.plugin.stream.kafka.KafkaMessageBatch;
import org.apache.pinot.plugin.stream.kafka.KafkaStreamConfigProperties;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.StreamConfig;
import org.testng.annotations.Test;

import static org.apache.kafka.clients.consumer.ConsumerRecord.NULL_CHECKSUM;
import static org.apache.kafka.common.record.LegacyRecord.NO_TIMESTAMP;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


/**
 * Regression tests for Kafka consumer seek decisions after prefetched and filtered batches.
 */
public class KafkaPartitionLevelConsumerSeekTest {
  private static final String TOPIC = "test-topic";
  private static final TopicPartition TOPIC_PARTITION = new TopicPartition(TOPIC, 0);

  @Test
  public void testRepeatedStartOffsetAfterNonEmptyFetchSeeksAgain() {
    Consumer<String, Bytes> mockConsumer = mock(Consumer.class);
    ConsumerRecords<String, Bytes> consumerRecords = records(record(291L));
    when(mockConsumer.poll(any(Duration.class))).thenReturn(consumerRecords, consumerRecords);

    KafkaPartitionLevelConsumer consumer = createConsumerWithMock(getStreamConfig(null), mockConsumer);
    KafkaMessageBatch firstBatch = consumer.fetchMessages(new LongMsgOffset(291L), 10000);
    KafkaMessageBatch repeatedBatch = consumer.fetchMessages(new LongMsgOffset(291L), 10000);

    assertEquals(firstBatch.getOffsetOfNextBatch().toString(), "292");
    assertEquals(repeatedBatch.getFirstMessageOffset().toString(), "291");
    verify(mockConsumer, times(2)).seek(TOPIC_PARTITION, 291L);
  }

  @Test
  public void testControlMarkerOnlyFetchDoesNotSeekAgain() {
    Consumer<String, Bytes> mockConsumer = mock(Consumer.class);
    ConsumerRecords<String, Bytes> emptyRecords =
        new ConsumerRecords<>(Map.of(TOPIC_PARTITION, List.<ConsumerRecord<String, Bytes>>of()));
    when(mockConsumer.poll(any(Duration.class))).thenReturn(emptyRecords, records(record(21L)));
    when(mockConsumer.position(eq(TOPIC_PARTITION), any(Duration.class))).thenReturn(21L);

    KafkaPartitionLevelConsumer consumer = createConsumerWithMock(
        getStreamConfig(KafkaStreamConfigProperties.LowLevelConsumer.KAFKA_ISOLATION_LEVEL_READ_COMMITTED),
        mockConsumer);
    KafkaMessageBatch markerOnlyBatch = consumer.fetchMessages(new LongMsgOffset(20L), 10000);
    KafkaMessageBatch nextBatch = consumer.fetchMessages(new LongMsgOffset(20L), 10000);

    assertEquals(markerOnlyBatch.getMessageCount(), 0);
    assertEquals(markerOnlyBatch.getOffsetOfNextBatch().toString(), "21");
    assertEquals(nextBatch.getFirstMessageOffset().toString(), "21");
    verify(mockConsumer, times(1)).seek(TOPIC_PARTITION, 20L);
  }

  private static KafkaPartitionLevelConsumer createConsumerWithMock(StreamConfig streamConfig,
      Consumer<String, Bytes> mockConsumer) {
    class FakeKafkaPartitionLevelConsumer extends KafkaPartitionLevelConsumer {
      FakeKafkaPartitionLevelConsumer(String clientId, StreamConfig config, int partition) {
        super(clientId, config, partition);
      }

      @Override
      protected Consumer<String, Bytes> createConsumer(Properties consumerProp) {
        return mockConsumer;
      }
    }
    return new FakeKafkaPartitionLevelConsumer("clientId-test", streamConfig, 0);
  }

  private static ConsumerRecords<String, Bytes> records(ConsumerRecord<String, Bytes> record) {
    return new ConsumerRecords<>(Map.of(TOPIC_PARTITION, List.of(record)));
  }

  private static ConsumerRecord<String, Bytes> record(long offset) {
    return new ConsumerRecord<>(TOPIC, 0, offset, NO_TIMESTAMP, TimestampType.NO_TIMESTAMP_TYPE, NULL_CHECKSUM, 3, 5,
        "key", bytes("value"));
  }

  private static Bytes bytes(String value) {
    return new Bytes(value.getBytes(StandardCharsets.UTF_8));
  }

  private static StreamConfig getStreamConfig(String isolationLevel) {
    Map<String, String> streamConfigMap = new HashMap<>();
    streamConfigMap.put("streamType", "kafka");
    streamConfigMap.put("stream.kafka.topic.name", TOPIC);
    streamConfigMap.put("stream.kafka.broker.list", "localhost:9092");
    streamConfigMap.put("stream.kafka.consumer.factory.class.name", KafkaConsumerFactory.class.getName());
    streamConfigMap.put("stream.kafka.decoder.class.name", "decoderClass");
    if (isolationLevel != null) {
      streamConfigMap.put("stream.kafka.isolation.level", isolationLevel);
    }
    return new StreamConfig("tableName_REALTIME", streamConfigMap);
  }
}
