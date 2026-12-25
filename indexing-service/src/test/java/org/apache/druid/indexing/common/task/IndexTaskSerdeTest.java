/*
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

package org.apache.druid.indexing.common.task;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.indexing.common.task.IndexTask.IndexTuningConfig;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.data.CompressionFactory.LongEncodingStrategy;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.indexing.TuningConfig;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;

public class IndexTaskSerdeTest
{
  private static final ObjectMapper MAPPER = new DefaultObjectMapper();

  @BeforeAll
  public static void setup()
  {
    MAPPER.registerSubtypes(new NamedType(IndexTuningConfig.class, "index"));
  }

  @Test
  public void testSerdeTuningConfigWithDynamicPartitionsSpec() throws IOException
  {
    final IndexTuningConfig tuningConfig = TuningConfigBuilder
        .forIndexTask()
        .withPartitionsSpec(new DynamicPartitionsSpec(1000, 2000L))
        .withForceGuaranteedRollup(false)
        .build();
    assertSerdeTuningConfig(tuningConfig);
  }

  @Test
  public void testSerdeTuningConfigWithHashedPartitionsSpec() throws IOException
  {
    final IndexTuningConfig tuningConfig = TuningConfigBuilder
        .forIndexTask()
        .withPartitionsSpec(new HashedPartitionsSpec(null, 10, null))
        .withForceGuaranteedRollup(true)
        .build();
    assertSerdeTuningConfig(tuningConfig);
  }

  @Test
  public void testSerdeTuningConfigWithDeprecatedDynamicPartitionsSpec() throws IOException
  {
    final IndexTuningConfig tuningConfig = TuningConfigBuilder
        .forIndexTask()
        .withMaxRowsPerSegment(1000)
        .withMaxRowsInMemory(100)
        .withMaxBytesInMemory(2000L)
        .withMaxTotalRows(3000L)
        .withForceGuaranteedRollup(false)
        .withPushTimeout(100L)
        .withAwaitSegmentAvailabilityTimeoutMillis(1L)
        .build();
    assertSerdeTuningConfig(tuningConfig);
  }

  @Test
  public void testDeprecatedShardSettingsIgnoredForBestEffortRollup() throws IOException
  {
    final IndexTuningConfig tuningConfig = IndexTuningConfig.builder()
        .maxRowsInMemory(100)
        .maxBytesInMemory(2000L)
        .indexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .forceGuaranteedRollup(false)
        .pushTimeout(100L)
        .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
        .logParseExceptions(true)
        .maxParseExceptions(10)
        .maxSavedParseExceptions(100)
        .maxColumnsToMerge(1234)
        .build();
    final ObjectNode legacyJson = MAPPER.valueToTree(tuningConfig);
    legacyJson.put("numShards", 10);
    legacyJson.set("partitionDimensions", MAPPER.valueToTree(ImmutableList.of("dim1", "dim2")));
    final IndexTuningConfig fromJson = MAPPER.treeToValue(legacyJson, IndexTuningConfig.class);
    Assertions.assertNull(fromJson.getPartitionsSpec());
    Assertions.assertEquals(tuningConfig, fromJson);
    assertSerdeTuningConfig(fromJson);
  }

  @Test
  public void testForceGuaranteedRollupWithDynamicPartitionsSpec()
  {
    final IllegalArgumentException exception = Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> TuningConfigBuilder.forIndexTask()
                                  .withForceGuaranteedRollup(true)
                                  .withPartitionsSpec(new DynamicPartitionsSpec(1000, 2000L))
                                  .build()
    );
    Assertions.assertTrue(exception.getMessage().contains("DynamicPartitionsSpec cannot be used for perfect rollup"));
  }

  @Test
  public void testBestEffortRollupWithHashedPartitionsSpec()
  {
    final IllegalArgumentException exception = Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> TuningConfigBuilder.forIndexTask()
                                  .withForceGuaranteedRollup(false)
                                  .withPartitionsSpec(new HashedPartitionsSpec(null, 10, null))
                                  .build()
    );
    Assertions.assertTrue(exception.getMessage().contains("DynamicPartitionsSpec must be used for best-effort rollup"));
  }

  private static void assertSerdeTuningConfig(IndexTuningConfig tuningConfig) throws IOException
  {
    final byte[] json = MAPPER.writeValueAsBytes(tuningConfig);
    final IndexTuningConfig fromJson = (IndexTuningConfig) MAPPER.readValue(json, TuningConfig.class);
    Assertions.assertEquals(tuningConfig, fromJson);
  }
}
