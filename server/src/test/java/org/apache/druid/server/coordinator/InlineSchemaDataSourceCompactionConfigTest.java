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

package org.apache.druid.server.coordinator;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.SegmentsSplitHintSpec;
import org.apache.druid.data.input.impl.ClusteredValueGroupsBaseTableProjectionSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.indexer.CompactionEngine;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.CompressionFactory.LongEncodingStrategy;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.transform.CompactionTransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.junit.LoggerCaptureExtension;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.List;

public class InlineSchemaDataSourceCompactionConfigTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final LoggerCaptureExtension logger = new LoggerCaptureExtension(InlineSchemaDataSourceCompactionConfig.class);

  private static final ObjectMapper OBJECT_MAPPER;

  static {
    OBJECT_MAPPER = new DefaultObjectMapper();
    OBJECT_MAPPER.setInjectableValues(
        new InjectableValues.Std().addValue(ExprMacroTable.class, TestExprMacroTable.INSTANCE)
    );
  }

  @Test
  public void testRepeatedLegacyConfigReadsDoNotRepeatWarning() throws IOException
  {
    readLegacyConfig(100, null, null);
    logger.clearLogEvents();
    readLegacyConfig(100, null, null);
    readLegacyConfig(200, null, null);
    Assertions.assertTrue(logger.getLogEvents().isEmpty());
  }

  private static InlineSchemaDataSourceCompactionConfig readLegacyConfig(
      final Integer maxRowsPerSegment,
      final Long maxTotalRows,
      final UserCompactionTaskQueryTuningConfig tuningConfig
  ) throws IOException
  {
    final ObjectNode json = OBJECT_MAPPER.createObjectNode()
        .put("dataSource", "dataSource")
        .put("maxRowsPerSegment", maxRowsPerSegment);
    final ObjectNode tuningJson = tuningConfig == null
                                 ? OBJECT_MAPPER.createObjectNode()
                                 : OBJECT_MAPPER.valueToTree(tuningConfig);
    tuningJson.put("maxTotalRows", maxTotalRows);
    json.set("tuningConfig", tuningJson);
    return OBJECT_MAPPER.treeToValue(json, InlineSchemaDataSourceCompactionConfig.class);
  }

  @ParameterizedTest
  @CsvSource(value = {
      "5000000, null, 5000000",
      "5000000, 20000000, 5000000",
      "null, 20000000, 5000000",
      "-1, null, 5000000",
      "5000000, -1, 5000000"
  }, nullValues = "null")
  public void testStoredLegacyLimitsSerializeAsPartitionsSpec(
      final Integer maxRowsPerSegment,
      final Long maxTotalRows,
      final int expectedMaxRowsPerSegment
  ) throws IOException
  {
    final UserCompactionTaskQueryTuningConfig tuningConfig = UserCompactionTaskQueryTuningConfig.builder()
        .maxRowsInMemory(12345)
        .maxNumConcurrentSubTasks(3)
        .build();
    final InlineSchemaDataSourceCompactionConfig config = readLegacyConfig(maxRowsPerSegment, maxTotalRows, tuningConfig);
    Assertions.assertEquals(
        new DynamicPartitionsSpec(expectedMaxRowsPerSegment, maxTotalRows),
        config.getTuningConfig().getPartitionsSpec()
    );
    Assertions.assertEquals(12345, config.getTuningConfig().getMaxRowsInMemory());
    final ObjectNode json = OBJECT_MAPPER.valueToTree(config);
    Assertions.assertFalse(json.has("maxRowsPerSegment"));
    Assertions.assertFalse(json.get("tuningConfig").has("maxTotalRows"));
    final InlineSchemaDataSourceCompactionConfig roundTrip = OBJECT_MAPPER.treeToValue(
        json,
        InlineSchemaDataSourceCompactionConfig.class
    );
    Assertions.assertEquals(config, roundTrip);
    Assertions.assertEquals(config.hashCode(), roundTrip.hashCode());
    Assertions.assertEquals(config.toCompactionState(), roundTrip.toCompactionState());
  }

  @Test
  public void testStoredLegacyLimitWithoutTuningConfig() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = OBJECT_MAPPER.readValue(
        "{\"dataSource\":\"dataSource\",\"maxRowsPerSegment\":12345}",
        InlineSchemaDataSourceCompactionConfig.class
    );
    Assertions.assertEquals(new DynamicPartitionsSpec(12345, null), config.getTuningConfig().getPartitionsSpec());
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"100\"", "100.0"})
  public void testStoredLegacyNumbersKeepJacksonConversion(final String value) throws IOException
  {
    for (final String field : List.of("maxRowsPerSegment", "maxTotalRows")) {
      final String settings = "maxRowsPerSegment".equals(field)
                              ? "\"maxRowsPerSegment\":" + value
                              : "\"tuningConfig\":{\"maxTotalRows\":" + value + "}";
      final InlineSchemaDataSourceCompactionConfig config = OBJECT_MAPPER.readValue(
          "{\"dataSource\":\"dataSource\"," + settings + "}",
          InlineSchemaDataSourceCompactionConfig.class
      );
      Assertions.assertEquals(
          "maxRowsPerSegment".equals(field) ? new DynamicPartitionsSpec(100, null) : new DynamicPartitionsSpec(null, 100L),
          config.getTuningConfig().getPartitionsSpec()
      );
      Assertions.assertDoesNotThrow(config::toCompactionState);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "\"maxRowsPerSegment\":0",
      "\"maxRowsPerSegment\":-2",
      "\"tuningConfig\":{\"maxTotalRows\":0}",
      "\"tuningConfig\":{\"maxTotalRows\":-2}"
  })
  public void testInvalidLegacyLimitsAreRejectedWhileReadingJson(final String legacyLimit)
  {
    final JsonMappingException exception = Assertions.assertThrows(
        JsonMappingException.class,
        () -> OBJECT_MAPPER.readValue(
            "{\"dataSource\":\"dataSource\"," + legacyLimit + "}",
            InlineSchemaDataSourceCompactionConfig.class
        )
    );
    Assertions.assertTrue(exception.getMessage().contains("must be greater than 0"));
  }

  @Test
  public void testUnspecifiedPartitionsSpecRemainsUnspecified()
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig.builder()
        .forDataSource("dataSource")
        .build();
    Assertions.assertNull(config.getTuningConfig());
    Assertions.assertNull(config.toCompactionState().getPartitionsSpec());
    final UserCompactionTaskQueryTuningConfig tuningConfig = UserCompactionTaskQueryTuningConfig.builder()
        .maxRowsInMemory(12345)
        .build();
    Assertions.assertNull(config.toBuilder().withTuningConfig(tuningConfig).build()
                                .getTuningConfig().getPartitionsSpec());
  }

  @Test
  public void testExplicitPartitionsSpecTakesPrecedenceOverStoredLegacyLimits() throws IOException
  {
    for (final PartitionsSpec partitionsSpec : List.of(
        new DynamicPartitionsSpec(100, null),
        new HashedPartitionsSpec(null, 2, null)
    )) {
      final UserCompactionTaskQueryTuningConfig tuningConfig = UserCompactionTaskQueryTuningConfig.builder()
          .partitionsSpec(partitionsSpec)
          .build();
      final InlineSchemaDataSourceCompactionConfig config = readLegacyConfig(0, 20_000_000L, tuningConfig);
      Assertions.assertEquals(partitionsSpec, config.getTuningConfig().getPartitionsSpec());
      final InlineSchemaDataSourceCompactionConfig roundTrip = OBJECT_MAPPER.readValue(
          OBJECT_MAPPER.writeValueAsBytes(config),
          InlineSchemaDataSourceCompactionConfig.class
      );
      Assertions.assertEquals(config, roundTrip);
      Assertions.assertEquals(partitionsSpec, roundTrip.getTuningConfig().getPartitionsSpec());
      final InlineSchemaDataSourceCompactionConfig updated = roundTrip.toBuilder()
          .withTuningConfig(roundTrip.getTuningConfig().toBuilder()
                                    .partitionsSpec(new DynamicPartitionsSpec(200, null)).build())
          .build();
      Assertions.assertEquals(new DynamicPartitionsSpec(200, null), updated.getTuningConfig().getPartitionsSpec());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testLegacyJsonRetainsOmittedTotalRowLimitForMsq(final boolean hasTuningConfig) throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = OBJECT_MAPPER.readValue(
        "{\"dataSource\":\"dataSource\",\"engine\":\"msq\",\"maxRowsPerSegment\":12345"
        + (hasTuningConfig ? ",\"tuningConfig\":{}" : "")
        + "}",
        InlineSchemaDataSourceCompactionConfig.class
    );
    Assertions.assertEquals(new DynamicPartitionsSpec(12345, null), config.getTuningConfig().getPartitionsSpec());
    Assertions.assertTrue(config.validate(ClusterCompactionConfig.builder().build()).isValid());
    final InlineSchemaDataSourceCompactionConfig roundTrip = OBJECT_MAPPER.readValue(
        OBJECT_MAPPER.writeValueAsBytes(config),
        InlineSchemaDataSourceCompactionConfig.class
    );
    Assertions.assertEquals(config, roundTrip);
    Assertions.assertTrue(roundTrip.validate(ClusterCompactionConfig.builder().build()).isValid());
  }

  @Test
  public void testSerdeBasic() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-02-15/2024-02-16")))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(100_000_000_000_000L, fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getSkipIntervals(), fromJson.getSkipIntervals());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
    Assertions.assertEquals(config.getEngine(), fromJson.getEngine());
  }

  @Test
  public void testSerdeWithMaxRowsPerSegment() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = readLegacyConfig(30, null, null)
        .toBuilder()
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-01/2024-01-02")))
        .withEngine(CompactionEngine.MSQ)
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getEngine(), fromJson.getEngine());
  }

  @Test
  public void testSerdeWithMaxTotalRows() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-03-01/2024-03-02")))
        .withEngine(CompactionEngine.NATIVE)
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getEngine(), fromJson.getEngine());
  }

  @Test
  public void testSerdeMaxTotalRowsWithMaxRowsPerSegment() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = readLegacyConfig(10000, null, null)
        .toBuilder()
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-04-01/2024-04-02")))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
  }

  @Test
  public void testSerdeUserCompactionTuningConfig() throws IOException
  {
    final UserCompactionTaskQueryTuningConfig tuningConfig = UserCompactionTaskQueryTuningConfig.builder()
        .maxRowsInMemory(40000)
        .maxBytesInMemory(2000L)
        .splitHintSpec(new SegmentsSplitHintSpec(new HumanReadableBytes(100000L), null))
        .partitionsSpec(new DynamicPartitionsSpec(1000, 20000L))
        .indexSpec(
            IndexSpec.builder()
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .indexSpecForIntermediatePersists(
            IndexSpec.builder()
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.UNCOMPRESSED)
                     .withLongEncoding(LongEncodingStrategy.AUTO)
                     .build()
        )
        .maxPendingPersists(2)
        .pushTimeout(1000L)
        .segmentWriteOutMediumFactory(TmpFileSegmentWriteOutMediumFactory.instance())
        .maxNumConcurrentSubTasks(100)
        .maxRetry(5)
        .taskStatusCheckPeriodMs(1000L)
        .chatHandlerTimeout(new Duration(3000L))
        .chatHandlerNumRetries(7)
        .maxNumSegmentsToMerge(1000)
        .totalNumMergeTasks(100)
        .maxColumnsToMerge(2)
        .build();

    final String json = OBJECT_MAPPER.writeValueAsString(tuningConfig);
    final UserCompactionTaskQueryTuningConfig fromJson =
        OBJECT_MAPPER.readValue(json, UserCompactionTaskQueryTuningConfig.class);
    Assertions.assertEquals(tuningConfig, fromJson);
  }

  @Test
  public void testSerdeUserCompactionTuningConfigWithAppendableIndexSpec() throws IOException
  {
    final UserCompactionTaskQueryTuningConfig tuningConfig = UserCompactionTaskQueryTuningConfig.builder()
        .maxRowsInMemory(40000)
        .appendableIndexSpec(new OnheapIncrementalIndex.Spec(true))
        .maxBytesInMemory(2000L)
        .splitHintSpec(new SegmentsSplitHintSpec(new HumanReadableBytes(100000L), null))
        .partitionsSpec(new DynamicPartitionsSpec(1000, 20000L))
        .indexSpec(
            IndexSpec.builder()
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZ4)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .indexSpecForIntermediatePersists(
            IndexSpec.builder()
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.UNCOMPRESSED)
                     .withLongEncoding(LongEncodingStrategy.AUTO)
                     .build()
        )
        .maxPendingPersists(2)
        .pushTimeout(1000L)
        .segmentWriteOutMediumFactory(TmpFileSegmentWriteOutMediumFactory.instance())
        .maxNumConcurrentSubTasks(100)
        .maxRetry(5)
        .taskStatusCheckPeriodMs(1000L)
        .chatHandlerTimeout(new Duration(3000L))
        .chatHandlerNumRetries(7)
        .maxNumSegmentsToMerge(1000)
        .totalNumMergeTasks(100)
        .maxColumnsToMerge(2)
        .build();

    final String json = OBJECT_MAPPER.writeValueAsString(tuningConfig);
    final UserCompactionTaskQueryTuningConfig fromJson =
        OBJECT_MAPPER.readValue(json, UserCompactionTaskQueryTuningConfig.class);
    Assertions.assertEquals(tuningConfig, fromJson);
  }

  @Test
  public void testSerdeGranularitySpec() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withGranularitySpec(new UserCompactionTaskGranularityConfig(Granularities.HOUR, null, null))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
  }

  @Test
  public void testSerdeGranularitySpecWithQueryGranularity() throws Exception
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withGranularitySpec(new UserCompactionTaskGranularityConfig(null, Granularities.YEAR, null))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
    Assertions.assertNotNull(config.getGranularitySpec());
    Assertions.assertNotNull(fromJson.getGranularitySpec());
    Assertions.assertEquals(config.getGranularitySpec().getQueryGranularity(), fromJson.getGranularitySpec().getQueryGranularity());
  }

  @Test
  public void testSerdeWithNullGranularitySpec() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
  }

  @Test
  public void testSerdeGranularitySpecWithNullValues() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withGranularitySpec(new UserCompactionTaskGranularityConfig(null, null, null))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
  }

  @Test
  public void testSerdeGranularitySpecWithRollup() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withGranularitySpec(new UserCompactionTaskGranularityConfig(null, null, true))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
    Assertions.assertNotNull(config.getGranularitySpec());
    Assertions.assertNotNull(fromJson.getGranularitySpec());
    Assertions.assertEquals(config.getGranularitySpec().isRollup(), fromJson.getGranularitySpec().isRollup());
  }

  @Test
  public void testSerdeIOConfigWithNonNullDropExisting() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withGranularitySpec(new UserCompactionTaskGranularityConfig(Granularities.HOUR, null, null))
        .withIoConfig(new UserCompactionTaskIOConfig(true))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
    Assertions.assertEquals(config.getIoConfig(), fromJson.getIoConfig());
  }

  @Test
  public void testSerdeIOConfigWithNullDropExisting() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withGranularitySpec(new UserCompactionTaskGranularityConfig(Granularities.HOUR, null, null))
        .withIoConfig(new UserCompactionTaskIOConfig(null))
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getGranularitySpec(), fromJson.getGranularitySpec());
    Assertions.assertEquals(config.getIoConfig(), fromJson.getIoConfig());
  }

  @Test
  public void testSerdeDimensionsSpec() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withDimensionsSpec(
            new UserCompactionTaskDimensionsConfig(
                DimensionsSpec.getDefaultSchemas(ImmutableList.of("foo"))
            )
        )
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getDimensionsSpec(), fromJson.getDimensionsSpec());
  }

  @Test
  public void testSerdeTransformSpec() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withTransformSpec(
            new CompactionTransformSpec(
                new SelectorDimFilter("dim1", "foo", null),
                VirtualColumns.create(
                    new ExpressionVirtualColumn(
                        "isRobotFiltered",
                        "concat(isRobot, '_filtered')",
                        ColumnType.STRING,
                        ExprMacroTable.nil()
                    )
                )
            )
        )
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertEquals(config.getTransformSpec(), fromJson.getTransformSpec());
  }

  @Test
  public void testSerdeMetricsSpec() throws IOException
  {
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withSkipIntervals(List.of(Intervals.of("2024-01-15/2024-01-16")))
        .withMetricsSpec(new AggregatorFactory[]{new CountAggregatorFactory("cnt")})
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(25, fromJson.getTaskPriority());
    Assertions.assertEquals(config.getInputSegmentSizeBytes(), fromJson.getInputSegmentSizeBytes());
    Assertions.assertEquals(config, fromJson);
    Assertions.assertEquals(config.getSkipOffsetFromLatest(), fromJson.getSkipOffsetFromLatest());
    Assertions.assertEquals(config.getTuningConfig(), fromJson.getTuningConfig());
    Assertions.assertEquals(config.getTaskContext(), fromJson.getTaskContext());
    Assertions.assertArrayEquals(config.getMetricsSpec(), fromJson.getMetricsSpec());
  }

  @Test
  public void testSerdeBaseTable() throws IOException
  {
    final ClusteredValueGroupsBaseTableProjectionSpec baseTable =
        ClusteredValueGroupsBaseTableProjectionSpec.builder()
                                                   .columns(
                                                       new StringDimensionSchema("tenant"),
                                                       new LongDimensionSchema("__time")
                                                   )
                                                   .clusteringColumns("tenant")
                                                   .build();
    final InlineSchemaDataSourceCompactionConfig config = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource("dataSource")
        .withInputSegmentSizeBytes(500L)
        .withSkipOffsetFromLatest(new Period(3600))
        .withEngine(CompactionEngine.MSQ)
        .withBaseTable(baseTable)
        .withTaskContext(ImmutableMap.of("key", "val"))
        .build();
    final String json = OBJECT_MAPPER.writeValueAsString(config);
    final InlineSchemaDataSourceCompactionConfig fromJson = OBJECT_MAPPER.readValue(json, InlineSchemaDataSourceCompactionConfig.class);

    Assertions.assertEquals(config.getDataSource(), fromJson.getDataSource());
    Assertions.assertEquals(config.getBaseTable(), fromJson.getBaseTable());
    Assertions.assertEquals(baseTable, fromJson.getBaseTable());
    Assertions.assertEquals(config, fromJson);
  }
}
