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

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonPOJOBuilder;
import com.google.common.base.Preconditions;
import org.apache.druid.client.indexing.ClientCompactionRunnerInfo;
import org.apache.druid.common.config.Configs;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.BaseTableProjectionSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.CompactionEngine;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.transform.CompactionTransformSpec;
import org.apache.druid.timeline.CompactionState;
import org.joda.time.Interval;
import org.joda.time.Period;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

@JsonDeserialize(builder = InlineSchemaDataSourceCompactionConfig.JsonBuilder.class)
public class InlineSchemaDataSourceCompactionConfig implements DataSourceCompactionConfig
{
  @Nullable
  private final InvalidRowLimits invalidRowLimits;
  private final String dataSource;
  private final int taskPriority;
  private final long inputSegmentSizeBytes;

  public static Builder builder()
  {
    return new Builder();
  }

  private final Period skipOffsetFromLatest;
  private final List<Interval> skipIntervals;
  @Nullable
  private final UserCompactionTaskQueryTuningConfig tuningConfig;
  @Nullable
  private final UserCompactionTaskGranularityConfig granularitySpec;
  @Nullable
  private final UserCompactionTaskDimensionsConfig dimensionsSpec;
  @Nullable
  private final AggregatorFactory[] metricsSpec;
  @Nullable
  private final CompactionTransformSpec transformSpec;
  @Nullable
  private final List<AggregateProjectionSpec> projections;
  @Nullable
  private final BaseTableProjectionSpec baseTable;
  @Nullable
  private final UserCompactionTaskIOConfig ioConfig;
  @Nullable
  private final Map<String, Object> taskContext;
  @Nullable
  private final CompactionEngine engine;

  private InlineSchemaDataSourceCompactionConfig(final Builder builder)
  {
    this.dataSource = Preconditions.checkNotNull(builder.dataSource, "dataSource");
    this.taskPriority = Configs.valueOrDefault(builder.taskPriority, DEFAULT_COMPACTION_TASK_PRIORITY);
    this.inputSegmentSizeBytes = Configs.valueOrDefault(builder.inputSegmentSizeBytes, DEFAULT_INPUT_SEGMENT_SIZE_BYTES);
    this.skipOffsetFromLatest = Configs.valueOrDefault(builder.skipOffsetFromLatest, DEFAULT_SKIP_OFFSET_FROM_LATEST);
    this.skipIntervals = Configs.valueOrDefault(builder.skipIntervals, List.of());
    this.invalidRowLimits = builder.invalidRowLimits;
    this.tuningConfig = builder.tuningConfig;
    this.ioConfig = builder.ioConfig;
    this.granularitySpec = builder.granularitySpec;
    this.metricsSpec = builder.metricsSpec;
    this.dimensionsSpec = builder.dimensionsSpec;
    this.transformSpec = builder.transformSpec;
    this.projections = builder.projections;
    this.baseTable = builder.baseTable;
    this.taskContext = builder.taskContext;
    this.engine = builder.engine;
  }

  @JsonProperty
  @Override
  public String getDataSource()
  {
    return dataSource;
  }

  @JsonProperty
  @Override
  public int getTaskPriority()
  {
    return taskPriority;
  }

  @JsonProperty
  @Override
  public long getInputSegmentSizeBytes()
  {
    return inputSegmentSizeBytes;
  }

  @JsonProperty
  @Override
  public Period getSkipOffsetFromLatest()
  {
    return skipOffsetFromLatest;
  }

  @JsonProperty
  @Override
  public List<Interval> getSkipIntervals()
  {
    return skipIntervals;
  }

  @JsonIgnore
  @Nullable
  @Override
  public UserCompactionTaskQueryTuningConfig getTuningConfig()
  {
    return tuningConfig;
  }

  @JsonProperty("tuningConfig")
  private Object tuningConfigForJson()
  {
    return invalidRowLimits == null || invalidRowLimits.maxTotalRows() == null
           ? tuningConfig
           : new InvalidTuningConfig(tuningConfig, invalidRowLimits.maxTotalRows());
  }

  @JsonAnyGetter
  private Map<String, Integer> invalidLegacyFields()
  {
    return invalidRowLimits == null || invalidRowLimits.maxRowsPerSegment() == null
           ? Map.of()
           : Map.of("maxRowsPerSegment", invalidRowLimits.maxRowsPerSegment());
  }

  private record InvalidTuningConfig(
      @JsonUnwrapped UserCompactionTaskQueryTuningConfig tuningConfig,
      @JsonProperty("maxTotalRows") Long maxTotalRows
  )
  {
  }

  /** Invalid legacy records remain readable and retain their error until repaired or used. */
  private record InvalidRowLimits(@Nullable Integer maxRowsPerSegment, @Nullable Long maxTotalRows)
  {
    void validate()
    {
      new DynamicPartitionsSpec(maxRowsPerSegment, maxTotalRows);
    }
  }

  @JsonProperty
  @Nullable
  @Override
  public UserCompactionTaskIOConfig getIoConfig()
  {
    return ioConfig;
  }

  @JsonProperty
  @Nullable
  @Override
  public UserCompactionTaskGranularityConfig getGranularitySpec()
  {
    return granularitySpec;
  }

  @JsonProperty
  @Nullable
  @Override
  public UserCompactionTaskDimensionsConfig getDimensionsSpec()
  {
    return dimensionsSpec;
  }

  @JsonProperty
  @Nullable
  @Override
  public CompactionTransformSpec getTransformSpec()
  {
    return transformSpec;
  }

  @JsonProperty
  @Nullable
  @Override
  public AggregatorFactory[] getMetricsSpec()
  {
    return metricsSpec;
  }

  @JsonProperty
  @Nullable
  @Override
  public List<AggregateProjectionSpec> getProjections()
  {
    return projections;
  }

  @JsonProperty
  @Nullable
  @Override
  public BaseTableProjectionSpec getBaseTable()
  {
    return baseTable;
  }

  @JsonProperty
  @Nullable
  @Override
  public Map<String, Object> getTaskContext()
  {
    return taskContext;
  }

  @JsonProperty
  @Nullable
  @Override
  public CompactionEngine getEngine()
  {
    return engine;
  }

  @Nullable
  @JsonIgnore
  @Override
  public Granularity getSegmentGranularity()
  {
    return granularitySpec == null ? null : granularitySpec.getSegmentGranularity();
  }

  @Override
  public CompactionState toCompactionState()
  {
    if (invalidRowLimits != null) {
      invalidRowLimits.validate();
    }
    return DataSourceCompactionConfig.super.toCompactionState();
  }

  @Override
  public CompactionConfigValidationResult validate(ClusterCompactionConfig clusterCompactionConfig)
  {
    if (invalidRowLimits != null) {
      try {
        invalidRowLimits.validate();
      }
      catch (DruidException e) {
        return CompactionConfigValidationResult.failure("Invalid legacy row limits: %s", e.getMessage());
      }
    }
    return ClientCompactionRunnerInfo.validateCompactionConfig(this, clusterCompactionConfig.getEngine());
  }

  @Override
  public boolean equals(Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    InlineSchemaDataSourceCompactionConfig that = (InlineSchemaDataSourceCompactionConfig) o;
    return taskPriority == that.taskPriority &&
           inputSegmentSizeBytes == that.inputSegmentSizeBytes &&
           Objects.equals(dataSource, that.dataSource) &&
           Objects.equals(invalidRowLimits, that.invalidRowLimits) &&
           Objects.equals(skipOffsetFromLatest, that.skipOffsetFromLatest) &&
           Objects.equals(skipIntervals, that.skipIntervals) &&
           Objects.equals(tuningConfig, that.tuningConfig) &&
           Objects.equals(granularitySpec, that.granularitySpec) &&
           Objects.equals(dimensionsSpec, that.dimensionsSpec) &&
           Arrays.equals(metricsSpec, that.metricsSpec) &&
           Objects.equals(transformSpec, that.transformSpec) &&
           Objects.equals(projections, that.projections) &&
           Objects.equals(baseTable, that.baseTable) &&
           Objects.equals(ioConfig, that.ioConfig) &&
           this.engine == that.engine &&
           Objects.equals(taskContext, that.taskContext);
  }

  @Override
  public int hashCode()
  {
    int result = Objects.hash(
        dataSource,
        invalidRowLimits,
        taskPriority,
        inputSegmentSizeBytes,
        skipOffsetFromLatest,
        skipIntervals,
        tuningConfig,
        granularitySpec,
        dimensionsSpec,
        transformSpec,
        projections,
        baseTable,
        ioConfig,
        taskContext,
        engine
    );
    result = 31 * result + Arrays.hashCode(metricsSpec);
    return result;
  }

  /**
   * Creates a builder initialized with all fields from this config.
   * Useful for creating modified copies of an existing config.
   */
  public Builder toBuilder()
  {
    final Builder builder = new Builder()
        .forDataSource(this.dataSource)
        .withTaskPriority(this.taskPriority)
        .withInputSegmentSizeBytes(this.inputSegmentSizeBytes)
        .withSkipOffsetFromLatest(this.skipOffsetFromLatest)
        .withSkipIntervals(this.skipIntervals)
        .withTuningConfig(this.tuningConfig)
        .withGranularitySpec(this.granularitySpec)
        .withDimensionsSpec(this.dimensionsSpec)
        .withMetricsSpec(this.metricsSpec)
        .withTransformSpec(this.transformSpec)
        .withProjections(this.projections)
        .withBaseTable(this.baseTable)
        .withIoConfig(this.ioConfig)
        .withEngine(this.engine)
        .withTaskContext(this.taskContext);
    builder.invalidRowLimits = invalidRowLimits;
    return builder;
  }

  @JsonPOJOBuilder
  static class JsonBuilder extends Builder
  {
    private static final Logger log = new Logger(JsonBuilder.class);
    private Integer maxRowsPerSegment;
    private UserCompactionTaskQueryTuningConfig.JsonBuilder suppliedTuningConfig;

    @JsonProperty("maxRowsPerSegment")
    private void readMaxRowsPerSegment(@Nullable final Integer value)
    {
      maxRowsPerSegment = value;
      if (value != null) {
        log.warn("Property[maxRowsPerSegment] is deprecated. Use tuningConfig.partitionsSpec.maxRowsPerSegment instead.");
      }
    }

    @JsonProperty("tuningConfig")
    private void readTuningConfig(@Nullable final UserCompactionTaskQueryTuningConfig.JsonBuilder value)
    {
      suppliedTuningConfig = value;
    }

    @Override
    public InlineSchemaDataSourceCompactionConfig build()
    {
      try {
        if (suppliedTuningConfig != null) {
          withTuningConfig(suppliedTuningConfig.build(maxRowsPerSegment));
        } else if (maxRowsPerSegment != null) {
          withTuningConfig(UserCompactionTaskQueryTuningConfig.builder()
              .partitionsSpec(new DynamicPartitionsSpec(maxRowsPerSegment, null)).build());
        }
      }
      catch (DruidException e) {
        if (e.getCategory() != DruidException.Category.INVALID_INPUT) {
          throw e;
        }
        // Preserve invalid records so one datasource cannot block shared-config updates and deletes.
        withTuningConfig(suppliedTuningConfig == null ? null : suppliedTuningConfig.buildModern());
        ((Builder) this).invalidRowLimits = new InvalidRowLimits(
            maxRowsPerSegment,
            suppliedTuningConfig == null ? null : suppliedTuningConfig.maxTotalRows
        );
      }
      return super.build();
    }
  }

  public static class Builder
  {
    private InvalidRowLimits invalidRowLimits;
    @JsonProperty("dataSource")
    private String dataSource;
    @JsonProperty("taskPriority")
    private Integer taskPriority;
    @JsonProperty("inputSegmentSizeBytes")
    private Long inputSegmentSizeBytes;
    @JsonProperty("skipOffsetFromLatest")
    private Period skipOffsetFromLatest;
    @JsonProperty("skipIntervals")
    private List<Interval> skipIntervals;
    private UserCompactionTaskQueryTuningConfig tuningConfig;
    @JsonProperty("granularitySpec")
    private UserCompactionTaskGranularityConfig granularitySpec;
    @JsonProperty("dimensionsSpec")
    private UserCompactionTaskDimensionsConfig dimensionsSpec;
    @JsonProperty("metricsSpec")
    private AggregatorFactory[] metricsSpec;
    @JsonProperty("transformSpec")
    private CompactionTransformSpec transformSpec;
    @JsonProperty("projections")
    private List<AggregateProjectionSpec> projections;
    @JsonProperty("baseTable")
    private BaseTableProjectionSpec baseTable;
    @JsonProperty("ioConfig")
    private UserCompactionTaskIOConfig ioConfig;
    @JsonProperty("engine")
    private CompactionEngine engine;
    @JsonProperty("taskContext")
    private Map<String, Object> taskContext;

    public InlineSchemaDataSourceCompactionConfig build()
    {
      return new InlineSchemaDataSourceCompactionConfig(this);
    }

    @JsonProperty("dataSource")
    public Builder forDataSource(String dataSource)
    {
      this.dataSource = dataSource;
      return this;
    }

    public Builder withTaskPriority(Integer taskPriority)
    {
      this.taskPriority = taskPriority;
      return this;
    }

    public Builder withInputSegmentSizeBytes(Long inputSegmentSizeBytes)
    {
      this.inputSegmentSizeBytes = inputSegmentSizeBytes;
      return this;
    }

    public Builder withSkipOffsetFromLatest(Period skipOffsetFromLatest)
    {
      this.skipOffsetFromLatest = skipOffsetFromLatest;
      return this;
    }

    public Builder withSkipIntervals(List<Interval> skipIntervals)
    {
      this.skipIntervals = skipIntervals;
      return this;
    }

    public Builder withTuningConfig(
        UserCompactionTaskQueryTuningConfig tuningConfig
    )
    {
      this.tuningConfig = tuningConfig;
      this.invalidRowLimits = null;
      return this;
    }

    public Builder withGranularitySpec(
        UserCompactionTaskGranularityConfig granularitySpec
    )
    {
      this.granularitySpec = granularitySpec;
      return this;
    }

    public Builder withSegmentGranularity(Granularity segmentGranularity)
    {
      if (this.granularitySpec == null) {
        this.granularitySpec = new UserCompactionTaskGranularityConfig(segmentGranularity, null, null);
      } else {
        this.granularitySpec = new UserCompactionTaskGranularityConfig(
            segmentGranularity,
            this.granularitySpec.getQueryGranularity(),
            this.granularitySpec.isRollup()
        );
      }
      return this;
    }

    public Builder withQueryGranularityAndRollup(Granularity queryGranularity, Boolean rollup)
    {
      if (this.granularitySpec == null) {
        this.granularitySpec = new UserCompactionTaskGranularityConfig(null, queryGranularity, rollup);
      } else {
        this.granularitySpec = new UserCompactionTaskGranularityConfig(
            this.granularitySpec.getSegmentGranularity(),
            queryGranularity,
            rollup
        );
      }
      return this;
    }

    public Builder withDimensionsSpec(
        UserCompactionTaskDimensionsConfig dimensionsSpec
    )
    {
      this.dimensionsSpec = dimensionsSpec;
      return this;
    }

    public Builder withMetricsSpec(AggregatorFactory[] metricsSpec)
    {
      this.metricsSpec = metricsSpec;
      return this;
    }

    public Builder withTransformSpec(
        CompactionTransformSpec transformSpec
    )
    {
      this.transformSpec = transformSpec;
      return this;
    }

    public Builder withProjections(List<AggregateProjectionSpec> projections)
    {
      this.projections = projections;
      return this;
    }

    public Builder withBaseTable(BaseTableProjectionSpec baseTable)
    {
      this.baseTable = baseTable;
      return this;
    }

    public Builder withIoConfig(UserCompactionTaskIOConfig ioConfig)
    {
      this.ioConfig = ioConfig;
      return this;
    }

    public Builder withEngine(CompactionEngine engine)
    {
      this.engine = engine;
      return this;
    }

    public Builder withTaskContext(Map<String, Object> taskContext)
    {
      this.taskContext = taskContext;
      return this;
    }
  }
}
