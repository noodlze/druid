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

package org.apache.druid.client.indexing;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonPOJOBuilder;
import io.netty.util.SuppressForbidden;
import org.apache.druid.data.input.SplitHintSpec;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.incremental.AppendableIndexSpec;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.apache.druid.server.coordinator.DataSourceCompactionConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskQueryTuningConfig;
import org.joda.time.Duration;

import javax.annotation.Nullable;

import java.util.Objects;

@JsonDeserialize(builder = ClientCompactionTaskQueryTuningConfig.JsonBuilder.class)
public class ClientCompactionTaskQueryTuningConfig
{
  @Deprecated
  @Nullable
  private final Integer maxRowsPerSegment;
  @Nullable
  private final Integer maxRowsInMemory;
  @Nullable
  private final Long maxBytesInMemory;
  @Deprecated
  @Nullable
  private final Long maxTotalRows;
  @Nullable
  private final SplitHintSpec splitHintSpec;
  @Nullable
  private final PartitionsSpec partitionsSpec;
  @Nullable
  private final IndexSpec indexSpec;
  @Nullable
  private final IndexSpec indexSpecForIntermediatePersists;
  @Nullable
  private final Integer maxPendingPersists;
  @Nullable
  private final Long pushTimeout;
  @Nullable
  private final SegmentWriteOutMediumFactory segmentWriteOutMediumFactory;
  @Nullable
  private final Integer maxNumConcurrentSubTasks;
  @Nullable
  private final Integer maxRetry;
  @Nullable
  private final Long taskStatusCheckPeriodMs;
  @Nullable
  private final Duration chatHandlerTimeout;
  @Nullable
  private final Integer chatHandlerNumRetries;
  @Nullable
  private final Integer maxNumSegmentsToMerge;
  @Nullable
  private final Integer totalNumMergeTasks;
  @Nullable
  private final Integer maxColumnsToMerge;
  @Nullable
  private final AppendableIndexSpec appendableIndexSpec;

  @SuppressForbidden(reason = "DataSourceCompactionConfig#getMaxRowsPerSegment")
  public static ClientCompactionTaskQueryTuningConfig from(
      DataSourceCompactionConfig compactionConfig
  )
  {
    if (compactionConfig == null) {
      return from(null, null, null);
    } else {
      // Preserve the legacy value for external callers; execution uses the resolved partitionsSpec.
      return from(compactionConfig.getTuningConfig(), compactionConfig.getMaxRowsPerSegment(), null);
    }
  }

  public static ClientCompactionTaskQueryTuningConfig from(
      @Nullable final UserCompactionTaskQueryTuningConfig tuningConfig,
      @Nullable final Integer maxRowsPerSegment,
      @Nullable final Boolean preserveExistingMetrics
  )
  {
    final Builder<?> builder = tuningConfig == null ? new Builder<>() : new Builder<>(tuningConfig);
    builder.legacyRowLimits(maxRowsPerSegment, builder.legacyMaxTotalRows);
    builder.partitionsSpec(resolvePartitionsSpec(tuningConfig, maxRowsPerSegment));
    if (builder.appendableIndexSpec == null) {
      builder.appendableIndexSpec(new OnheapIncrementalIndex.Spec(preserveExistingMetrics));
    }
    return builder.build();
  }

  /**
   * Converts legacy row limits into a partition specification. An explicit specification takes precedence, and
   * omitted limits remain unresolved so each compaction engine can apply its own rules.
   */
  @Nullable
  public static PartitionsSpec resolvePartitionsSpec(
      @Nullable final ClientCompactionTaskQueryTuningConfig tuningConfig,
      @Nullable final Integer maxRowsPerSegment
  )
  {
    if (tuningConfig != null && tuningConfig.partitionsSpec != null) {
      return tuningConfig.partitionsSpec;
    }
    final Integer rows = maxRowsPerSegment != null
                         ? maxRowsPerSegment
                         : tuningConfig == null ? null : tuningConfig.maxRowsPerSegment;
    final Long totalRows = tuningConfig == null ? null : tuningConfig.maxTotalRows;
    return rows == null && totalRows == null ? null : new DynamicPartitionsSpec(rows, totalRows);
  }

  public ClientCompactionTaskQueryTuningConfig(
      @Deprecated @Nullable final Integer maxRowsPerSegment,
      @Nullable final AppendableIndexSpec appendableIndexSpec,
      @Nullable final Integer maxRowsInMemory,
      @Nullable final Long maxBytesInMemory,
      @Deprecated @Nullable final Long maxTotalRows,
      @Nullable final SplitHintSpec splitHintSpec,
      @Nullable final PartitionsSpec partitionsSpec,
      @Nullable final IndexSpec indexSpec,
      @Nullable final IndexSpec indexSpecForIntermediatePersists,
      @Nullable final Integer maxPendingPersists,
      @Nullable final Long pushTimeout,
      @Nullable final SegmentWriteOutMediumFactory segmentWriteOutMediumFactory,
      @Nullable final Integer maxNumConcurrentSubTasks,
      @Nullable final Integer maxRetry,
      @Nullable final Long taskStatusCheckPeriodMs,
      @Nullable final Duration chatHandlerTimeout,
      @Nullable final Integer chatHandlerNumRetries,
      @Nullable final Integer maxNumSegmentsToMerge,
      @Nullable final Integer totalNumMergeTasks,
      @Nullable final Integer maxColumnsToMerge
  )
  {
    this(
        new Builder<>()
            .appendableIndexSpec(appendableIndexSpec)
            .maxRowsInMemory(maxRowsInMemory)
            .maxBytesInMemory(maxBytesInMemory)
            .splitHintSpec(splitHintSpec)
            .partitionsSpec(partitionsSpec)
            .indexSpec(indexSpec)
            .indexSpecForIntermediatePersists(indexSpecForIntermediatePersists)
            .maxPendingPersists(maxPendingPersists)
            .pushTimeout(pushTimeout)
            .segmentWriteOutMediumFactory(segmentWriteOutMediumFactory)
            .maxNumConcurrentSubTasks(maxNumConcurrentSubTasks)
            .maxRetry(maxRetry)
            .taskStatusCheckPeriodMs(taskStatusCheckPeriodMs)
            .chatHandlerTimeout(chatHandlerTimeout)
            .chatHandlerNumRetries(chatHandlerNumRetries)
            .maxNumSegmentsToMerge(maxNumSegmentsToMerge)
            .totalNumMergeTasks(totalNumMergeTasks)
            .maxColumnsToMerge(maxColumnsToMerge)
            .legacyRowLimits(maxRowsPerSegment, maxTotalRows)
    );
  }

  protected ClientCompactionTaskQueryTuningConfig(final Builder<?> builder)
  {
    this.appendableIndexSpec = builder.appendableIndexSpec;
    this.maxRowsInMemory = builder.maxRowsInMemory;
    this.maxBytesInMemory = builder.maxBytesInMemory;
    this.splitHintSpec = builder.splitHintSpec;
    this.partitionsSpec = builder.partitionsSpec;
    this.indexSpec = builder.indexSpec;
    this.indexSpecForIntermediatePersists = builder.indexSpecForIntermediatePersists;
    this.maxPendingPersists = builder.maxPendingPersists;
    this.pushTimeout = builder.pushTimeout;
    this.segmentWriteOutMediumFactory = builder.segmentWriteOutMediumFactory;
    this.maxNumConcurrentSubTasks = builder.maxNumConcurrentSubTasks;
    this.maxRetry = builder.maxRetry;
    this.taskStatusCheckPeriodMs = builder.taskStatusCheckPeriodMs;
    this.chatHandlerTimeout = builder.chatHandlerTimeout;
    this.chatHandlerNumRetries = builder.chatHandlerNumRetries;
    this.maxNumSegmentsToMerge = builder.maxNumSegmentsToMerge;
    this.totalNumMergeTasks = builder.totalNumMergeTasks;
    this.maxColumnsToMerge = builder.maxColumnsToMerge;
    this.maxRowsPerSegment = builder.legacyMaxRowsPerSegment;
    this.maxTotalRows = builder.legacyMaxTotalRows;
  }

  @JsonProperty
  public String getType()
  {
    return "index_parallel";
  }

  @Deprecated
  @JsonProperty
  @Nullable
  public Integer getMaxRowsPerSegment()
  {
    return maxRowsPerSegment;
  }

  @JsonProperty
  @Nullable
  public Integer getMaxRowsInMemory()
  {
    return maxRowsInMemory;
  }

  @JsonProperty
  @Nullable
  public Long getMaxBytesInMemory()
  {
    return maxBytesInMemory;
  }

  @Deprecated
  @JsonProperty
  @Nullable
  public Long getMaxTotalRows()
  {
    return maxTotalRows;
  }

  @JsonProperty
  @Nullable
  public SplitHintSpec getSplitHintSpec()
  {
    return splitHintSpec;
  }

  @JsonProperty
  @Nullable
  public PartitionsSpec getPartitionsSpec()
  {
    return partitionsSpec;
  }

  @JsonProperty
  @Nullable
  public IndexSpec getIndexSpec()
  {
    return indexSpec;
  }

  @JsonProperty
  @Nullable
  public IndexSpec getIndexSpecForIntermediatePersists()
  {
    return indexSpecForIntermediatePersists;
  }

  @JsonProperty
  @Nullable
  public Integer getMaxPendingPersists()
  {
    return maxPendingPersists;
  }

  @JsonProperty
  public boolean isForceGuaranteedRollup()
  {
    // Should be always true for non-dynamic partitionsSpec for now.
    return partitionsSpec != null && !(partitionsSpec instanceof DynamicPartitionsSpec);
  }

  @JsonProperty
  @Nullable
  public Long getPushTimeout()
  {
    return pushTimeout;
  }

  @JsonProperty
  @Nullable
  public SegmentWriteOutMediumFactory getSegmentWriteOutMediumFactory()
  {
    return segmentWriteOutMediumFactory;
  }

  @JsonProperty
  @Nullable
  public Integer getMaxNumConcurrentSubTasks()
  {
    return maxNumConcurrentSubTasks;
  }

  @JsonProperty
  @Nullable
  public Integer getMaxRetry()
  {
    return maxRetry;
  }

  @JsonProperty
  @Nullable
  public Long getTaskStatusCheckPeriodMs()
  {
    return taskStatusCheckPeriodMs;
  }

  @JsonProperty
  @Nullable
  public Duration getChatHandlerTimeout()
  {
    return chatHandlerTimeout;
  }

  @JsonProperty
  @Nullable
  public Integer getChatHandlerNumRetries()
  {
    return chatHandlerNumRetries;
  }

  @JsonProperty
  @Nullable
  public Integer getMaxNumSegmentsToMerge()
  {
    return maxNumSegmentsToMerge;
  }

  @JsonProperty
  @Nullable
  public Integer getTotalNumMergeTasks()
  {
    return totalNumMergeTasks;
  }

  @JsonProperty
  @Nullable
  public Integer getMaxColumnsToMerge()
  {
    return maxColumnsToMerge;
  }

  @JsonProperty
  @Nullable
  public AppendableIndexSpec getAppendableIndexSpec()
  {
    return appendableIndexSpec;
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
    ClientCompactionTaskQueryTuningConfig that = (ClientCompactionTaskQueryTuningConfig) o;
    return Objects.equals(maxRowsPerSegment, that.maxRowsPerSegment) &&
           Objects.equals(maxRowsInMemory, that.maxRowsInMemory) &&
           Objects.equals(maxBytesInMemory, that.maxBytesInMemory) &&
           Objects.equals(maxTotalRows, that.maxTotalRows) &&
           Objects.equals(splitHintSpec, that.splitHintSpec) &&
           Objects.equals(partitionsSpec, that.partitionsSpec) &&
           Objects.equals(indexSpec, that.indexSpec) &&
           Objects.equals(indexSpecForIntermediatePersists, that.indexSpecForIntermediatePersists) &&
           Objects.equals(maxPendingPersists, that.maxPendingPersists) &&
           Objects.equals(pushTimeout, that.pushTimeout) &&
           Objects.equals(segmentWriteOutMediumFactory, that.segmentWriteOutMediumFactory) &&
           Objects.equals(maxNumConcurrentSubTasks, that.maxNumConcurrentSubTasks) &&
           Objects.equals(maxRetry, that.maxRetry) &&
           Objects.equals(taskStatusCheckPeriodMs, that.taskStatusCheckPeriodMs) &&
           Objects.equals(chatHandlerTimeout, that.chatHandlerTimeout) &&
           Objects.equals(chatHandlerNumRetries, that.chatHandlerNumRetries) &&
           Objects.equals(maxNumSegmentsToMerge, that.maxNumSegmentsToMerge) &&
           Objects.equals(totalNumMergeTasks, that.totalNumMergeTasks) &&
           Objects.equals(maxColumnsToMerge, that.maxColumnsToMerge) &&
           Objects.equals(appendableIndexSpec, that.appendableIndexSpec);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(
        maxRowsPerSegment,
        maxRowsInMemory,
        maxBytesInMemory,
        maxTotalRows,
        splitHintSpec,
        partitionsSpec,
        indexSpec,
        indexSpecForIntermediatePersists,
        maxPendingPersists,
        pushTimeout,
        segmentWriteOutMediumFactory,
        maxNumConcurrentSubTasks,
        maxRetry,
        taskStatusCheckPeriodMs,
        chatHandlerTimeout,
        chatHandlerNumRetries,
        maxNumSegmentsToMerge,
        totalNumMergeTasks,
        maxColumnsToMerge,
        appendableIndexSpec
    );
  }

  @Override
  public String toString()
  {
    return "ClientCompactionTaskQueryTuningConfig{" +
           "maxRowsPerSegment=" + maxRowsPerSegment +
           ", maxRowsInMemory=" + maxRowsInMemory +
           ", maxBytesInMemory=" + maxBytesInMemory +
           ", maxTotalRows=" + maxTotalRows +
           ", splitHintSpec=" + splitHintSpec +
           ", partitionsSpec=" + partitionsSpec +
           ", indexSpec=" + indexSpec +
           ", indexSpecForIntermediatePersists=" + indexSpecForIntermediatePersists +
           ", maxPendingPersists=" + maxPendingPersists +
           ", pushTimeout=" + pushTimeout +
           ", segmentWriteOutMediumFactory=" + segmentWriteOutMediumFactory +
           ", maxNumConcurrentSubTasks=" + maxNumConcurrentSubTasks +
           ", maxRetry=" + maxRetry +
           ", taskStatusCheckPeriodMs=" + taskStatusCheckPeriodMs +
           ", chatHandlerTimeout=" + chatHandlerTimeout +
           ", chatHandlerNumRetries=" + chatHandlerNumRetries +
           ", maxNumSegmentsToMerge=" + maxNumSegmentsToMerge +
           ", totalNumMergeTasks=" + totalNumMergeTasks +
           ", maxColumnsToMerge=" + maxColumnsToMerge +
           ", appendableIndexSpec=" + appendableIndexSpec +
           '}';
  }

  public static Builder<?> builder()
  {
    return new Builder<>();
  }

  public Builder<?> toBuilder()
  {
    return new Builder<>(this);
  }

  public static class Builder<B extends Builder<B>>
  {
    @JsonProperty("appendableIndexSpec")
    protected AppendableIndexSpec appendableIndexSpec;
    @JsonProperty("maxRowsInMemory")
    protected Integer maxRowsInMemory;
    @JsonProperty("maxBytesInMemory")
    protected Long maxBytesInMemory;
    @JsonProperty("splitHintSpec")
    protected SplitHintSpec splitHintSpec;
    @JsonProperty("partitionsSpec")
    protected PartitionsSpec partitionsSpec;
    @JsonProperty("indexSpec")
    protected IndexSpec indexSpec;
    @JsonProperty("indexSpecForIntermediatePersists")
    protected IndexSpec indexSpecForIntermediatePersists;
    @JsonProperty("maxPendingPersists")
    protected Integer maxPendingPersists;
    @JsonProperty("pushTimeout")
    protected Long pushTimeout;
    @JsonProperty("segmentWriteOutMediumFactory")
    protected SegmentWriteOutMediumFactory segmentWriteOutMediumFactory;
    @JsonProperty("maxNumConcurrentSubTasks")
    protected Integer maxNumConcurrentSubTasks;
    @JsonProperty("maxRetry")
    protected Integer maxRetry;
    @JsonProperty("taskStatusCheckPeriodMs")
    protected Long taskStatusCheckPeriodMs;
    @JsonProperty("chatHandlerTimeout")
    protected Duration chatHandlerTimeout;
    @JsonProperty("chatHandlerNumRetries")
    protected Integer chatHandlerNumRetries;
    @JsonProperty("maxNumSegmentsToMerge")
    protected Integer maxNumSegmentsToMerge;
    @JsonProperty("totalNumMergeTasks")
    protected Integer totalNumMergeTasks;
    @JsonProperty("maxColumnsToMerge")
    protected Integer maxColumnsToMerge;
    protected Integer legacyMaxRowsPerSegment;
    protected Long legacyMaxTotalRows;

    public Builder()
    {
    }

    protected Builder(final ClientCompactionTaskQueryTuningConfig config)
    {
      appendableIndexSpec = config.appendableIndexSpec;
      maxRowsInMemory = config.maxRowsInMemory;
      maxBytesInMemory = config.maxBytesInMemory;
      splitHintSpec = config.splitHintSpec;
      partitionsSpec = config.partitionsSpec;
      indexSpec = config.indexSpec;
      indexSpecForIntermediatePersists = config.indexSpecForIntermediatePersists;
      maxPendingPersists = config.maxPendingPersists;
      pushTimeout = config.pushTimeout;
      segmentWriteOutMediumFactory = config.segmentWriteOutMediumFactory;
      maxNumConcurrentSubTasks = config.maxNumConcurrentSubTasks;
      maxRetry = config.maxRetry;
      taskStatusCheckPeriodMs = config.taskStatusCheckPeriodMs;
      chatHandlerTimeout = config.chatHandlerTimeout;
      chatHandlerNumRetries = config.chatHandlerNumRetries;
      maxNumSegmentsToMerge = config.maxNumSegmentsToMerge;
      totalNumMergeTasks = config.totalNumMergeTasks;
      maxColumnsToMerge = config.maxColumnsToMerge;
      legacyMaxRowsPerSegment = config.maxRowsPerSegment;
      legacyMaxTotalRows = config.maxTotalRows;
    }

    @SuppressWarnings("unchecked")
    protected B self()
    {
      return (B) this;
    }

    protected B legacyRowLimits(@Nullable final Integer rows, @Nullable final Long total)
    {
      legacyMaxRowsPerSegment = rows;
      legacyMaxTotalRows = total;
      return self();
    }

    public B appendableIndexSpec(@Nullable final AppendableIndexSpec value)
    {
      appendableIndexSpec = value;
      return self();
    }

    public B maxRowsInMemory(@Nullable final Integer value)
    {
      maxRowsInMemory = value;
      return self();
    }

    public B maxBytesInMemory(@Nullable final Long value)
    {
      maxBytesInMemory = value;
      return self();
    }

    public B splitHintSpec(@Nullable final SplitHintSpec value)
    {
      splitHintSpec = value;
      return self();
    }

    public B partitionsSpec(@Nullable final PartitionsSpec value)
    {
      partitionsSpec = value;
      return self();
    }

    public B indexSpec(@Nullable final IndexSpec value)
    {
      indexSpec = value;
      return self();
    }

    public B indexSpecForIntermediatePersists(@Nullable final IndexSpec value)
    {
      indexSpecForIntermediatePersists = value;
      return self();
    }

    public B maxPendingPersists(@Nullable final Integer value)
    {
      maxPendingPersists = value;
      return self();
    }

    public B pushTimeout(@Nullable final Long value)
    {
      pushTimeout = value;
      return self();
    }

    public B segmentWriteOutMediumFactory(@Nullable final SegmentWriteOutMediumFactory value)
    {
      segmentWriteOutMediumFactory = value;
      return self();
    }

    public B maxNumConcurrentSubTasks(@Nullable final Integer value)
    {
      maxNumConcurrentSubTasks = value;
      return self();
    }

    public B maxRetry(@Nullable final Integer value)
    {
      maxRetry = value;
      return self();
    }

    public B taskStatusCheckPeriodMs(@Nullable final Long value)
    {
      taskStatusCheckPeriodMs = value;
      return self();
    }

    public B chatHandlerTimeout(@Nullable final Duration value)
    {
      chatHandlerTimeout = value;
      return self();
    }

    public B chatHandlerNumRetries(@Nullable final Integer value)
    {
      chatHandlerNumRetries = value;
      return self();
    }

    public B maxNumSegmentsToMerge(@Nullable final Integer value)
    {
      maxNumSegmentsToMerge = value;
      return self();
    }

    public B totalNumMergeTasks(@Nullable final Integer value)
    {
      totalNumMergeTasks = value;
      return self();
    }

    public B maxColumnsToMerge(@Nullable final Integer value)
    {
      maxColumnsToMerge = value;
      return self();
    }

    public ClientCompactionTaskQueryTuningConfig build()
    {
      return new ClientCompactionTaskQueryTuningConfig(this);
    }
  }

  @JsonPOJOBuilder(withPrefix = "")
  static class JsonBuilder extends Builder<JsonBuilder>
  {
    @JsonProperty("maxRowsPerSegment")
    private void readMaxRowsPerSegment(@Nullable final Integer value)
    {
      legacyMaxRowsPerSegment = value;
    }

    @JsonProperty("maxTotalRows")
    private void readMaxTotalRows(@Nullable final Long value)
    {
      legacyMaxTotalRows = value;
    }

  }
}
