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

package org.apache.druid.indexing.common.task.batch.parallel;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonPOJOBuilder;
import com.google.common.base.Preconditions;
import org.apache.druid.data.input.SplitHintSpec;
import org.apache.druid.indexer.partitions.DimensionRangePartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.indexing.common.task.IndexTask.IndexTuningConfig;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.incremental.AppendableIndexSpec;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.joda.time.Duration;
import org.joda.time.Period;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Objects;

@JsonDeserialize(builder = ParallelIndexTuningConfig.Builder.class)
public class ParallelIndexTuningConfig extends IndexTuningConfig
{
  private static final int DEFAULT_MAX_NUM_CONCURRENT_SUB_TASKS = 1;
  private static final int DEFAULT_MAX_RETRY = 3;
  private static final long DEFAULT_TASK_STATUS_CHECK_PERIOD_MS = 1000;

  private static final Duration DEFAULT_CHAT_HANDLER_TIMEOUT = new Period("PT10S").toStandardDuration();
  private static final int DEFAULT_CHAT_HANDLER_NUM_RETRIES = 5;
  private static final int DEFAULT_MAX_NUM_SEGMENTS_TO_MERGE = 100;
  private static final int DEFAULT_TOTAL_NUM_MERGE_TASKS = 10;
  private static final int DEFAULT_MAX_ALLOWED_LOCK_COUNT = -1;

  private final SplitHintSpec splitHintSpec;

  private final int maxNumConcurrentSubTasks;
  private final int maxRetry;
  private final long taskStatusCheckPeriodMs;

  private final Duration chatHandlerTimeout;
  private final int chatHandlerNumRetries;

  /**
   * Max number of segments to merge at the same time.
   * Used only by {@link PartialGenericSegmentMergeTask}.
   * This configuration was temporarily added to avoid using too much memory while merging segments,
   * and will be removed once {@link org.apache.druid.segment.IndexMerger} is improved to not use much memory.
   */
  private final int maxNumSegmentsToMerge;

  /**
   * Total number of tasks for partial segment merge (that is, number of {@link PartialGenericSegmentMergeTask}s).
   * Used only when this task runs with shuffle.
   */
  private final int totalNumMergeTasks;

  private final int maxAllowedLockCount;

  public static ParallelIndexTuningConfig defaultConfig()
  {
    return builder().build();
  }

  public ParallelIndexTuningConfig(
      @Deprecated @Nullable final Integer targetPartitionSize,
      @Deprecated @Nullable final Integer maxRowsPerSegment,
      @Nullable final AppendableIndexSpec appendableIndexSpec,
      @Nullable final Integer maxRowsInMemory,
      @Nullable final Long maxBytesInMemory,
      @Nullable final Boolean skipBytesInMemoryOverheadCheck,
      @Deprecated @Nullable final Long maxTotalRows,
      @Deprecated @Nullable final Integer numShards,
      @Nullable final SplitHintSpec splitHintSpec,
      @Nullable final PartitionsSpec partitionsSpec,
      @Nullable final IndexSpec indexSpec,
      @Nullable final IndexSpec indexSpecForIntermediatePersists,
      @Nullable final Integer maxPendingPersists,
      @Nullable final Boolean forceGuaranteedRollup,
      @Nullable final Boolean reportParseExceptions,
      @Nullable final Long pushTimeout,
      @Nullable final SegmentWriteOutMediumFactory segmentWriteOutMediumFactory,
      @Deprecated @Nullable final Integer maxNumSubTasks,
      @Nullable final Integer maxNumConcurrentSubTasks,
      @Nullable final Integer maxRetry,
      @Nullable final Long taskStatusCheckPeriodMs,
      @Nullable final Duration chatHandlerTimeout,
      @Nullable final Integer chatHandlerNumRetries,
      @Nullable final Integer maxNumSegmentsToMerge,
      @Nullable final Integer totalNumMergeTasks,
      @Nullable final Boolean logParseExceptions,
      @Nullable final Integer maxParseExceptions,
      @Nullable final Integer maxSavedParseExceptions,
      @Nullable final Integer maxColumnsToMerge,
      @Nullable final Long awaitSegmentAvailabilityTimeoutMillis,
      @Nullable final Integer maxAllowedLockCount,
      @Nullable final Integer numPersistThreads
  )
  {
    this(
        new Builder<>()
            .appendableIndexSpec(appendableIndexSpec)
            .maxRowsInMemory(maxRowsInMemory)
            .maxBytesInMemory(maxBytesInMemory)
            .skipBytesInMemoryOverheadCheck(skipBytesInMemoryOverheadCheck)
            .splitHintSpec(splitHintSpec)
            .partitionsSpec(
                getPartitionsSpec(
                    Boolean.TRUE.equals(forceGuaranteedRollup),
                    partitionsSpec,
                    maxRowsPerSegment == null ? targetPartitionSize : maxRowsPerSegment,
                    maxTotalRows,
                    numShards,
                    null
                )
            )
            .indexSpec(indexSpec)
            .indexSpecForIntermediatePersists(indexSpecForIntermediatePersists)
            .maxPendingPersists(maxPendingPersists)
            .forceGuaranteedRollup(forceGuaranteedRollup)
            .reportParseExceptions(reportParseExceptions)
            .pushTimeout(pushTimeout)
            .segmentWriteOutMediumFactory(segmentWriteOutMediumFactory)
            .maxNumConcurrentSubTasks(maxNumConcurrentSubTasks == null ? maxNumSubTasks : maxNumConcurrentSubTasks)
            .maxRetry(maxRetry)
            .taskStatusCheckPeriodMs(taskStatusCheckPeriodMs)
            .chatHandlerTimeout(chatHandlerTimeout)
            .chatHandlerNumRetries(chatHandlerNumRetries)
            .maxNumSegmentsToMerge(maxNumSegmentsToMerge)
            .totalNumMergeTasks(totalNumMergeTasks)
            .logParseExceptions(logParseExceptions)
            .maxParseExceptions(maxParseExceptions)
            .maxSavedParseExceptions(maxSavedParseExceptions)
            .maxColumnsToMerge(maxColumnsToMerge)
            .awaitSegmentAvailabilityTimeoutMillis(awaitSegmentAvailabilityTimeoutMillis)
            .maxAllowedLockCount(maxAllowedLockCount)
            .numPersistThreads(numPersistThreads)
    );

    Preconditions.checkArgument(
        targetPartitionSize == null || maxRowsPerSegment == null,
        "Can't use targetPartitionSize and maxRowsPerSegment together"
    );
    if (maxNumSubTasks != null && maxNumConcurrentSubTasks != null) {
      throw new IAE("Can't use both maxNumSubTasks and maxNumConcurrentSubTasks. Use maxNumConcurrentSubTasks instead");
    }
  }

  protected ParallelIndexTuningConfig(final Builder<?> builder)
  {
    super(builder);

    if (builder.maxNumSubTasks != null && builder.maxNumConcurrentSubTasks != null) {
      throw new IAE("Can't use both maxNumSubTasks and maxNumConcurrentSubTasks. Use maxNumConcurrentSubTasks instead");
    }

    this.splitHintSpec = builder.splitHintSpec;

    if (builder.maxNumConcurrentSubTasks == null) {
      this.maxNumConcurrentSubTasks = builder.maxNumSubTasks == null ? DEFAULT_MAX_NUM_CONCURRENT_SUB_TASKS : builder.maxNumSubTasks;
    } else {
      this.maxNumConcurrentSubTasks = builder.maxNumConcurrentSubTasks;
    }
    this.maxRetry = builder.maxRetry == null ? DEFAULT_MAX_RETRY : builder.maxRetry;
    this.taskStatusCheckPeriodMs = builder.taskStatusCheckPeriodMs == null ?
                                   DEFAULT_TASK_STATUS_CHECK_PERIOD_MS :
                                   builder.taskStatusCheckPeriodMs;

    this.chatHandlerTimeout = builder.chatHandlerTimeout == null ? DEFAULT_CHAT_HANDLER_TIMEOUT : builder.chatHandlerTimeout;
    this.chatHandlerNumRetries = builder.chatHandlerNumRetries == null
                                 ? DEFAULT_CHAT_HANDLER_NUM_RETRIES
                                 : builder.chatHandlerNumRetries;

    this.maxNumSegmentsToMerge = builder.maxNumSegmentsToMerge == null
                                 ? DEFAULT_MAX_NUM_SEGMENTS_TO_MERGE
                                 : builder.maxNumSegmentsToMerge;

    this.totalNumMergeTasks = builder.totalNumMergeTasks == null
                            ? DEFAULT_TOTAL_NUM_MERGE_TASKS
                            : builder.totalNumMergeTasks;

    this.maxAllowedLockCount = builder.maxAllowedLockCount == null
                               ? DEFAULT_MAX_ALLOWED_LOCK_COUNT
                               : builder.maxAllowedLockCount;

    Preconditions.checkArgument(this.maxNumConcurrentSubTasks > 0, "maxNumConcurrentSubTasks must be positive");
    Preconditions.checkArgument(this.maxNumSegmentsToMerge > 0, "maxNumSegmentsToMerge must be positive");
    Preconditions.checkArgument(this.totalNumMergeTasks > 0, "totalNumMergeTasks must be positive");
    if (getPartitionsSpec() != null && getPartitionsSpec() instanceof DimensionRangePartitionsSpec) {
      List<String> partitionDimensions = ((DimensionRangePartitionsSpec) getPartitionsSpec()).getPartitionDimensions();
      if (partitionDimensions == null || partitionDimensions.isEmpty()) {
        throw new IAE("partitionDimensions must be specified");
      }
    }
  }

  @Nullable
  @JsonProperty
  public SplitHintSpec getSplitHintSpec()
  {
    return splitHintSpec;
  }

  @JsonProperty
  public int getMaxNumConcurrentSubTasks()
  {
    return maxNumConcurrentSubTasks;
  }

  @JsonProperty
  public int getMaxRetry()
  {
    return maxRetry;
  }

  @JsonProperty
  public long getTaskStatusCheckPeriodMs()
  {
    return taskStatusCheckPeriodMs;
  }

  @JsonProperty
  public Duration getChatHandlerTimeout()
  {
    return chatHandlerTimeout;
  }

  @JsonProperty
  public int getChatHandlerNumRetries()
  {
    return chatHandlerNumRetries;
  }

  @JsonProperty
  public int getMaxNumSegmentsToMerge()
  {
    return maxNumSegmentsToMerge;
  }

  @JsonProperty
  public int getTotalNumMergeTasks()
  {
    return totalNumMergeTasks;
  }

  @JsonProperty
  public int getMaxAllowedLockCount()
  {
    return maxAllowedLockCount;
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
    if (!super.equals(o)) {
      return false;
    }
    ParallelIndexTuningConfig that = (ParallelIndexTuningConfig) o;
    return maxNumConcurrentSubTasks == that.maxNumConcurrentSubTasks &&
           maxRetry == that.maxRetry &&
           taskStatusCheckPeriodMs == that.taskStatusCheckPeriodMs &&
           chatHandlerNumRetries == that.chatHandlerNumRetries &&
           maxNumSegmentsToMerge == that.maxNumSegmentsToMerge &&
           totalNumMergeTasks == that.totalNumMergeTasks &&
           maxAllowedLockCount == that.maxAllowedLockCount &&
           Objects.equals(splitHintSpec, that.splitHintSpec) &&
           Objects.equals(chatHandlerTimeout, that.chatHandlerTimeout);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(
        super.hashCode(),
        splitHintSpec,
        maxNumConcurrentSubTasks,
        maxRetry,
        taskStatusCheckPeriodMs,
        chatHandlerTimeout,
        chatHandlerNumRetries,
        maxNumSegmentsToMerge,
        totalNumMergeTasks,
        maxAllowedLockCount
    );
  }

  @Override
  public String toString()
  {
    return "ParallelIndexTuningConfig{" +
           "splitHintSpec=" + splitHintSpec +
           ", maxNumConcurrentSubTasks=" + maxNumConcurrentSubTasks +
           ", maxRetry=" + maxRetry +
           ", taskStatusCheckPeriodMs=" + taskStatusCheckPeriodMs +
           ", chatHandlerTimeout=" + chatHandlerTimeout +
           ", chatHandlerNumRetries=" + chatHandlerNumRetries +
           ", maxNumSegmentsToMerge=" + maxNumSegmentsToMerge +
           ", totalNumMergeTasks=" + totalNumMergeTasks +
           ", maxAllowedLockCount=" + maxAllowedLockCount +
           "} " + super.toString();
  }

  public static Builder<?> builder()
  {
    return new Builder<>();
  }

  @Override
  public Builder<?> toBuilder()
  {
    return new Builder<>(this);
  }

  @JsonPOJOBuilder(withPrefix = "")
  @JsonIgnoreProperties({"rowFlushBoundary", "partitionDimensions", "publishTimeout"})
  public static class Builder<B extends Builder<B>> extends IndexTuningConfig.Builder<B>
  {
    @JsonProperty("splitHintSpec")
    protected SplitHintSpec splitHintSpec;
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
    @JsonProperty("maxAllowedLockCount")
    protected Integer maxAllowedLockCount;
    @JsonProperty("maxNumSubTasks")
    private Integer maxNumSubTasks;

    public Builder()
    {
    }

    protected Builder(final IndexTuningConfig config)
    {
      super(config);
      if (config instanceof ParallelIndexTuningConfig parallelConfig) {
        splitHintSpec = parallelConfig.splitHintSpec;
        maxNumConcurrentSubTasks = parallelConfig.maxNumConcurrentSubTasks;
        maxRetry = parallelConfig.maxRetry;
        taskStatusCheckPeriodMs = parallelConfig.taskStatusCheckPeriodMs;
        chatHandlerTimeout = parallelConfig.chatHandlerTimeout;
        chatHandlerNumRetries = parallelConfig.chatHandlerNumRetries;
        maxNumSegmentsToMerge = parallelConfig.maxNumSegmentsToMerge;
        totalNumMergeTasks = parallelConfig.totalNumMergeTasks;
        maxAllowedLockCount = parallelConfig.maxAllowedLockCount;
      }
    }

    public B splitHintSpec(@Nullable final SplitHintSpec value)
    {
      splitHintSpec = value;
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

    public B maxAllowedLockCount(@Nullable final Integer value)
    {
      maxAllowedLockCount = value;
      return self();
    }

    @Override
    public ParallelIndexTuningConfig build()
    {
      return new ParallelIndexTuningConfig(this);
    }
  }
}
