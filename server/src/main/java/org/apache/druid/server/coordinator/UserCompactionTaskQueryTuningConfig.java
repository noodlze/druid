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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.druid.client.indexing.ClientCompactionTaskQueryTuningConfig;
import org.apache.druid.data.input.SplitHintSpec;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.incremental.AppendableIndexSpec;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.joda.time.Duration;

import javax.annotation.Nullable;
import java.util.concurrent.atomic.AtomicBoolean;

public class UserCompactionTaskQueryTuningConfig extends ClientCompactionTaskQueryTuningConfig
{
  private static final Logger log = new Logger(UserCompactionTaskQueryTuningConfig.class);
  private static final AtomicBoolean DEPRECATION_WARNING_EMITTED = new AtomicBoolean();

  /**
   * Legacy {@code maxTotalRows} read from JSON when it was used to derive the partitionsSpec. Not serialized and not
   * part of equality; it lets {@link InlineSchemaDataSourceCompactionConfig} combine it with its legacy
   * {@code maxRowsPerSegment}.
   */
  @Nullable
  private final Long legacyMaxTotalRows;

  protected UserCompactionTaskQueryTuningConfig(final Builder builder)
  {
    this(builder, null);
  }

  private UserCompactionTaskQueryTuningConfig(final Builder builder, @Nullable final Long legacyMaxTotalRows)
  {
    super(builder);
    this.legacyMaxTotalRows = legacyMaxTotalRows;
  }

  @JsonCreator
  private UserCompactionTaskQueryTuningConfig(
      @JsonProperty("maxRowsInMemory") @Nullable final Integer maxRowsInMemory,
      @JsonProperty("appendableIndexSpec") @Nullable final AppendableIndexSpec appendableIndexSpec,
      @JsonProperty("maxBytesInMemory") @Nullable final Long maxBytesInMemory,
      @JsonProperty("maxTotalRows") @Deprecated @Nullable final Long maxTotalRows,
      @JsonProperty("splitHintSpec") @Nullable final SplitHintSpec splitHintSpec,
      @JsonProperty("partitionsSpec") @Nullable final PartitionsSpec partitionsSpec,
      @JsonProperty("indexSpec") @Nullable final IndexSpec indexSpec,
      @JsonProperty("indexSpecForIntermediatePersists") @Nullable final IndexSpec indexSpecForIntermediatePersists,
      @JsonProperty("maxPendingPersists") @Nullable final Integer maxPendingPersists,
      @JsonProperty("pushTimeout") @Nullable final Long pushTimeout,
      @JsonProperty("segmentWriteOutMediumFactory") @Nullable final SegmentWriteOutMediumFactory segmentWriteOutMediumFactory,
      @JsonProperty("maxNumConcurrentSubTasks") @Nullable final Integer maxNumConcurrentSubTasks,
      @JsonProperty("maxRetry") @Nullable final Integer maxRetry,
      @JsonProperty("taskStatusCheckPeriodMs") @Nullable final Long taskStatusCheckPeriodMs,
      @JsonProperty("chatHandlerTimeout") @Nullable final Duration chatHandlerTimeout,
      @JsonProperty("chatHandlerNumRetries") @Nullable final Integer chatHandlerNumRetries,
      @JsonProperty("maxNumSegmentsToMerge") @Nullable final Integer maxNumSegmentsToMerge,
      @JsonProperty("totalNumMergeTasks") @Nullable final Integer totalNumMergeTasks,
      @JsonProperty("maxColumnsToMerge") @Nullable final Integer maxColumnsToMerge
  )
  {
    this(
        builder()
            .appendableIndexSpec(appendableIndexSpec)
            .maxRowsInMemory(maxRowsInMemory)
            .maxBytesInMemory(maxBytesInMemory)
            .splitHintSpec(splitHintSpec)
            .partitionsSpec(
                partitionsSpec == null && maxTotalRows != null
                ? new DynamicPartitionsSpec(null, maxTotalRows)
                : partitionsSpec
            )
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
            .maxColumnsToMerge(maxColumnsToMerge),
        partitionsSpec == null ? maxTotalRows : null
    );
    if (maxTotalRows != null && DEPRECATION_WARNING_EMITTED.compareAndSet(false, true)) {
      log.warn("Property[maxTotalRows] is deprecated. Use partitionsSpec.maxTotalRows instead.");
    }
  }

  @JsonIgnore
  @Nullable
  Long getLegacyMaxTotalRows()
  {
    return legacyMaxTotalRows;
  }

  @Override
  public Builder toBuilder()
  {
    return new Builder(this);
  }

  public static Builder builder()
  {
    return new Builder();
  }

  public static class Builder extends ClientCompactionTaskQueryTuningConfig.Builder<Builder>
  {
    public Builder()
    {
    }

    private Builder(final UserCompactionTaskQueryTuningConfig config)
    {
      super(config);
    }

    // Keep the existing builder method descriptors for already compiled Java callers.
    @Override
    public Builder appendableIndexSpec(@Nullable final AppendableIndexSpec value)
    {
      return super.appendableIndexSpec(value);
    }

    @Override
    public Builder maxRowsInMemory(@Nullable final Integer value)
    {
      return super.maxRowsInMemory(value);
    }

    @Override
    public Builder maxBytesInMemory(@Nullable final Long value)
    {
      return super.maxBytesInMemory(value);
    }

    @Override
    public Builder splitHintSpec(@Nullable final SplitHintSpec value)
    {
      return super.splitHintSpec(value);
    }

    @Override
    public Builder partitionsSpec(@Nullable final PartitionsSpec value)
    {
      return super.partitionsSpec(value);
    }

    @Override
    public Builder indexSpec(@Nullable final IndexSpec value)
    {
      return super.indexSpec(value);
    }

    @Override
    public Builder indexSpecForIntermediatePersists(@Nullable final IndexSpec value)
    {
      return super.indexSpecForIntermediatePersists(value);
    }

    @Override
    public Builder maxPendingPersists(@Nullable final Integer value)
    {
      return super.maxPendingPersists(value);
    }

    @Override
    public Builder pushTimeout(@Nullable final Long value)
    {
      return super.pushTimeout(value);
    }

    @Override
    public Builder segmentWriteOutMediumFactory(@Nullable final SegmentWriteOutMediumFactory value)
    {
      return super.segmentWriteOutMediumFactory(value);
    }

    @Override
    public Builder maxNumConcurrentSubTasks(@Nullable final Integer value)
    {
      return super.maxNumConcurrentSubTasks(value);
    }

    @Override
    public Builder maxRetry(@Nullable final Integer value)
    {
      return super.maxRetry(value);
    }

    @Override
    public Builder taskStatusCheckPeriodMs(@Nullable final Long value)
    {
      return super.taskStatusCheckPeriodMs(value);
    }

    @Override
    public Builder chatHandlerTimeout(@Nullable final Duration value)
    {
      return super.chatHandlerTimeout(value);
    }

    @Override
    public Builder chatHandlerNumRetries(@Nullable final Integer value)
    {
      return super.chatHandlerNumRetries(value);
    }

    @Override
    public Builder maxNumSegmentsToMerge(@Nullable final Integer value)
    {
      return super.maxNumSegmentsToMerge(value);
    }

    @Override
    public Builder totalNumMergeTasks(@Nullable final Integer value)
    {
      return super.totalNumMergeTasks(value);
    }

    @Override
    public Builder maxColumnsToMerge(@Nullable final Integer value)
    {
      return super.maxColumnsToMerge(value);
    }

    @Override
    public UserCompactionTaskQueryTuningConfig build()
    {
      return new UserCompactionTaskQueryTuningConfig(this);
    }
  }
}
