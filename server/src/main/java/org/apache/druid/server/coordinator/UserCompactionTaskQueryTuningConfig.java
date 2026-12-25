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

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonPOJOBuilder;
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

@JsonDeserialize(builder = UserCompactionTaskQueryTuningConfig.JsonBuilder.class)
public class UserCompactionTaskQueryTuningConfig extends ClientCompactionTaskQueryTuningConfig
{
  public UserCompactionTaskQueryTuningConfig(
      @Nullable final Integer maxRowsInMemory,
      @Nullable final AppendableIndexSpec appendableIndexSpec,
      @Nullable final Long maxBytesInMemory,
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
        new Builder()
            .maxRowsInMemory(maxRowsInMemory)
            .appendableIndexSpec(appendableIndexSpec)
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
    );
  }

  protected UserCompactionTaskQueryTuningConfig(final Builder builder)
  {
    super(builder);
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

  /** Keeps legacy input at the JSON boundary until the enclosing config supplies its row limit. */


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

  @JsonPOJOBuilder(withPrefix = "")
  static class JsonBuilder extends Builder
  {
    private static final Logger log = new Logger(JsonBuilder.class);
    Long maxTotalRows;

    @JsonProperty("maxTotalRows")
    private void readMaxTotalRows(@Nullable final Long value)
    {
      maxTotalRows = value;
      if (value != null) {
        log.warn("Property[maxTotalRows] is deprecated. Use partitionsSpec.maxTotalRows instead.");
      }
    }

    @Override
    public UserCompactionTaskQueryTuningConfig build()
    {
      return build(null);
    }

    UserCompactionTaskQueryTuningConfig buildModern()
    {
      return super.build();
    }

    UserCompactionTaskQueryTuningConfig build(@Nullable final Integer maxRowsPerSegment)
    {
      if (partitionsSpec == null && (maxRowsPerSegment != null || maxTotalRows != null)) {
        partitionsSpec(new DynamicPartitionsSpec(maxRowsPerSegment, maxTotalRows));
      }
      return super.build();
    }
  }
}
