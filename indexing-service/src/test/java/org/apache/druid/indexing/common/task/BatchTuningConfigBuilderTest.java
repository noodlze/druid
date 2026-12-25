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
import org.apache.druid.guice.IndexingServiceTuningConfigModule;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexTuningConfig;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.indexing.TuningConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;

public class BatchTuningConfigBuilderTest
{
  private final ObjectMapper mapper = new DefaultObjectMapper()
      .registerModules(new IndexingServiceTuningConfigModule().getJacksonModules());

  @ParameterizedTest
  @ValueSource(strings = {"index", "index_parallel", "compaction"})
  public void testCopyPreservesInheritedSettingsAndConcreteType(final String type) throws IOException
  {
    final IndexTask.IndexTuningConfig original = (IndexTask.IndexTuningConfig) mapper.readValue(
        "{\"type\":\"" + type + "\",\"maxRowsInMemory\":12345,\"maxBytesInMemory\":54321,"
        + "\"skipBytesInMemoryOverheadCheck\":true,"
        + "\"partitionsSpec\":{\"type\":\"dynamic\",\"maxRowsPerSegment\":100,\"maxTotalRows\":1000},"
        + "\"maxPendingPersists\":2,\"pushTimeout\":200,\"logParseExceptions\":true,"
        + "\"maxParseExceptions\":2,\"maxSavedParseExceptions\":1,\"maxColumnsToMerge\":8,\"numPersistThreads\":2,"
        + "\"maxNumConcurrentSubTasks\":3,\"maxRetry\":4,\"taskStatusCheckPeriodMs\":700,"
        + "\"chatHandlerTimeout\":\"PT3S\",\"chatHandlerNumRetries\":5,"
        + "\"maxNumSegmentsToMerge\":6,\"totalNumMergeTasks\":7,\"maxAllowedLockCount\":8}",
        TuningConfig.class
    );
    final IndexTask.IndexTuningConfig copy = original.toBuilder().build();
    Assertions.assertEquals(original.getClass(), copy.getClass());
    Assertions.assertEquals(original, copy);
    Assertions.assertEquals(mapper.valueToTree(original), mapper.valueToTree(copy));

    final IndexTask.IndexTuningConfig updated = original.toBuilder().maxRowsInMemory(456).build();
    Assertions.assertEquals(original.getClass(), updated.getClass());
    Assertions.assertEquals(456, updated.getMaxRowsInMemory());
    Assertions.assertEquals(12345, original.getMaxRowsInMemory());
    Assertions.assertEquals(original, updated.toBuilder().maxRowsInMemory(12345).build());
  }

  @ParameterizedTest
  @ValueSource(strings = {"index_parallel", "compaction"})
  public void testParentOnlyJsonAliasesRemainIgnored(final String type) throws IOException
  {
    final IndexTask.IndexTuningConfig config = (IndexTask.IndexTuningConfig) mapper.readValue(
        "{\"type\":\"" + type + "\",\"forceGuaranteedRollup\":true,"
        + "\"rowFlushBoundary\":12345,\"publishTimeout\":999,\"partitionDimensions\":[\"dim\"]}",
        TuningConfig.class
    );
    Assertions.assertNull(config.getPartitionsSpec());
    Assertions.assertEquals(TuningConfig.DEFAULT_MAX_ROWS_IN_MEMORY_BATCH, config.getMaxRowsInMemory());
    Assertions.assertEquals(0, config.getPushTimeout());
  }

  @ParameterizedTest
  @ValueSource(strings = {"index_parallel", "compaction"})
  public void testLockCountMatchesTheExistingTaskTypePolicy(final String type) throws IOException
  {
    final ParallelIndexTuningConfig config = (ParallelIndexTuningConfig) mapper.readValue(
        "{\"type\":\"" + type + "\",\"maxAllowedLockCount\":8}", TuningConfig.class
    );
    final int expected = "compaction".equals(type)
                         ? CompactionTask.CompactionTuningConfig.defaultConfig().getMaxAllowedLockCount() : 8;
    Assertions.assertEquals(expected, config.getMaxAllowedLockCount());
    Assertions.assertEquals(
        CompactionTask.CompactionTuningConfig.defaultConfig().getMaxAllowedLockCount(),
        CompactionTask.getTuningConfig(config).getMaxAllowedLockCount()
    );
  }
}
