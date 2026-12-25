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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.server.coordinator.UserCompactionTaskQueryTuningConfig;
import org.apache.druid.testing.junit.LoggerCaptureExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;

public class CompactionTuningConfigBuilderTest
{
  @RegisterExtension
  public final LoggerCaptureExtension logger = new LoggerCaptureExtension(ClientCompactionTaskQueryTuningConfig.class);

  @Test
  public void testRepeatedLegacyConfigReadsDoNotRepeatWarning() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    final String json = "{\"maxRowsPerSegment\":100,\"maxTotalRows\":1000}";
    mapper.readValue(json, ClientCompactionTaskQueryTuningConfig.class);
    logger.clearLogEvents();
    mapper.readValue(json, ClientCompactionTaskQueryTuningConfig.class);
    mapper.readValue(json, ClientCompactionTaskQueryTuningConfig.class);
    Assertions.assertTrue(logger.getLogEvents().isEmpty());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testCopyPreservesSettingsAndConcreteType(final boolean userConfig) throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    final Class<? extends ClientCompactionTaskQueryTuningConfig> configClass = userConfig
        ? UserCompactionTaskQueryTuningConfig.class : ClientCompactionTaskQueryTuningConfig.class;
    final ClientCompactionTaskQueryTuningConfig original = mapper.readValue(
        "{\"maxRowsInMemory\":12345,\"maxBytesInMemory\":54321,"
        + "\"partitionsSpec\":{\"type\":\"dynamic\",\"maxRowsPerSegment\":100,\"maxTotalRows\":1000},"
        + "\"maxPendingPersists\":2,\"pushTimeout\":200,\"maxNumConcurrentSubTasks\":3,"
        + "\"maxRetry\":4,\"taskStatusCheckPeriodMs\":700,\"chatHandlerTimeout\":\"PT3S\","
        + "\"chatHandlerNumRetries\":5,\"maxNumSegmentsToMerge\":6,\"totalNumMergeTasks\":7,\"maxColumnsToMerge\":8}",
        configClass
    );
    final ClientCompactionTaskQueryTuningConfig copy = original.toBuilder().build();
    Assertions.assertEquals(original.getClass(), copy.getClass());
    Assertions.assertEquals(original, copy);
    Assertions.assertEquals(mapper.valueToTree(original), mapper.valueToTree(copy));

    final ClientCompactionTaskQueryTuningConfig updated = original.toBuilder().maxRowsInMemory(456).build();
    Assertions.assertEquals(original.getClass(), updated.getClass());
    Assertions.assertEquals(456, updated.getMaxRowsInMemory());
    Assertions.assertEquals(12345, original.getMaxRowsInMemory());
    Assertions.assertEquals(original, updated.toBuilder().maxRowsInMemory(12345).build());
  }
}
