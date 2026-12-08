/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.agentscope.harness.agent.filesystem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.harness.agent.filesystem.model.FileInfo;
import io.agentscope.harness.agent.filesystem.remote.RemoteFilesystem;
import io.agentscope.harness.agent.filesystem.remote.store.BaseStore;
import io.agentscope.harness.agent.filesystem.remote.store.InMemoryStore;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Covers the two key shapes a store may hold and the scan count each one implies. */
class RemoteFilesystemKeyShapeTest {

    private static final RuntimeContext CTX = RuntimeContext.empty();

    @Test
    void aStoreThatNormalizesKeysNeedsOneScanPerListing() {
        BaseStore store = spy(new NormalizingStore());
        RemoteFilesystem fs = new RemoteFilesystem(store, List.of("shared"));
        fs.write(CTX, "/memory/a.md", "x");

        List<FileInfo> entries = fs.ls(CTX, "/memory").entries();

        // The path is reported in the shape the store holds it.
        assertEquals(List.of("memory/a.md"), entries.stream().map(FileInfo::path).toList());
        // Both stored shapes name the same item here, so the second prefix is never asked for.
        verify(store, times(1)).listKeys(anyList(), anyString(), anyInt(), anyInt());
    }

    @Test
    void aStoreThatKeepsKeyShapeScansBoth() {
        BaseStore store = spy(new InMemoryStore());
        RemoteFilesystem fs = new RemoteFilesystem(store, List.of("shared"));
        fs.write(CTX, "/memory/a.md", "x");

        assertEquals(1, fs.ls(CTX, "/memory").entries().size());
        verify(store, times(2)).listKeys(anyList(), anyString(), anyInt(), anyInt());
    }
}
