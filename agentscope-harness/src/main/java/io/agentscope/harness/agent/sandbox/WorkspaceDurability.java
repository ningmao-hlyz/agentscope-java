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
package io.agentscope.harness.agent.sandbox;

import io.agentscope.harness.agent.sandbox.snapshot.NoopSnapshotSpec;
import io.agentscope.harness.agent.sandbox.snapshot.SandboxSnapshotSpec;

/** Describes which workspace data survives destruction of the backing sandbox. */
public enum WorkspaceDurability {
    /** Destroying the backing sandbox discards the workspace. */
    INSTANCE_ONLY,
    /** A successful stop saves an archive usable by a replacement sandbox. */
    ARCHIVED,
    /** The workspace root lives on an independently managed persistent mount. */
    EXTERNAL_MOUNT;

    /** Requires a recoverable archive for any configured snapshot spec other than no-op. */
    public static WorkspaceDurability forSnapshot(SandboxSnapshotSpec snapshot) {
        return snapshot == null || snapshot instanceof NoopSnapshotSpec ? INSTANCE_ONLY : ARCHIVED;
    }
}
