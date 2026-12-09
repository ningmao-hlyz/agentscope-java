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

import io.agentscope.harness.agent.sandbox.snapshot.SandboxSnapshotSpec;

/**
 * Factory for creating and resuming {@link Sandbox} instances.
 *
 * @param <O> the type of client options for this implementation
 */
public interface SandboxClient<O extends SandboxClientOptions> {

    /**
     * Creates a new sandbox with the given workspace spec and snapshot spec.
     *
     * <p>Returned in a pre-start state; call {@link Sandbox#start()} before use.
     */
    Sandbox create(WorkspaceSpec workspaceSpec, SandboxSnapshotSpec snapshotSpec, O options);

    /**
     * Resumes a sandbox from previously serialized {@link SandboxState}.
     */
    /**
     * Resumes the persisted sandbox. Throw {@link SandboxException.SandboxNotFoundException}
     * only when absence is confirmed and the manager can create a replacement.
     */
    Sandbox resume(SandboxState state);

    /**
     * Transfers provider-specific archive bookkeeping from a recovery checkpoint.
     * Implementations leave the replacement's resource identity unchanged.
     */
    default void carryOverRecoveryMetadata(SandboxState checkpoint, SandboxState replacement) {}

    void delete(Sandbox sandbox);

    /**
     * Describes the workspace durability a new sandbox can provide for this configuration.
     * This is a capability declaration, independent of whether the current archive is readable
     * or the backing resource is owned by this caller.
     */
    default WorkspaceDurability durability(
            WorkspaceSpec workspace, SandboxSnapshotSpec snapshot, O options) {
        return WorkspaceDurability.forSnapshot(snapshot);
    }

    /** Whether this backend supports retaining SDK-managed sandboxes between calls. */
    default boolean supportsRetention() {
        return false;
    }

    String serializeState(SandboxState state);

    SandboxState deserializeState(String json);

    default SandboxState deserializeState(String json, SandboxSnapshotSpec snapshotSpec) {
        return deserializeState(json);
    }
}
