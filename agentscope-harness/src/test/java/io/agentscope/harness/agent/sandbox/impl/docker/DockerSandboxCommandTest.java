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
package io.agentscope.harness.agent.sandbox.impl.docker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.harness.agent.sandbox.ExecResult;
import io.agentscope.harness.agent.sandbox.Sandbox;
import io.agentscope.harness.agent.sandbox.SandboxErrorCode;
import io.agentscope.harness.agent.sandbox.SandboxException;
import io.agentscope.harness.agent.sandbox.WorkspaceSpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.mockito.ArgumentCaptor;

class DockerSandboxCommandTest {

    @Test
    void execUsesStdinInsteadOfEmbeddingComplexShellProgramInHostArguments() throws Exception {
        String script =
                "mkdir -p \"$(dirname '/workspace/a b/result.txt')\" && "
                        + "printf '%s' \"nested 'quotes' and $HOME\" > '/workspace/a b/result.txt'";
        byte[] scriptBytes = script.getBytes(StandardCharsets.UTF_8);

        List<String> command =
                DockerSandbox.buildExecCommand("container-id", "/workspace", scriptBytes.length);
        ByteArrayOutputStream stdin = new ByteArrayOutputStream();
        DockerSandbox.writeShellProgram(stdin, scriptBytes);

        assertEquals(11, command.size());
        assertEquals("sh", command.get(6));
        assertEquals("-c", command.get(7));
        assertEquals("sh", command.get(9));
        assertEquals(Integer.toString(scriptBytes.length), command.get(10));
        assertFalse(command.contains(script));
        assertEquals(scriptBytes.length, stdin.size());
    }

    @Test
    void execHostArgumentsStayBoundedForLargeShellPrograms() throws Exception {
        String script = "printf 'x%.0s' $(seq 1 100000)\n#" + "x".repeat(100_000);
        byte[] scriptBytes = script.getBytes(StandardCharsets.UTF_8);

        List<String> command =
                DockerSandbox.buildExecCommand("container-id", "/workspace", scriptBytes.length);
        ByteArrayOutputStream stdin = new ByteArrayOutputStream();
        DockerSandbox.writeShellProgram(stdin, scriptBytes);

        assertEquals(11, command.size());
        int maxArgumentLength =
                command.stream().mapToInt(String::length).max().orElse(Integer.MAX_VALUE);
        assertTrue(maxArgumentLength < scriptBytes.length);
        assertEquals(scriptBytes.length, stdin.size());
    }

    @Test
    void execWrapperBuffersScriptBeforeExecution() {
        List<String> command = DockerSandbox.buildExecCommand("container-id", "/workspace", 0);
        String wrapper = command.get(8);

        assertTrue(wrapper.contains("cat > $tmp"));
        assertTrue(wrapper.contains("wc -c"));
        assertTrue(
                wrapper.indexOf("cat > $tmp") < wrapper.indexOf("sh $tmp"),
                "wrapper must buffer the script before executing it");
    }

    @Test
    void distinguishesMissingContainerFromAnUnreachableDaemon() throws Exception {
        var state = new DockerSandboxState();
        state.setWorkspaceSpec(new WorkspaceSpec());
        var sandbox = spy(new DockerSandbox(state));
        var daemonFailure =
                new SandboxException.SandboxRuntimeException(
                        SandboxErrorCode.WORKSPACE_START_ERROR,
                        "Cannot connect to the Docker daemon");
        var missing =
                new SandboxException.SandboxRuntimeException(
                        SandboxErrorCode.WORKSPACE_START_ERROR,
                        "Error response from daemon: No such container: old-id");
        doThrow(daemonFailure)
                .doThrow(missing)
                .doReturn("true\n")
                .when(sandbox)
                .runDockerCli(
                        10,
                        "docker",
                        "container",
                        "inspect",
                        "-f",
                        "{{.State.Running}}",
                        "--",
                        "old-id");

        assertSame(
                daemonFailure,
                assertThrows(
                        SandboxException.class, () -> sandbox.inspectContainerState("old-id")));
        assertEquals(DockerSandbox.ContainerState.MISSING, sandbox.inspectContainerState("old-id"));
        assertEquals(DockerSandbox.ContainerState.RUNNING, sandbox.inspectContainerState("old-id"));
    }

    @Test
    void replacementUsesSavedConfigurationAndRollsBackItsExactContainer() throws Exception {
        var client = new DockerSandboxClient();
        var original =
                client.create(
                        new WorkspaceSpec(),
                        null,
                        new DockerSandboxClientOptions()
                                .image("saved-image")
                                .workspaceRoot("/saved-root"));
        var state = (DockerSandboxState) original.getState();
        String oldId = "a".repeat(64);
        String replacementId = "b".repeat(64);
        state.setContainerId(oldId);
        state.setWorkspaceRootReady(true);

        var restored =
                (DockerSandbox)
                        client.resume(client.deserializeState(client.serializeState(state)));
        var sandbox = spy(restored);
        doReturn(DockerSandbox.ContainerState.MISSING).when(sandbox).inspectContainerState(oldId);
        doReturn(replacementId).when(sandbox).runDockerCli(eq(60), any(String[].class));
        doThrow(new IOException("workspace initialization failed"))
                .when(sandbox)
                .doSetupWorkspace();
        doNothing().when(sandbox).removeContainer(replacementId);

        assertThrows(SandboxException.WorkspaceStartException.class, sandbox::start);
        var command = ArgumentCaptor.forClass(String[].class);
        verify(sandbox).runDockerCli(eq(60), command.capture());
        assertTrue(List.of(command.getValue()).contains("saved-image"));
        assertEquals("run", command.getValue()[1]);
        assertEquals("/saved-root", ((DockerSandboxState) sandbox.getState()).getWorkspaceRoot());

        sandbox.cleanupAfterStartFailure();

        verify(sandbox).removeContainer(replacementId);
        verify(sandbox, never()).removeContainer(oldId);
        assertNull(((DockerSandboxState) sandbox.getState()).getContainerId());
    }

    @Test
    void rollsBackOnlyTheLabeledAllocationWhenDockerRunFails() throws Exception {
        var client = new DockerSandboxClient();
        var sandbox = spy((DockerSandbox) client.create(new WorkspaceSpec(), null, null));
        String id = "c".repeat(64);
        var bindFailure = new IOException("port already in use");
        doThrow(bindFailure).when(sandbox).runDockerCli(eq(60), any(String[].class));
        doReturn(id).when(sandbox).runDockerCli(eq(10), any(String[].class));
        doNothing().when(sandbox).removeContainer(id);

        assertEquals(bindFailure, assertThrows(IOException.class, sandbox::start));
        var command = ArgumentCaptor.forClass(String[].class);
        verify(sandbox).runDockerCli(eq(60), command.capture());
        var run = List.of(command.getValue());
        String label = run.get(run.indexOf("--label") + 1);
        verify(sandbox)
                .runDockerCli(
                        10,
                        "docker",
                        "container",
                        "ls",
                        "--all",
                        "--quiet",
                        "--no-trunc",
                        "--filter",
                        "label=" + label);
        sandbox.cleanupAfterStartFailure();
        sandbox.cleanupAfterStartFailure();

        verify(sandbox).removeContainer(id);
        assertNull(((DockerSandboxState) sandbox.getState()).getContainerId());
    }

    @Test
    void failedRunDoesNotReclaimAnExistingContainerWithTheSameName() throws Exception {
        var client = new DockerSandboxClient();
        var sandbox = spy((DockerSandbox) client.create(new WorkspaceSpec(), null, null));
        doThrow(new IOException("container name already in use"))
                .when(sandbox)
                .runDockerCli(eq(60), any(String[].class));
        doReturn("").when(sandbox).runDockerCli(eq(10), any(String[].class));

        assertThrows(IOException.class, sandbox::start);
        sandbox.cleanupAfterStartFailure();

        verify(sandbox, never()).removeContainer(any());
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "AGENTSCOPE_DOCKER_INTEGRATION", matches = "true")
    void realDockerExecPreservesComplexAndLargeShellPrograms() throws Exception {
        DockerSandboxClient client = new DockerSandboxClient();
        DockerSandboxClientOptions options =
                new DockerSandboxClientOptions().image("ubuntu:24.04").workspaceRoot("/workspace");
        try (Sandbox sandbox = client.create(new WorkspaceSpec(), null, options)) {
            sandbox.start();

            String complex =
                    "mkdir -p \"$(dirname '/workspace/a b/result.txt')\" && printf '%s' 'nested"
                            + " \"quotes\" and $HOME' > '/workspace/a b/result.txt' && cat"
                            + " '/workspace/a b/result.txt'";
            ExecResult complexResult = sandbox.exec(RuntimeContext.empty(), complex, 30);
            assertEquals("nested \"quotes\" and $HOME", complexResult.stdout());

            String large =
                    "#"
                            + "x".repeat(100_000)
                            + "\n"
                            + "printf '%s' 'large-script-ok' > /workspace/large.txt && cat"
                            + " /workspace/large.txt";
            ExecResult largeResult = sandbox.exec(RuntimeContext.empty(), large, 30);
            assertEquals("large-script-ok", largeResult.stdout());
        }
    }
}
