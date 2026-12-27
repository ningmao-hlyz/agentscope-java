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

package io.agentscope.durable.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableProtocol.Endpoint;
import io.agentscope.durable.DurableTypes.Lease;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.SessionSpec;
import io.agentscope.durable.DurableTypes.ThreadBinding;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.SessionBackend;
import io.agentscope.durable.SessionResources;
import io.agentscope.durable.SessionResources.Operation;
import io.agentscope.durable.TransactionalSessionBackend;
import io.agentscope.durable.store.ObjectStore;
import io.agentscope.durable.store.RecordObjectStore;
import io.agentscope.extensions.durable.jdbc.DurableBackendTest;
import io.agentscope.extensions.durable.webflux.DurableWebFlux;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Every storage recovery test also traverses the real versioned HTTP protocol. */
class HttpBackendContractTest extends DurableBackendTest {
    private final List<WebFluxTestServer> servers = new ArrayList<>();

    private final Lease snapshotLease =
            new Lease(
                    new ThreadKey(new SessionKey("test", "snapshot"), "main"),
                    "turn",
                    "owner",
                    1,
                    1);
    private final List<String> workspace = List.of("workspace");
    private final List<Boolean> scopedRequests = new ArrayList<>();

    @Override
    protected SessionBackend wrap(SessionBackend backend) {
        var server = new WebFluxTestServer();
        servers.add(server);
        server.add(new DurableWebFlux().backend("/backend", backend, (e, o, key) -> {}));
        return new HttpSessionBackend(server.uri("/backend"));
    }

    @Test
    void scopedSnapshotDoesNotReadUnavailableBodiesFromOtherNamespaces() {
        try (var records = openStore()) {
            var objects = mock(ObjectStore.class, delegatesTo(new RecordObjectStore(records)));
            var client = wrap(new TransactionalSessionBackend(records, objects));
            var thread = new ThreadKey(new SessionKey("test", "snapshot"), "main");
            client.create(
                    new SessionSpec(thread.session(), new ThreadBinding("test", "v1", "1"), null));
            client.submit(thread, "input", DurableJson.value("hello"));
            var lease = client.claim(thread, "owner", Duration.ofMinutes(1)).orElseThrow();
            client.resource(
                    lease,
                    new SessionResources.Request(
                            "note",
                            Operation.PUT,
                            workspace,
                            "note",
                            DurableJson.value(Map.of("text", "visible")),
                            0,
                            0,
                            0));
            client.resource(
                    lease,
                    new SessionResources.Request(
                            "large",
                            Operation.PUT,
                            List.of("workspace", "child"),
                            "note",
                            DurableJson.value(Map.of("text", "x".repeat(32 * 1024))),
                            0,
                            0,
                            0));
            doThrow(new DurableException(DurableException.Code.UNAVAILABLE, "object offline"))
                    .when(objects)
                    .read(any());

            var snapshot = client.resourceSnapshot(lease, null, workspace);
            assertEquals(1, snapshot.values().size());
            assertEquals("visible", snapshot.values().get(0).value().required("text").asText());
            client.resource(
                    lease,
                    new SessionResources.Request(
                            "delete", Operation.DELETE, workspace, "note", null, 0, 0, 0));
            assertEquals(snapshot, client.resourceSnapshot(lease, snapshot.version(), workspace));
            assertEquals(
                    DurableException.Code.UNAVAILABLE,
                    assertThrows(DurableException.class, () -> client.resourceSnapshot(lease, null))
                            .code());
        }
    }

    private HttpSessionBackend snapshotClient(
            boolean rejectsSelection,
            SessionResources.Version requested,
            SessionResources.Snapshot response) {
        var transport = mock(DurableHttp.class);
        when(transport.call(eq(Endpoint.BACKEND), eq("resourceSnapshot"), any()))
                .thenAnswer(
                        call -> {
                            Map<?, ?> payload = call.getArgument(2);
                            assertEquals(snapshotLease, payload.get("lease"));
                            assertTrue(payload.containsKey("version"));
                            assertEquals(requested, payload.get("version"));
                            boolean scoped = payload.containsKey("namespace");
                            scopedRequests.add(scoped);
                            if (scoped) {
                                assertEquals(workspace, payload.get("namespace"));
                                if (rejectsSelection)
                                    throw new DurableException(
                                            DurableException.Code.INVALID,
                                            "Value does not conform to Durable backendRequest");
                            }
                            return DurableJson.value(response);
                        });
        return new HttpSessionBackend(transport);
    }

    @ParameterizedTest
    @CsvSource({"false, true", "true, true", "false, false", "true, false"})
    void scopedClientFiltersFullResponsesFromServersIgnoringOrRejectingSelection(
            boolean rejectsSelection, boolean pinned) {
        var version = new SessionResources.Version("branch", 2);
        var requested = pinned ? version : null;
        var value = DurableJson.value(Map.of("text", "visible"));
        var visible = new SessionResources.Value(workspace, "note", value, 1);
        var other = new SessionResources.Value(List.of("workspace", "child"), "note", value, 2);
        var client =
                snapshotClient(
                        rejectsSelection,
                        requested,
                        new SessionResources.Snapshot(version, List.of(other, visible)));

        assertEquals(
                new SessionResources.Snapshot(version, List.of(visible)),
                client.resourceSnapshot(snapshotLease, requested, workspace));
        assertEquals(rejectsSelection ? List.of(true, false) : List.of(true), scopedRequests);
    }

    @ParameterizedTest
    @CsvSource({"false, other, 2", "false, branch, 3", "true, other, 2", "true, branch, 3"})
    void scopedClientRejectsWrongSnapshotVersion(
            boolean rejectsSelection, String branch, long position) {
        var requested = new SessionResources.Version("branch", 2);
        var response =
                new SessionResources.Snapshot(
                        new SessionResources.Version(branch, position), List.of());
        var client = snapshotClient(rejectsSelection, requested, response);

        var error =
                assertThrows(
                        DurableException.class,
                        () -> client.resourceSnapshot(snapshotLease, requested, workspace));
        assertEquals(DurableException.Code.UNAVAILABLE, error.code());
        assertEquals(rejectsSelection ? List.of(true, false) : List.of(true), scopedRequests);
    }

    @ParameterizedTest
    @CsvSource({"other, 2", "branch, 3"})
    void fullClientRejectsWrongSnapshotVersion(String branch, long position) {
        var requested = new SessionResources.Version("branch", 2);
        var response =
                new SessionResources.Snapshot(
                        new SessionResources.Version(branch, position), List.of());
        var client = snapshotClient(false, requested, response);

        var error =
                assertThrows(
                        DurableException.class,
                        () -> client.resourceSnapshot(snapshotLease, requested));
        assertEquals(DurableException.Code.UNAVAILABLE, error.code());
        assertEquals(List.of(false), scopedRequests);
    }

    @ParameterizedTest
    @CsvSource({
        "INVALID, Invalid resource request",
        "UNAVAILABLE, Value does not conform to Durable backendRequest"
    })
    void scopedClientPropagatesOtherErrorsWithoutFallback(
            DurableException.Code code, String message) {
        var transport = mock(DurableHttp.class);
        var error = new DurableException(code, message);
        when(transport.call(any(), any(), any())).thenThrow(error);
        var client = new HttpSessionBackend(transport);

        assertSame(
                error,
                assertThrows(
                        DurableException.class,
                        () -> client.resourceSnapshot(snapshotLease, null, workspace)));
        verify(transport).call(any(), any(), any());
    }

    @AfterEach
    void stopServers() {
        servers.forEach(WebFluxTestServer::close);
    }
}
