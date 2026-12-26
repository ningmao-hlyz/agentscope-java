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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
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
import org.junit.jupiter.params.provider.ValueSource;

/** Every storage recovery test also traverses the real versioned HTTP protocol. */
class HttpBackendContractTest extends DurableBackendTest {
    private final List<WebFluxTestServer> servers = new ArrayList<>();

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
            var workspace = List.of("workspace");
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void scopedClientFiltersFullResponsesFromServersIgnoringOrRejectingSelection(boolean rejects) {
        var workspace = List.of("workspace");
        var version = new SessionResources.Version("branch", 2);
        var value = DurableJson.value(Map.of("text", "visible"));
        var visible = new SessionResources.Value(workspace, "note", value, 1);
        var other = new SessionResources.Value(List.of("workspace", "child"), "note", value, 2);
        var requests = new ArrayList<Boolean>();
        var transport = mock(DurableHttp.class);
        var lease =
                new Lease(
                        new ThreadKey(new SessionKey("test", "snapshot"), "main"),
                        "turn",
                        "owner",
                        1,
                        1);
        when(transport.call(any(), any(), any()))
                .thenAnswer(
                        call -> {
                            Map<?, ?> payload = call.getArgument(2);
                            assertEquals(lease, payload.get("lease"));
                            assertEquals(version, payload.get("version"));
                            requests.add(payload.containsKey("namespace"));
                            if (rejects && payload.containsKey("namespace"))
                                throw new DurableException(
                                        DurableException.Code.INVALID,
                                        "Value does not conform to Durable backendRequest");
                            return DurableJson.value(
                                    new SessionResources.Snapshot(
                                            version, List.of(other, visible)));
                        });

        assertEquals(
                new SessionResources.Snapshot(version, List.of(visible)),
                new HttpSessionBackend(transport).resourceSnapshot(lease, version, workspace));
        assertEquals(rejects ? List.of(true, false) : List.of(true), requests);
    }

    @AfterEach
    void stopServers() {
        servers.forEach(WebFluxTestServer::close);
    }
}
