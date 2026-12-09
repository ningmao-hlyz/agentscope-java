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
package io.agentscope.extensions.sandbox.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.agentscope.extensions.sandbox.kubernetes.client.internal.K8sHelper;
import io.agentscope.harness.agent.sandbox.SandboxContext;
import io.agentscope.harness.agent.sandbox.SandboxException.SandboxNotFoundException;
import io.agentscope.harness.agent.sandbox.SandboxException.SandboxRuntimeException;
import io.agentscope.harness.agent.sandbox.WorkspaceSpec;
import io.fabric8.kubernetes.client.ConfigBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class KubernetesClaimLifetimeTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final List<JsonNode> requests = new CopyOnWriteArrayList<>();
    private final List<JsonNode> deletes = new CopyOnWriteArrayList<>();
    private int createStatus = 422;
    private volatile String currentUid;
    private volatile int lookupStatus = 404;
    private HttpServer server;
    private KubernetesClient kube;

    @BeforeEach
    void startKubernetesApi() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    boolean post = "POST".equals(exchange.getRequestMethod());
                    if (post) {
                        requests.add(mapper.readTree(exchange.getRequestBody().readAllBytes()));
                    }
                    String method = exchange.getRequestMethod();
                    if ("DELETE".equals(method)) {
                        deletes.add(mapper.readTree(exchange.getRequestBody().readAllBytes()));
                    }
                    int code = post ? createStatus : "GET".equals(method) ? lookupStatus : 404;
                    JsonNode body =
                            mapper.createObjectNode()
                                    .put("apiVersion", "v1")
                                    .put("kind", "Status")
                                    .put("code", code);
                    if ("GET".equals(method) && currentUid != null) {
                        code = 200;
                        body =
                                mapper.createObjectNode()
                                        .put("apiVersion", "extensions.agents.x-k8s.io/v1alpha1")
                                        .put("kind", "SandboxClaim")
                                        .set(
                                                "metadata",
                                                mapper.createObjectNode()
                                                        .put("name", "claim")
                                                        .put("namespace", "test")
                                                        .put("uid", currentUid)
                                                        .put("resourceVersion", "42"));
                    }
                    byte[] response = body.toString().getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(code, response.length);
                    exchange.getResponseBody().write(response);
                    exchange.close();
                });
        server.start();
        kube =
                new KubernetesClientBuilder()
                        .withConfig(
                                new ConfigBuilder()
                                        .withMasterUrl(
                                                "http://127.0.0.1:" + server.getAddress().getPort())
                                        .withNamespace("test")
                                        .build())
                        .build();
    }

    @AfterEach
    void closeKubernetesApi() {
        kube.close();
        server.stop(0);
    }

    @Test
    void failedCreateDoesNotDeleteExistingClaim() {
        createStatus = 409;
        create(client(null), null);
        assertEquals(0, deletes.size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"created-uid", "replacement-uid"})
    void cleanupMatchesClaimUidAndLocksResourceVersion(String uid) {
        currentUid = uid;
        new K8sHelper(kube).deleteCreatedSandboxClaim("claim", "test", "created-uid");
        if ("created-uid".equals(uid)) {
            assertEquals(1, deletes.size());
            assertEquals(
                    "42", deletes.get(0).path("preconditions").path("resourceVersion").asText());
        } else {
            assertEquals(0, deletes.size());
        }
    }

    @Test
    void resumeRejectsAClaimWithTheSameNameAndDifferentUid() {
        currentUid = "replacement-uid";
        SandboxRuntimeException failure =
                assertThrows(
                        SandboxRuntimeException.class, () -> client(null).resume(savedState()));
        assertTrue(failure.getMessage().contains("identity changed"));
        assertTrue(deletes.isEmpty());
        assertTrue(requests.isEmpty());
    }

    @Test
    void resumeDistinguishesAConfirmedMissingClaimFromAnApiFailure() {
        assertThrows(SandboxNotFoundException.class, () -> client(null).resume(savedState()));

        lookupStatus = 403;
        SandboxRuntimeException failure =
                assertThrows(
                        SandboxRuntimeException.class, () -> client(null).resume(savedState()));
        assertFalse(failure instanceof SandboxNotFoundException);
        assertTrue(requests.isEmpty());
    }

    private static KubernetesSandboxState savedState() {
        KubernetesSandboxState state = new KubernetesSandboxState();
        state.setClaimName("claim");
        state.setNamespace("test");
        state.setClaimUid("created-uid");
        return state;
    }

    @Test
    void omitsLifecycleWhenNoLifetimeIsConfigured() {
        assertFalse(
                create(client(null), null).has("lifecycle"),
                "unset shutdownAfterSeconds must not write spec.lifecycle");
    }

    @Test
    void writesDeleteLifecycleForAConfiguredLifetime() {
        assertShutdownAfter(client(600L), null, 600);
    }

    @Test
    void callOptionsOverrideTheClientDefault() {
        KubernetesSandboxClient client = client(600L);
        KubernetesSandboxClientOptions override = new KubernetesSandboxClientOptions();
        override.setShutdownAfterSeconds(300L);

        assertShutdownAfter(client, override, 300);
    }

    @Test
    void clientDefaultAppliesWhenCallOptionsLeaveItUnset() {
        assertShutdownAfter(client(600L), new KubernetesSandboxClientOptions(), 600);
    }

    @Test
    void unsetSpecLifetimeInheritsCustomClientDefault() {
        SandboxContext context =
                new KubernetesFilesystemSpec()
                        .client(client(600L))
                        .warmPoolName("pool")
                        .shutdownAfterSeconds(null)
                        .toSandboxContext();

        assertShutdownAfter(
                (KubernetesSandboxClient) context.getClient(),
                (KubernetesSandboxClientOptions) context.getClientOptions(),
                600);
    }

    @Test
    void rejectsNonPositiveLifetime() {
        KubernetesSandboxClientOptions options = new KubernetesSandboxClientOptions();

        assertThrows(IllegalArgumentException.class, () -> options.setShutdownAfterSeconds(0L));
        assertThrows(IllegalArgumentException.class, () -> options.setShutdownAfterSeconds(-1L));
    }

    private void assertShutdownAfter(
            KubernetesSandboxClient client, KubernetesSandboxClientOptions options, long seconds) {
        Instant earliest = Instant.now().plusSeconds(seconds);
        JsonNode lifecycle = create(client, options).path("lifecycle");
        Instant latest = Instant.now().plusSeconds(seconds);
        assertEquals("Delete", lifecycle.path("shutdownPolicy").asText());
        String raw = lifecycle.path("shutdownTime").asText();
        assertFalse(raw.isBlank(), "shutdownTime must be present");
        Instant actual = Instant.parse(raw);
        assertFalse(actual.isBefore(earliest), "shutdownTime precedes creation + lifetime");
        assertFalse(actual.isAfter(latest), "shutdownTime exceeds creation + lifetime");
    }

    private KubernetesSandboxClient client(Long shutdownAfterSeconds) {
        SandboxContext context =
                new KubernetesFilesystemSpec()
                        .kubernetesClient(kube)
                        .namespace("test")
                        .warmPoolName("pool")
                        .shutdownAfterSeconds(shutdownAfterSeconds)
                        .toSandboxContext();
        return (KubernetesSandboxClient) context.getClient();
    }

    private JsonNode create(
            KubernetesSandboxClient client, KubernetesSandboxClientOptions options) {
        // The fixture rejects creation after capturing the request.
        assertThrows(
                SandboxRuntimeException.class,
                () -> client.create(new WorkspaceSpec(), null, options));
        assertEquals(1, requests.size());
        assertEquals("SandboxClaim", requests.get(0).path("kind").asText());
        return requests.get(0).path("spec");
    }
}
