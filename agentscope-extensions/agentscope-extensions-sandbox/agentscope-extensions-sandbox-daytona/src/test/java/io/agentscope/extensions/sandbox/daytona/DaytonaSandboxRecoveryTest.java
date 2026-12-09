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
package io.agentscope.extensions.sandbox.daytona;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.harness.agent.sandbox.SandboxException;
import io.agentscope.harness.agent.sandbox.WorkspaceSpec;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DaytonaSandboxRecoveryTest {

    @ParameterizedTest
    @CsvSource({
        "401,true,false",
        "429,true,false",
        "500,true,false",
        "0,true,false",
        "404,false,false",
        "404,true,true"
    })
    void recreatesOnlyAnOwnedSandboxAfterAConfirmed404(int status, boolean owned, boolean replace)
            throws Exception {
        List<String> operations = new ArrayList<>();
        DaytonaSandboxClientOptions options = new DaytonaSandboxClientOptions();
        options.setApiKey("fixture");
        options.setControlPlaneBaseUrl("http://fixture.invalid");
        options.setMaxRetries(1);
        options.setHttpClient(
                new OkHttpClient.Builder()
                        .addInterceptor(
                                chain -> {
                                    var request = chain.request();
                                    String path = request.url().encodedPath();
                                    operations.add(request.method() + " " + path);
                                    if (path.equals("/sandbox/original") && status == 0) {
                                        throw new IOException("connection failed");
                                    }
                                    int code = path.equals("/sandbox/original") ? status : 200;
                                    String body =
                                            switch (path) {
                                                case "/sandbox" -> "{\"id\":\"replacement\"}";
                                                case "/sandbox/replacement" ->
                                                        "{\"state\":\"started\"}";
                                                default -> "{\"exitCode\":0}";
                                            };
                                    return new Response.Builder()
                                            .request(request)
                                            .protocol(Protocol.HTTP_1_1)
                                            .code(code)
                                            .message("fixture")
                                            .body(ResponseBody.create(body, null))
                                            .build();
                                })
                        .build());
        DaytonaSandboxState state = new DaytonaSandboxState();
        state.setWorkspaceSpec(new WorkspaceSpec());
        state.setSandboxId("original");
        state.setSandboxOwned(owned);
        DaytonaSandbox sandbox = new DaytonaSandbox(state, new DaytonaHttp(options));

        if (replace) {
            sandbox.start();
            assertEquals("replacement", state.getSandboxId());
            assertTrue(sandbox.allocatedByThisStart());
        } else {
            var failure = assertThrows(Exception.class, sandbox::start);
            assertTrue(
                    (status == 0 ? IOException.class : SandboxException.class).isInstance(failure));
            assertEquals("original", state.getSandboxId());
            assertFalse(sandbox.allocatedByThisStart());
            assertEquals(List.of("GET /sandbox/original"), operations);
        }
    }
}
