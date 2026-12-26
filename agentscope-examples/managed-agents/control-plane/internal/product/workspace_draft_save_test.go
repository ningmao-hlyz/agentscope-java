// Copyright 2024-2026 the original author or authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package product

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestWorkspaceDraftConditionalSaves(t *testing.T) {
	s := resourceTestServer(t)
	s.cfg.WorkspaceRoot = t.TempDir()
	const owner = "draft-owner"
	router := gin.New()
	router.Use(func(c *gin.Context) { c.Set("resourceOwner", owner) })
	s.registerWorkspaces(router)
	s.registerWorkspace(router)
	request := func(method, path string, body gin.H) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(mustJSON(body)))
		req.Header.Set("Content-Type", "application/json")
		resp := httptest.NewRecorder()
		router.ServeHTTP(resp, req)
		return resp
	}
	call := func(t *testing.T, method, path string, body gin.H, status int) map[string]any {
		t.Helper()
		resp := request(method, path, body)
		if resp.Code != status {
			t.Fatalf("%s %s: got %d %s", method, path, resp.Code, resp.Body.String())
		}
		obj, _ := parseJSONRaw(resp.Body.String()).(map[string]any)
		return obj
	}
	// A pre-existing draft with nullable declarations and a non-initial head.
	const path = "/api/workspaces/pack"
	resourceSQL(t, s, `INSERT INTO workspaces(owner_id,workspace_id,name,head_version,created_at,updated_at)
		VALUES ($1,'pack','Pack',7,1,1)`, owner)
	original := call(t, "GET", path+"/tools", nil, 200)
	if original["version"] != float64(7) {
		t.Fatal(original)
	}
	t.Run("only one editor can replace the same version", func(t *testing.T) {
		responses := make(chan *httptest.ResponseRecorder, 2)
		for _, name := range []string{"crm", "docs"} {
			go func() {
				body := gin.H{"expectedVersion": original["version"], "tools": []gin.H{{"type": "mcp_toolset", "mcpServerName": name}},
					"mcpServers": []gin.H{{"name": name, "url": "https://example.test/mcp"}}}
				responses <- request("PUT", path+"/tools", body)
			}()
		}
		codes := map[int]int{}
		var winner any
		for range 2 {
			resp := <-responses
			codes[resp.Code]++
			if resp.Code == 200 {
				winner = parseJSONRaw(resp.Body.String())
			}
		}
		if codes[200] != 1 || codes[409] != 1 {
			t.Fatalf("two writes with the same version: %v", codes)
		}
		latest := call(t, "GET", path+"/tools", nil, 200)
		if mustJSON(latest) != mustJSON(winner) || latest["version"] != float64(8) {
			t.Fatalf("stored draft: %v, winning response: %v", latest, winner)
		}
		call(t, "PATCH", path, gin.H{"description": "Edited metadata"}, 200)
		meta := call(t, "GET", path+"/tools", nil, 200)
		if mustJSON(meta["tools"]) != mustJSON(latest["tools"]) || mustJSON(meta["mcpServers"]) != mustJSON(latest["mcpServers"]) {
			t.Fatalf("metadata edit changed definitions: %v", meta)
		}
		legacy := call(t, "PUT", path+"/tools", gin.H{"tools": []gin.H{}, "mcpServers": []gin.H{}}, 200)
		call(t, "PUT", path+"/tools", gin.H{"expectedVersion": meta["version"], "tools": latest["tools"], "mcpServers": latest["mcpServers"]}, 409)
		call(t, "PUT", path+"/tools", gin.H{"expectedVersion": legacy["version"], "tools": latest["tools"]}, 400)
		call(t, "PUT", path+"/tools", gin.H{"expectedVersion": legacy["version"], "tools": latest["tools"], "mcpServers": latest["mcpServers"]}, 200)
	})

	if _, err := s.EnsureManagedDefinition(t.Context(), owner, "agent", ManagedDefinitionInput{Name: "Agent"}); err != nil {
		t.Fatal(err)
	}
	for _, base := range []string{path, "/api/agents/agent/workspace"} {
		t.Run(base, func(t *testing.T) {
			const name = "reader"
			child := base + "/subagents/" + name
			first := call(t, "PUT", child, gin.H{"createOnly": true, "description": "Review", "tools": []string{}}, 200)
			if base == path {
				// Another control-plane instance may not have a local file mirror.
				if err := os.Remove(filepath.Join(s.workspaceDiskRoot(owner, "pack"), "subagents", name+".md")); err != nil {
					t.Fatal(err)
				}
			}
			call(t, "PUT", child, gin.H{"createOnly": true, "description": "New child"}, 409)
			inherited := call(t, "PUT", child, gin.H{"expectedRevision": first["revision"], "description": "Inherit"}, 200)
			if _, hasTools := inherited["tools"]; hasTools || first["revision"] == inherited["revision"] {
				t.Fatalf("expected omitted grant and changed revision: %v", inherited)
			}
			call(t, "PUT", child, gin.H{"expectedRevision": first["revision"], "description": "Stale", "tools": []string{"workspace_write_file"}}, 409)
			none := call(t, "PUT", child, gin.H{"expectedRevision": inherited["revision"], "description": "Empty", "tools": []string{}}, 200)
			if mustJSON(none["tools"]) != "[]" {
				t.Fatal(none)
			}
			reply := request("GET", base+"/subagents", nil)
			list := parseJSONRaw(reply.Body.String()).([]any)
			info := list[0].(map[string]any)
			if info["revision"] != none["revision"] || mustJSON(info["tools"]) != "[]" {
				t.Fatal(info)
			}
			if base == path {
				md, err := os.ReadFile(filepath.Join(s.workspaceDiskRoot(owner, "pack"), "subagents", name+".md"))
				if err != nil || contentDigest(string(md)) != info["revision"] {
					t.Fatalf("disk mirror mismatched saved child: %v", err)
				}
			} else {
				call(t, "POST", base+"/subagents/from-agent", gin.H{"sourceAgentId": "agent", "name": name}, 409)
			}
		})
	}
	t.Run("unmigrated agent child", func(t *testing.T) {
		disk, _, err := s.resolveAgentWorkspace(t.Context(), owner, "agent")
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(disk, "agents", "legacy")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(dir, "AGENT.md")
		if err := os.WriteFile(file, []byte("original instructions"), 0o644); err != nil {
			t.Fatal(err)
		}
		call(t, "PUT", "/api/agents/agent/workspace/subagents/legacy", gin.H{"createOnly": true, "description": "Replacement"}, 409)
		reply := request("GET", "/api/agents/agent/workspace/subagents", nil)
		list, _ := parseJSONRaw(reply.Body.String()).([]any)
		if len(list) != 2 {
			t.Fatalf("expected both the migrated and the existing child: %s", reply.Body.String())
		}
		for _, item := range list {
			child := item.(map[string]any)
			if child["name"] == "legacy" && child["inlineBody"] == "original instructions" && child["revision"] != "" {
				return
			}
		}
		t.Fatal("legacy child was not available for edit", list)
	})

}
