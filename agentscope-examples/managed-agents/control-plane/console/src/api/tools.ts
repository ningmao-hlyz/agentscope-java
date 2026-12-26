import { namespaceHeaders } from "@/lib/namespaceScope";
/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { getToken } from './auth';
import { readApiError } from './http';
import {
  AgentDefinition,
  AgentToolset,
  McpServerSpec,
  ToolConfigEntry,
  builtinToolsetIssue,
  getAgent,
  updateAgent,
} from './agents';

export type ToolPermissionType = 'always_allow' | 'always_ask' | 'deny';

export interface ActiveTool {
  name: string;
  description?: string;
  source: 'built-in' | 'mcp' | string;
  policy?: ToolPermissionType;
}

export interface ActiveToolsResponse {
  tools: ActiveTool[];
  warnings?: string[];
}

export interface BuiltinToolInfo {
  id: string;
  harnessName?: string;
  requiresExplicitEnable?: boolean;
  description?: string;
  group?: string;
}

export interface McpServerConfig {
  transport: 'stdio' | 'sse' | 'http' | 'streamable-http' | string;
  url?: string;
  command?: string;
  args?: string[];
  env?: Record<string, string>;
  headers?: Record<string, string>;
  queryParams?: Record<string, string>;
  enableTools?: string[];
  timeout?: string;
}

export interface McpCatalogEntry {
  id: string;
  name: string;
  description?: string;
  transport: string;
  url?: string;
  command?: string;
  args?: string[];
  env?: Record<string, string>;
  headers?: Record<string, string>;
  queryParams?: Record<string, string>;
  requiredEnv?: string[];
  docsUrl?: string;
}

function authHeaders(): Record<string, string> {
  const token = getToken();
  return token ? { Authorization: `Bearer ${token}`, ...namespaceHeaders() } : {};
}

function base(agentId: string): string {
  return `/api/agents/${encodeURIComponent(agentId)}/tools`;
}

async function readError(res: Response, fallback: string): Promise<Error> {
  return readApiError(res, fallback);
}

export async function fetchBuiltinCatalog(agentId: string): Promise<BuiltinToolInfo[]> {
  const res = await fetch(`${base(agentId)}/catalog/builtins`, { headers: authHeaders() });
  if (!res.ok) throw await readError(res, 'Failed to load built-in catalog');
  return res.json();
}

export async function fetchMcpCatalog(agentId: string): Promise<McpCatalogEntry[]> {
  const res = await fetch(`${base(agentId)}/catalog/mcp-servers`, { headers: authHeaders() });
  if (!res.ok) throw await readError(res, 'Failed to load MCP catalog');
  return res.json();
}

export function builtinSetting(tool: BuiltinToolInfo, toolset?: AgentToolset) {
  const config = toolset?.configs?.findLast(c => c?.name && (c.name === tool.id || c.name === tool.harnessName));
  const enabled = tool.requiresExplicitEnable
    ? config?.enabled === true
    : config?.enabled ?? (toolset?.defaultConfig?.enabled !== false);
  const type = config?.permissionPolicy?.type ?? toolset?.defaultConfig?.permissionPolicy?.type;
  const policy: ToolPermissionType = type === 'always_ask' || type === 'deny' ? type : 'always_allow';
  return { name: config?.name ?? tool.id, enabled, policy };
}

/** Change only the named entries, preserving other configs and toolsets. */
export function patchBuiltinConfigs(tools: AgentToolset[], updates: ToolConfigEntry[]): AgentToolset[] {
  if (!updates.length) return tools;
  const issue = builtinToolsetIssue(tools);
  if (issue) throw new Error(issue);
  const existing = tools.find(t => t.type === 'agent_toolset');
  const configs = [...(existing?.configs ?? [])];
  for (const update of updates) {
    const index = configs.findLastIndex(c => c?.name === update.name);
    if (index < 0) configs.push(update);
    else configs[index] = { ...configs[index], ...update };
  }
  const next = { ...existing, type: 'agent_toolset', configs };
  return existing ? tools.map(t => t === existing ? next : t) : [...tools, next];
}

export function computeEnabledBuiltins(catalog: BuiltinToolInfo[], tools?: AgentToolset[]): Set<string> {
  const set = tools?.find(t => t.type === 'agent_toolset');
  return new Set(catalog.filter(b => builtinSetting(b, set).enabled).map(b => b.id));
}

function requireVersion(agent: AgentDefinition): number {
  if (agent.version == null || !Number.isSafeInteger(agent.version) || agent.version < 1) {
    throw new Error('A valid Agent definition version is required. Reload before editing tools.');
  }
  return agent.version;
}

/** Per-tool permission policy from Agent body `tools[].configs`. */
export function computeToolPolicies(catalog: BuiltinToolInfo[], tools?: AgentToolset[]): Map<string, ToolPermissionType> {
  const set = tools?.find(t => t.type === 'agent_toolset');
  return new Map(catalog.map(b => [b.id, builtinSetting(b, set).policy]));
}

/** Diff the two controls independently so changing one keeps the other's inheritance. */
export function builtinConfigChanges(
  catalog: BuiltinToolInfo[],
  tools: AgentToolset[] | undefined,
  enabled: Set<string> | undefined,
  policies: Map<string, ToolPermissionType>,
): ToolConfigEntry[] {
  const group = tools?.find(t => t.type === 'agent_toolset');
  const updates: ToolConfigEntry[] = [];
  for (const tool of catalog) {
    const current = builtinSetting(tool, group);
    const on = enabled?.has(tool.id);
    const policy = policies.get(tool.id);
    const update: ToolConfigEntry = { name: current.name };
    if (on !== undefined && on !== current.enabled) update.enabled = on;
    if (policy !== undefined && policy !== current.policy) update.permissionPolicy = { type: policy };
    if (update.enabled !== undefined || update.permissionPolicy) updates.push(update);
  }
  return updates;
}

export async function saveBuiltinChanges(agent: AgentDefinition, updates: ToolConfigEntry[]): Promise<AgentDefinition> {
  if (!updates.length) return agent;
  return updateAgent(agent.id, {
    name: agent.name,
    version: requireVersion(agent),
    tools: patchBuiltinConfigs(agent.tools ?? [], updates),
  }, agent);
}

export async function saveBuiltinToolConfig(
  agentId: string,
  catalog: BuiltinToolInfo[],
  enabled: Set<string> | undefined,
  policies: Map<string, ToolPermissionType>,
  snapshot?: AgentDefinition,
): Promise<AgentDefinition> {
  const agent = snapshot ?? await getAgent(agentId);
  return saveBuiltinChanges(agent, builtinConfigChanges(catalog, agent.tools, enabled, policies));
}

/** Persist built-in enablement; preserves existing per-tool permission policies. */
export async function saveBuiltinEnabled(
  agentId: string,
  catalog: BuiltinToolInfo[],
  enabled: Set<string>,
): Promise<AgentDefinition> {
  return saveBuiltinToolConfig(agentId, catalog, enabled, new Map());
}

/** Add/replace an MCP server on Agent body `mcpServers` + `mcp_toolset`. */
export async function installMcpServer(
  agentId: string,
  name: string,
  server: McpServerConfig,
): Promise<AgentDefinition> {
  const agent = await getAgent(agentId);
  const mcpServers: McpServerSpec[] = [
    ...(agent.mcpServers ?? []).filter(s => s.name !== name),
    {
      name,
      type: server.url ? 'url' : 'stdio',
      transport: server.transport,
      url: server.url,
      command: server.command,
      args: server.args,
      env: server.env,
      headers: server.headers,
      queryParams: server.queryParams,
      enableTools: server.enableTools,
      timeout: server.timeout,
    },
  ];
  const tools: AgentToolset[] = [
    ...(agent.tools ?? []).filter(
      t => !(t.type === 'mcp_toolset' && t.mcpServerName === name),
    ),
    {
      type: 'mcp_toolset',
      mcpServerName: name,
      defaultConfig: { enabled: true, permissionPolicy: { type: 'always_ask' } },
    },
  ];
  return updateAgent(agentId, {
    name: agent.name,
    version: requireVersion(agent),
    tools,
    mcpServers,
  }, agent);
}

/** Disable a built-in or remove an MCP server via Agent body. */
export async function disableConfiguredTool(
  agentId: string,
  tool: ActiveTool,
  snapshot?: AgentDefinition,
  catalog?: BuiltinToolInfo[],
): Promise<AgentDefinition> {
  const agent = snapshot ?? await getAgent(agentId);
  if (tool.source === 'built-in') {
    const builtins = catalog ?? await fetchBuiltinCatalog(agentId);
    const entry = builtins.find(b => b.id === tool.name || b.harnessName === tool.name);
    if (!entry) throw new Error('Tool is missing from the built-in catalog: ' + tool.name);
    return saveBuiltinToolConfig(agentId, [entry], new Set(), new Map(), agent);
  }

  const mcpName = tool.source.startsWith('mcp:') ? tool.source.slice(4) : tool.name;
  const tools = agent.tools?.filter(t => !(t.type === 'mcp_toolset' && t.mcpServerName === mcpName));
  const mcpServers = agent.mcpServers?.filter(s => s.name !== mcpName);
  const toolsChanged = tools?.length !== agent.tools?.length;
  const serversChanged = mcpServers?.length !== agent.mcpServers?.length;
  if (!toolsChanged && !serversChanged) return agent;
  return updateAgent(agentId, {
    name: agent.name,
    version: requireVersion(agent),
    ...(toolsChanged && { tools }),
    ...(serversChanged && { mcpServers }),
  }, agent);
}

/**
 * Configured (not live-introspected) active tools from Agent body.
 * Replaces removed GET …/tools/active.
 */
export async function fetchConfiguredActive(
  agentId: string,
  catalog?: BuiltinToolInfo[],
): Promise<ActiveToolsResponse> {
  const [agent, builtins] = await Promise.all([
    getAgent(agentId),
    catalog ? Promise.resolve(catalog) : fetchBuiltinCatalog(agentId),
  ]);
  return configuredActive(agent, builtins);
}

export function configuredActive(agent: AgentDefinition, builtins: BuiltinToolInfo[]): ActiveToolsResponse {
  const issue = builtinToolsetIssue(agent.tools);
  const group = agent.tools?.find(t => t.type === 'agent_toolset');
  const tools: ActiveTool[] = [];
  if (!issue) {
    for (const tool of builtins) {
      const { enabled, policy } = builtinSetting(tool, group);
      if (enabled) tools.push({ name: tool.id, description: tool.description, source: 'built-in', policy });
    }
  }

  for (const s of agent.mcpServers ?? []) {
    tools.push({
      name: s.name,
      description: s.url || s.command || s.transport,
      source: `mcp:${s.name}`,
    });
  }

  return { tools, warnings: issue ? [issue] : undefined };
}

/** MCP server names currently installed on the agent. */
export async function listInstalledMcpNames(agentId: string): Promise<{
  agent: AgentDefinition;
  names: Set<string>;
}> {
  const agent = await getAgent(agentId);
  return {
    agent,
    names: new Set((agent.mcpServers ?? []).map(s => s.name)),
  };
}
