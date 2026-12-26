import * as vscode from "vscode";
import * as crypto from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { WebSocketServer, WebSocket } from "ws";
import {
  ActionType,
  chatReducer,
  sessionReducer,
  ResponsePartKind,
  TurnState,
} from "@microsoft/agent-host-protocol";
import type { OpencodeServerManager } from "./OpencodeServerManager";
import { normalizeSdkStreamEvent } from "./opencodeSdkCompat";
import { createLogger } from "../utils/Logger";
import { LoggingCategories } from "../utils/LoggingSchema";

type ActiveTurnTextPart = {
  kind: "text" | "reasoning";
  ahpPartId: string;
  sentLength: number;
  startedAt?: string;
};

type ActiveTurnToolCall = {
  toolCallId: string;
  toolName: string;
  displayName: string;
  intention?: string;
  invocationMessage: string;
  ready: boolean;
  completed: boolean;
  description?: string;
  agentType?: string;
  taskPrompt?: string;
  background?: boolean;
  boundChildSessionId?: string;
};

type ChatHost = {
  chatResource: string;
  title: string;
  chatState: any;
};

type WorkerChat = ChatHost & {
  parentSession: HostSession;
  openCodeId: string;
  parentChatResource: string;
  toolCallId?: string;
  agentName?: string;
  description?: string;
  startedAt: number;
  finishedAt?: number;
  turnsLoaded: boolean;
  working: boolean;
  backgroundWorkId?: string;
  backgroundWorkTarget?: ChatHost;
};

type ActiveOpenCodeTurn = {
  turnId: string;
  openCodeId: string;
  startedAt: number;
  assistantMessageIds: Set<string>;
  userMessageIds: Set<string>;
  textParts: Map<string, ActiveTurnTextPart>;
  toolCalls: Map<string, ActiveTurnToolCall>;
  emittedResponse: boolean;
  errorText?: string;
};

const TOOL_DISPLAY_NAMES: Record<string, string> = {
  bash: "Run command",
  edit: "Edit file",
  write: "Write file",
  read: "Read file",
  grep: "Search files",
  glob: "Find files",
  ls: "List directory",
  task: "Subagent",
  subtask: "Subagent",
  agent: "Subagent",
  webfetch: "Fetch URL",
  websearch: "Web search",
  todowrite: "Update todos",
  todoread: "Read todos",
  patch: "Apply patch",
  skill: "Load skill",
  question: "Ask question",
};

function firstString(...values: unknown[]): string | undefined {
  for (const value of values) {
    if (typeof value === "string" && value.trim().length > 0) return value;
  }
  return undefined;
}

function safeJson(value: unknown): string {
  try {
    const text = JSON.stringify(value);
    return typeof text === "string" ? text : "";
  } catch {
    return "";
  }
}

function truncateText(value: string, max: number): string {
  if (value.length <= max) return value;
  return `${value.slice(0, max)}\n...[truncated]`;
}

const log = createLogger(LoggingCategories.SERVER_MANAGER);
const DEBUG_LOG_PATH = path.join(os.tmpdir(), "opencode-agent-host-debug.log");
function debugLog(...parts: unknown[]): void {
  try {
    const line = `[${new Date().toISOString()}] ${parts
      .map((p) => (typeof p === "string" ? p : JSON.stringify(p)))
      .join(" ")}\n`;
    fs.appendFileSync(DEBUG_LOG_PATH, line, "utf8");
  } catch {
    // ignore
  }
}

const ROOT_CHANNEL = "ahp-root://";
const HOST_PORT_STATE_KEY = "opencode.agentHost.port";
const DEFAULT_HOST_PORT = 41897;
const PROVIDER_ID = "opencode";

type HostModel = {
  id: string;
  provider: string;
  name: string;
  vendor?: string;
  maxContextWindow?: number;
  maxOutputTokens?: number;
};

type HostSession = {
  resource: string;
  openCodeId: string;
  chatResource: string;
  title: string;
  createdAt: number;
  updatedAt: number;
  sessionState: any;
  chatState: any;
  turnsLoaded: boolean;
  working: boolean;
};

type ConnectionInfo = {
  clientId: string;
  channels: Set<string>;
};

function iso(ms: number | undefined): string {
  const value = typeof ms === "number" && Number.isFinite(ms) ? ms : Date.now();
  return new Date(value).toISOString();
}

function statusIdle(): number {
  return 1 | 32; // SessionStatus.Idle | SessionStatus.IsRead
}

function statusBusy(): number {
  return 8 | 32; // SessionStatus.InProgress | SessionStatus.IsRead
}

/**
 * Implements the VS Code Agent Host Protocol (AHP) over WebSocket so OpenCode
 * appears in the Agents window next to Copilot/Claude/Codex.
 */
export class OpencodeAgentHost implements vscode.Disposable {
  private disposables: vscode.Disposable[] = [];
  private wss: WebSocketServer | undefined;
  private port = 0;
  private registration: vscode.Disposable | undefined;
  private disposed = false;

  private seq = 0;
  private connections = new Map<WebSocket, ConnectionInfo>();
  private subscribers = new Map<string, Set<WebSocket>>();

  private models: HostModel[] = [];
  private defaultModelId = "opencode/big-pickle";
  private catalogLoaded = false;

  private sessions = new Map<string, HostSession>();
  private sessionsByOpenCodeId = new Map<string, HostSession>();
  private chatToSession = new Map<string, HostSession>();
  private sessionsRefreshedAt = 0;
  private watches = new Map<string, { root: string; recursive: boolean; excludes?: { items: string[] } }>();
  private eventBridgeStarted = false;
  private eventBridgeAbort: AbortController | undefined;
  private activeTurnsByOpenCodeId = new Map<string, ActiveOpenCodeTurn>();
  private workerChatsByOpenCodeId = new Map<string, WorkerChat>();
  private workerChatsByResource = new Map<string, WorkerChat>();
  private subagentByToolCallId = new Map<string, WorkerChat>();

  constructor(
    private readonly serverManager: OpencodeServerManager,
    private readonly context: vscode.ExtensionContext,
  ) {}

  async register(): Promise<void> {
    if (this.disposed) return;
    const chatApi: any = (vscode as any).chat;
    if (!chatApi || typeof chatApi.registerRemoteAgentHost !== "function") {
      debugLog("register:no registerRemoteAgentHost", { keys: Object.keys(chatApi ?? {}) });
      log.warn("chat.registerRemoteAgentHost is not available in this VS Code build");
      return;
    }
    await this.startServer();
    if (!this.port) return;
    try {
      this.registration = chatApi.registerRemoteAgentHost({
        name: "OpenCode",
        address: `ws://127.0.0.1:${this.port}`,
      });
      this.disposables.push(this.registration!);
      debugLog("register:registered", { address: `ws://127.0.0.1:${this.port}` });
      log.info("Registered OpenCode remote agent host", {
        address: `ws://127.0.0.1:${this.port}`,
      });
      // Warm up catalog + sessions in background.
      void this.ensureCatalog().catch(() => {});
      void this.refreshSessions(true).catch(() => {});
    } catch (error) {
      debugLog("register:error", error instanceof Error ? error.message : String(error));
      log.error("Failed to register OpenCode remote agent host", {
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  private ownsServer = true;

  private async probeExistingHost(port: number): Promise<boolean> {
    return new Promise((resolve) => {
      let settled = false;
      const done = (value: boolean) => {
        if (settled) return;
        settled = true;
        try {
          socket.close();
        } catch {
          // ignore
        }
        resolve(value);
      };
      const socket = new WebSocket(`ws://127.0.0.1:${port}`);
      const timer = setTimeout(() => done(false), 1200);
      socket.once("open", () => {
        clearTimeout(timer);
        done(true);
      });
      socket.once("error", () => {
        clearTimeout(timer);
        done(false);
      });
    });
  }

  private async startServer(): Promise<void> {
    const stored = this.context.globalState.get<number>(HOST_PORT_STATE_KEY);
    const preferred = typeof stored === "number" && stored > 0 ? stored : DEFAULT_HOST_PORT;
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const port = preferred + attempt;
      try {
        await this.listen(port);
        this.port = port;
        this.ownsServer = true;
        void this.context.globalState.update(HOST_PORT_STATE_KEY, port);
        return;
      } catch (error) {
        // Another VS Code window (editor/Agents) of this extension may already
        // host the WebSocket server on the same port: reuse its address.
        if ((error as any)?.code === "EADDRINUSE") {
          const existing = await this.probeExistingHost(port);
          if (existing) {
            this.port = port;
            this.ownsServer = false;
            debugLog("register:reusing existing host", { port });
            return;
          }
        }
      }
    }
    log.error("Could not start OpenCode agent host WebSocket server");
  }

  private listen(port: number): Promise<void> {
    return new Promise((resolve, reject) => {
      const wss = new WebSocketServer({ host: "127.0.0.1", port });
      const onError = (error: Error) => {
        try {
          wss.close();
        } catch {
          // ignore
        }
        reject(error);
      };
      wss.once("error", onError);
      wss.once("listening", () => {
        wss.removeListener("error", onError);
        wss.on("error", (error) => {
          log.warn("Agent host WebSocket server error", {
            error: error instanceof Error ? error.message : String(error),
          });
        });
        wss.on("connection", (socket) => {
          debugLog("ws:connection");
          this.handleConnection(socket);
        });
        this.wss = wss;
        resolve();
      });
    });
  }

  private handleConnection(socket: WebSocket): void {
    const info: ConnectionInfo = {
      clientId: `client-${crypto.randomBytes(4).toString("hex")}`,
      channels: new Set(),
    };
    this.connections.set(socket, info);
    socket.on("message", (raw) => {
      void this.handleRawMessage(socket, raw.toString());
    });
    socket.on("close", () => {
      this.connections.delete(socket);
      for (const channel of info.channels) {
        const set = this.subscribers.get(channel);
        if (set) {
          set.delete(socket);
          if (set.size === 0) this.subscribers.delete(channel);
        }
      }
    });
    socket.on("error", () => {
      // ignore connection errors
    });
  }

  private send(socket: WebSocket, payload: unknown): void {
    try {
      if (socket.readyState !== WebSocket.OPEN) {
        debugLog("send:not-open", socket.readyState);
        return;
      }
      socket.send(JSON.stringify(payload));
    } catch (error) {
      debugLog("send:error", error instanceof Error ? error.message : String(error));
    }
  }

  private async handleRawMessage(socket: WebSocket, raw: string): Promise<void> {
    let message: any;
    try {
      message = JSON.parse(raw);
    } catch {
      return;
    }
    if (!message || typeof message !== "object") return;
    const hasId = typeof message.id === "number" || typeof message.id === "string";
    try {
      if (hasId && typeof message.method === "string") {
        debugLog("rpc:request", String(message.method), message.id);
        const result = await this.handleCommand(socket, message.method, message.params ?? {});
        this.send(socket, { jsonrpc: "2.0", id: message.id, result: result ?? null });
        if (message.method !== "ping") {
          debugLog("rpc:response", String(message.method), message.id);
        }
      } else if (typeof message.method === "string") {
        await this.handleNotification(socket, message.method, message.params ?? {});
      }
    } catch (error) {
      const errMessage = error instanceof Error ? error.message : String(error);
      debugLog("rpc:error", String(message.method), errMessage);
      if (hasId) {
        this.send(socket, {
          jsonrpc: "2.0",
          id: message.id,
          error: { code: -32603, message: errMessage },
        });
      } else {
        log.warn("Agent host notification failed", { method: message.method, error: errMessage });
      }
    }
  }

  private subscribe(socket: WebSocket, channel: string): void {
    const info = this.connections.get(socket);
    if (info) info.channels.add(channel);
    let set = this.subscribers.get(channel);
    if (!set) {
      set = new Set();
      this.subscribers.set(channel, set);
    }
    set.add(socket);
  }

  private async handleCommand(
    socket: WebSocket,
    method: string,
    params: any,
  ): Promise<unknown> {
    switch (method) {
      case "initialize": {
        const info = this.connections.get(socket);
        if (info && typeof params.clientId === "string" && params.clientId) {
          info.clientId = params.clientId;
        }
        const offered: string[] = Array.isArray(params.protocolVersions)
          ? params.protocolVersions
          : [];
        const supported = ["1.0.0", "0.10.0", "0.9.0"];
        const chosen = offered.find((v) => supported.includes(v)) ?? "1.0.0";
        await this.ensureCatalog();
        await this.refreshSessions(true);
        debugLog("initialize", {
          version: chosen,
          sessions: this.sessions.size,
          models: this.models.length,
          initial: params.initialSubscriptions,
        });
        const initial: string[] = Array.isArray(params.initialSubscriptions)
          ? params.initialSubscriptions
          : [];
        const snapshots: any[] = [];
        for (const channel of initial) {
          if (typeof channel !== "string") continue;
          const snapshot = await this.buildSnapshot(channel);
          if (snapshot) {
            snapshots.push(snapshot);
            this.subscribe(socket, channel);
          }
        }
        const directory = this.resolveWorkingDirectory();
        return {
          protocolVersion: chosen,
          serverSeq: this.seq,
          serverInfo: { name: "OpenCode Agent Host", version: "0.1.0" },
          snapshots,
          ...(directory ? { defaultDirectory: vscode.Uri.file(directory).toString() } : {}),
        };
      }
      case "ping":
        return null;
      case "subscribe": {
        const channel = typeof params.channel === "string" ? params.channel : "";
        if (channel && this.isChatChannel(channel)) {
          const worker = this.workerChatsByResource.get(channel);
          if (worker) {
            await this.ensureWorkerTurnsLoaded(worker);
          } else {
            await this.ensureChatTurnsLoaded(channel);
          }
        }
        const snapshot = channel ? await this.buildSnapshot(channel) : undefined;
        if (!snapshot) {
          throw new Error(`Unknown channel: ${channel}`);
        }
        this.subscribe(socket, channel);
        return { snapshot };
      }
      case "unsubscribe":
        return null;
      case "createSession":
        return await this.handleCreateSession(params);
      case "disposeSession": {
        const resource = typeof params.channel === "string" ? params.channel : "";
        const session = this.sessions.get(resource);
        if (session) this.removeSession(session);
        return null;
      }
      case "listSessions": {
        debugLog("listSessions:start", { sessions: this.sessions.size });
        // Use the session cache already refreshed by initialize; avoid a
        // blocking network round-trip here (it can hang the host handshake).
        await this.refreshSessions(false);
        const items = Array.from(this.sessions.values())
          .sort((a, b) => b.updatedAt - a.updatedAt)
          .map((s) => this.buildSummary(s));
        const limit = typeof params.limit === "number" && params.limit > 0 ? params.limit : undefined;
        const result = { items: limit ? items.slice(0, limit) : items };
        debugLog("listSessions:done", { count: result.items.length });
        return result;
      }
      case "fetchTurns":
        return {};
      case "createResourceWatch": {
        const uri = typeof params.uri === "string" ? params.uri : "";
        if (!uri) throw new Error("createResourceWatch requires uri");
        const channel = `ahp-resource-watch:/${crypto.randomUUID()}`;
        this.watches.set(channel, {
          root: uri,
          recursive: params.recursive === true,
          ...(params.excludes && typeof params.excludes === "object"
            ? { excludes: params.excludes }
            : {}),
        });
        return { channel };
      }
      case "resourceResolve": {
        const uri = typeof params.uri === "string" ? params.uri : "";
        try {
          const parsed = vscode.Uri.parse(uri);
          if (parsed.scheme !== "file") throw new Error("unsupported");
          const stat = await fs.promises.stat(parsed.fsPath);
          return {
            type: stat.isDirectory() ? "directory" : "file",
            uri,
            ...(stat.isDirectory() ? { children: [] } : {}),
          };
        } catch {
          throw new Error(`Resource not found: ${uri}`);
        }
      }
      case "resourceList":
        return { entries: [] };
      case "resourceRead":
        throw new Error("resourceRead is not supported by OpenCode agent host");
      case "completions":
        return { items: [] };
      case "resolveSessionConfig":
        return { schema: { properties: {} }, values: {} };
      case "sessionConfigCompletions":
        return { items: [] };
      case "createChat":
      case "disposeChat":
      case "moveChat":
      case "createTerminal":
      case "disposeTerminal":
      case "reconnect":
        return method === "reconnect" ? {} : null;
      default:
        throw new Error(`Method not supported: ${method}`);
    }
  }

  private async handleNotification(
    socket: WebSocket,
    method: string,
    params: any,
  ): Promise<void> {
    if (method === "unsubscribe") {
      const channel = typeof params.channel === "string" ? params.channel : "";
      const info = this.connections.get(socket);
      if (info) info.channels.delete(channel);
      this.subscribers.get(channel)?.delete(socket);
      return;
    }
    if (method === "dispatchAction") {
      const channel = typeof params.channel === "string" ? params.channel : "";
      const action = params.action;
      const clientSeq = typeof params.clientSeq === "number" ? params.clientSeq : 0;
      if (!action || typeof action.type !== "string") return;
      const info = this.connections.get(socket);
      const clientId = info?.clientId ?? "client";
      if (action.type === ActionType.ChatTurnStarted) {
        await this.handleTurnStarted(socket, channel, action, clientId, clientSeq);
        return;
      }
      if (action.type === ActionType.ChatTurnCancelled) {
        // Best-effort: cancel current turn state.
        const session = this.chatToSession.get(channel);
        if (session && session.chatState.activeTurn) {
          const turnId = session.chatState.activeTurn.id;
          this.emitChatAction(session, {
            type: ActionType.ChatTurnCancelled,
            turnId,
            duration: 0,
          });
        }
        return;
      }
      // Ignore other client actions.
      return;
    }
  }

  private isChatChannel(channel: string): boolean {
    return channel.startsWith("ahp-chat:/");
  }

  private async ensureCatalog(): Promise<void> {
    if (this.catalogLoaded && this.models.length > 0) return;
    try {
      const client: any = await this.serverManager.ensureRunning();
      const models: HostModel[] = [];
      try {
        const pl: any = await client.provider.list();
        const data = pl?.data ?? pl ?? {};
        const connected: string[] = Array.isArray(data.connected) ? data.connected : [];
        const providers: any[] = Array.isArray(data.all)
          ? data.all
          : Array.isArray(data.providers)
            ? data.providers
            : [];
        for (const provider of providers) {
          if (!provider?.id || !provider?.models) continue;
          if (connected.length > 0 && !connected.includes(provider.id)) continue;
          const providerName = provider.name ?? provider.id;
          for (const [modelID, model] of Object.entries(provider.models)) {
            const rec = (model ?? {}) as any;
            const limit = rec.limit ?? {};
            models.push({
              id: `${provider.id}/${modelID}`,
              provider: PROVIDER_ID,
              name: rec.name ?? modelID,
              vendor: providerName,
              maxContextWindow:
                typeof limit.context === "number" ? limit.context : undefined,
              maxOutputTokens:
                typeof limit.output === "number" ? limit.output : undefined,
            });
          }
        }
      } catch (error) {
        log.warn("Agent host: failed to list provider models", {
          error: error instanceof Error ? error.message : String(error),
        });
      }

      try {
        const cfg: any = await client.config.get();
        const cfgData = cfg?.data ?? cfg;
        const rawModel = cfgData?.model ?? cfgData?.agent?.build?.model;
        if (typeof rawModel === "string") {
          const parsed = this.parseModelRef(rawModel);
          if (parsed) this.defaultModelId = `${parsed.providerID}/${parsed.modelID}`;
        }
      } catch {
        // ignore
      }

      if (models.length === 0) {
        models.push({
          id: "opencode/big-pickle",
          provider: PROVIDER_ID,
          name: "Big Pickle",
          vendor: "OpenCode",
        });
      }
      this.models = models;
      if (!models.some((m) => m.id === this.defaultModelId)) {
        const rawModel = this.defaultModelId;
        const parsed = this.parseModelRef(rawModel);
        if (parsed) {
          // Keep configured default even if provider list did not include it.
          models.unshift({
            id: rawModel,
            provider: PROVIDER_ID,
            name: `${parsed.modelID}`,
            vendor: parsed.providerID,
          });
        } else {
          this.defaultModelId = models[0].id;
        }
      }
      this.catalogLoaded = true;
    } catch (error) {
      log.warn("Agent host: catalog load failed", {
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  private parseModelRef(value: unknown): { providerID: string; modelID: string } | undefined {
    if (typeof value !== "string") return undefined;
    const trimmed = value.trim();
    const slash = trimmed.indexOf("/");
    if (slash <= 0 || slash === trimmed.length - 1) return undefined;
    return {
      providerID: trimmed.slice(0, slash),
      modelID: trimmed.slice(slash + 1),
    };
  }

  private resolveWorkingDirectory(): string | undefined {
    return this.serverManager.getWorkspaceDirectory() || os.homedir() || undefined;
  }

  private workingDirectoryUris(): string[] {
    const dir = this.resolveWorkingDirectory();
    if (!dir) return [];
    try {
      return [vscode.Uri.file(dir).toString()];
    } catch {
      return [];
    }
  }

  private rootState(): any {
    return {
      agents: [
        {
          provider: PROVIDER_ID,
          displayName: "OpenCode",
          description: "OpenCode coding agent",
          models: this.models,
          protectedResources: [],
        },
      ],
    };
  }

  private workerSummary(worker: WorkerChat): any {
    const state = worker.chatState ?? {};
    return {
      resource: worker.chatResource,
      title: worker.title,
      status: state.status ?? (worker.working ? statusBusy() : statusIdle()),
      ...(typeof state.activity === "string" && state.activity
        ? { activity: state.activity }
        : {}),
      modifiedAt: state.modifiedAt ?? iso(worker.finishedAt ?? Date.now()),
      ...(state.origin ? { origin: state.origin } : {}),
      interactivity: "read-only",
      provider: PROVIDER_ID,
    };
  }

  private workersForSession(session: HostSession): WorkerChat[] {
    return Array.from(this.workerChatsByResource.values()).filter(
      (worker) => worker.parentSession === session,
    );
  }

  private buildSummary(session: HostSession): any {
    const workingDirectories = this.workingDirectoryUris();
    return {
      resource: session.resource,
      provider: PROVIDER_ID,
      title: session.title,
      status: statusIdle(),
      createdAt: iso(session.createdAt),
      modifiedAt: iso(session.updatedAt),
      ...(workingDirectories.length > 0 ? { workingDirectories } : {}),
      chats: [
        {
          resource: session.chatResource,
          title: session.title,
          status: statusIdle(),
        },
      ],
      defaultChat: session.chatResource,
    };
  }

  private buildSessionState(session: HostSession): any {
    const workingDirectories = this.workingDirectoryUris();
    const workerChats = this.workersForSession(session).map((worker) =>
      this.workerSummary(worker),
    );
    return {
      resource: session.resource,
      provider: PROVIDER_ID,
      title: session.title,
      status: session.working ? statusBusy() : statusIdle(),
      lifecycle: "ready",
      ...(workingDirectories.length > 0 ? { workingDirectories } : {}),
      activeClients: [],
      chats: [
        {
          resource: session.chatResource,
          title: session.title,
          status: session.working ? statusBusy() : statusIdle(),
          modifiedAt: iso(session.updatedAt),
        },
        ...workerChats,
      ],
      defaultChat: session.chatResource,
    };
  }

  private chatResourceForOpenCode(openCodeId: string): string {
    return `ahp-chat:/${encodeURIComponent(openCodeId)}`;
  }

  private sessionResourceForOpenCode(openCodeId: string): string {
    return `ahp-session:/${encodeURIComponent(openCodeId)}`;
  }

  private createHostSession(
    resource: string,
    openCodeId: string,
    title: string,
    createdAt: number,
    updatedAt: number,
    chatResource?: string,
  ): HostSession {
    const session: HostSession = {
      resource,
      openCodeId,
      chatResource: chatResource ?? this.chatResourceForOpenCode(openCodeId),
      title,
      createdAt,
      updatedAt,
      sessionState: undefined,
      chatState: undefined,
      turnsLoaded: false,
      working: false,
    };
    session.sessionState = this.buildSessionState(session);
    session.chatState = {
      resource: session.chatResource,
      title,
      status: statusIdle(),
      modifiedAt: iso(updatedAt),
      origin: { kind: "user" },
      turns: [],
    };
    this.sessions.set(resource, session);
    this.sessionsByOpenCodeId.set(openCodeId, session);
    this.chatToSession.set(session.chatResource, session);
    return session;
  }

  private async refreshSessions(force: boolean): Promise<void> {
    const now = Date.now();
    if (!force && now - this.sessionsRefreshedAt < 3000) return;
    this.sessionsRefreshedAt = now;
    try {
      const client: any = await this.serverManager.ensureRunning();
      const res: any = await client.session.list();
      const list: any[] = Array.isArray(res?.data) ? res.data : [];
      for (const s of list) {
        if (!s?.id || s?.parentID) continue;
        const openCodeId = String(s.id);
        const existing = this.sessionsByOpenCodeId.get(openCodeId);
        const created = s?.time?.created ?? s?.createdAt ?? Date.now();
        const updated = s?.time?.updated ?? s?.updatedAt ?? created;
        const title = s?.title || existing?.title || "New chat";
        if (existing) {
          const titleChanged = existing.title !== title;
          existing.title = title;
          existing.createdAt = created;
          existing.updatedAt = updated;
          existing.sessionState = this.buildSessionState(existing);
          existing.chatState = {
            ...existing.chatState,
            title,
            modifiedAt: iso(updated),
          };
          if (titleChanged) {
            this.emitSessionAction(existing, {
              type: ActionType.SessionTitleChanged,
              title,
            });
            this.emitSessionAction(existing, {
              type: ActionType.SessionChatUpdated,
              chat: existing.chatResource,
              changes: { title },
            });
            this.notifyRoot("root/sessionSummaryChanged", {
              channel: ROOT_CHANNEL,
              session: existing.resource,
              changes: { title },
            });
          }
        } else {
          const session = this.createHostSession(
            this.sessionResourceForOpenCode(openCodeId),
            openCodeId,
            title,
            created,
            updated,
          );
          this.notifyRoot("root/sessionAdded", {
            channel: ROOT_CHANNEL,
            summary: this.buildSummary(session),
          });
        }
      }
    } catch (error) {
      log.warn("Agent host: session list refresh failed", {
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  private removeSession(session: HostSession): void {
    this.sessions.delete(session.resource);
    this.sessionsByOpenCodeId.delete(session.openCodeId);
    this.chatToSession.delete(session.chatResource);
    this.notifyRoot("root/sessionRemoved", {
      channel: ROOT_CHANNEL,
      session: session.resource,
    });
  }

  private async handleCreateSession(params: any): Promise<null> {
    const resource =
      typeof params.channel === "string" && params.channel.startsWith("ahp-session:/")
        ? params.channel
        : `ahp-session:/${crypto.randomUUID()}`;
    await this.ensureCatalog();
    const client: any = await this.serverManager.ensureRunning();
    const dir = this.resolveWorkingDirectory();
    const created: any = await client.session.create({
      ...(dir ? { directory: dir } : {}),
    });
    if (created?.error) {
      throw new Error(
        typeof created.error === "string"
          ? created.error
          : JSON.stringify(created.error).slice(0, 300),
      );
    }
    const data = created?.data ?? created ?? {};
    const openCodeId = String(data.id ?? "");
    if (!openCodeId) throw new Error("OpenCode did not return a session id");
    const now = Date.now();
    const session = this.createHostSession(
      resource,
      openCodeId,
      data.title || "New chat",
      data?.time?.created ?? now,
      data?.time?.updated ?? now,
      `ahp-chat:/${crypto.randomUUID()}`,
    );
    this.emitSessionAction(session, {
      type: ActionType.SessionTitleChanged,
      title: session.title,
    });
    this.notifyRoot("root/sessionAdded", {
      channel: ROOT_CHANNEL,
      summary: this.buildSummary(session),
    });
    return null;
  }

  private async ensureChatTurnsLoaded(chatResource: string): Promise<void> {
    const session = this.chatToSession.get(chatResource);
    if (!session || session.turnsLoaded) return;
    session.turnsLoaded = true;
    try {
      const turns = await this.loadTurnsFromOpenCodeId(session.openCodeId);
      session.chatState = { ...session.chatState, turns };
    } catch (error) {
      session.turnsLoaded = false;
      log.warn("Agent host: failed to load turns", {
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  private async ensureWorkerTurnsLoaded(worker: WorkerChat): Promise<void> {
    if (worker.turnsLoaded) return;
    worker.turnsLoaded = true;
    try {
      const turns = await this.loadTurnsFromOpenCodeId(worker.openCodeId);
      worker.chatState = { ...worker.chatState, turns };
    } catch (error) {
      worker.turnsLoaded = false;
      log.warn("Agent host: failed to load worker chat turns", {
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  private extractText(parts: any[]): string {
    return parts
      .filter(
        (p) =>
          p?.type === "text" &&
          typeof p.text === "string" &&
          !p.synthetic,
      )
      .map((p) => p.text as string)
      .join("\n")
      .trim();
  }

  private buildHistoricalResponseParts(parts: any[], turnId: string): any[] {
    const responseParts: any[] = [];
    let index = 0;
    for (const part of parts) {
      if (!part || typeof part !== "object") continue;
      const type = String(part.type ?? "").toLowerCase();
      if (type === "text") {
        if (part.synthetic === true) continue;
        const text = typeof part.text === "string" ? part.text : "";
        if (!text.trim()) continue;
        responseParts.push({
          kind: ResponsePartKind.Markdown,
          id: `${turnId}-md-${index}`,
          content: text,
        });
        index += 1;
      } else if (type === "reasoning") {
        const text = firstString(
          part.text,
          part.reasoning,
          part.thought,
          part.thinking,
        );
        if (!text) continue;
        responseParts.push({
          kind: ResponsePartKind.Reasoning,
          id: `${turnId}-rs-${index}`,
          content: text,
        });
        index += 1;
      } else if (type === "tool" || type === "subtask" || type === "agent") {
        const state =
          part.state && typeof part.state === "object" ? part.state : {};
        const toolName = String(
          firstString(part.tool, type === "tool" ? undefined : type) ?? "tool",
        );
        const displayName =
          TOOL_DISPLAY_NAMES[toolName.toLowerCase()] ?? toolName;
        const input =
          state.input ??
          part.input ??
          (type === "subtask" || type === "agent"
            ? {
                description: part.description,
                prompt: part.prompt,
                subagent_type: part.agent ?? part.name,
              }
            : undefined);
        const intention = this.describeToolIntention(
          input,
          state.title,
          part,
        );
        const title = firstString(state.title);
        const invocationMessage = title
          ? title.trim()
          : intention
            ? `${displayName}: ${intention}`
            : displayName;
        const status = String(state.status ?? "").toLowerCase();
        const success = status !== "error";
        const rawOutput =
          state.output ?? state.error ?? part.output ?? part.error;
        const outputText =
          typeof rawOutput === "string"
            ? rawOutput
            : rawOutput != null
              ? safeJson(rawOutput)
              : "";
        const toolCallId = `tc-${String(
          firstString(part.callID, state.callID, part.id) ??
            `${toolName}-${index}`,
        )}`;
        responseParts.push({
          kind: ResponsePartKind.ToolCall,
          toolCall: {
            toolCallId,
            toolName,
            displayName,
            ...(intention ? { intention } : {}),
            status: "completed",
            invocationMessage,
            ...(input !== undefined
              ? {
                  toolInput:
                    typeof input === "string" ? input : safeJson(input),
                }
              : {}),
            confirmed: "not-needed",
            success,
            pastTenseMessage: success
              ? `${displayName} completed`
              : `${displayName} failed`,
            ...(outputText
              ? {
                  content: [
                    { type: "text", text: truncateText(outputText, 30000) },
                  ],
                }
              : {}),
            ...(success
              ? {}
              : {
                  error: {
                    message: truncateText(
                      outputText || `${displayName} failed`,
                      2000,
                    ),
                  },
                }),
          },
        });
        index += 1;
      }
    }
    return responseParts;
  }

  private async loadTurnsFromOpenCodeId(openCodeId: string): Promise<any[]> {
    const client: any = await this.serverManager.ensureRunning();
    const dir = this.resolveWorkingDirectory();
    const res: any = await client.session.messages({
      sessionID: openCodeId,
      ...(dir ? { directory: dir } : {}),
    });
    if (res?.error) {
      const msg = JSON.stringify(res.error).slice(0, 300);
      if (msg.toLowerCase().includes("outputformat")) {
        return [];
      }
      throw new Error(msg);
    }
    const messages: any[] = Array.isArray(res?.data) ? res.data : [];
    const turns: any[] = [];
    let pendingUser: any = null;
    let index = 0;
    const pushTurn = (user: any, assistantParts: any[]) => {
      const id = String(user.id || `turn-${index + 1}`);
      const message: any = {
        text: user.text,
        origin: { kind: "user" },
      };
      if (user.modelId) message.model = { id: user.modelId };
      if (user.agent) message.agent = { uri: `ahp-agent:/${user.agent}` };
      turns.push({
        id,
        startedAt: iso(user.createdAt),
        message,
        responseParts: this.buildHistoricalResponseParts(assistantParts, id),
        usage: undefined,
        state: TurnState.Complete,
      });
      index += 1;
    };
    for (const raw of messages) {
      const info = raw?.info ?? raw ?? {};
      const parts: any[] = Array.isArray(raw?.parts) ? raw.parts : [];
      if (info.role === "user") {
        if (parts.some((p) => p?.type === "compaction")) continue;
        const text = this.extractText(parts);
        if (!text) continue;
        if (pendingUser) pushTurn(pendingUser, []);
        const modelRef = info.model ?? {};
        const modelId =
          modelRef.providerID && modelRef.modelID
            ? `${modelRef.providerID}/${modelRef.modelID}`
            : undefined;
        pendingUser = {
          id: info.id,
          text,
          modelId,
          agent: typeof info.agent === "string" ? info.agent : undefined,
          createdAt: info?.time?.created,
        };
        continue;
      }
      if (info.role === "assistant") {
        if (
          info.summary === true ||
          info.mode === "compaction" ||
          info.agent === "compaction"
        ) {
          continue;
        }
        if (pendingUser) {
          pushTurn(pendingUser, parts);
          pendingUser = null;
        }
      }
    }
    if (pendingUser) pushTurn(pendingUser, []);
    return turns;
  }

  private async buildSnapshot(channel: string): Promise<any> {
    if (channel === ROOT_CHANNEL) {
      await this.ensureCatalog();
      return { resource: ROOT_CHANNEL, state: this.rootState(), fromSeq: this.seq };
    }
    if (channel.startsWith("ahp-session:/")) {
      const session = this.sessions.get(channel);
      if (!session) return undefined;
      return { resource: channel, state: this.buildSessionState(session), fromSeq: this.seq };
    }
    if (this.isChatChannel(channel)) {
      const worker = this.workerChatsByResource.get(channel);
      if (worker) {
        await this.ensureWorkerTurnsLoaded(worker);
        return { resource: channel, state: worker.chatState, fromSeq: this.seq };
      }
      await this.ensureChatTurnsLoaded(channel);
      const session = this.chatToSession.get(channel);
      if (!session) return undefined;
      return { resource: channel, state: session.chatState, fromSeq: this.seq };
    }
    if (channel.startsWith("ahp-resource-watch:/")) {
      const watch = this.watches.get(channel);
      if (!watch) return undefined;
      return {
        resource: channel,
        state: {
          root: watch.root,
          recursive: watch.recursive,
          ...(watch.excludes ? { excludes: watch.excludes } : {}),
        },
        fromSeq: this.seq,
      };
    }
    return undefined;
  }

  private notifyRoot(method: string, params: any): void {
    const payload = { jsonrpc: "2.0", method, params };
    for (const socket of this.subscribers.get(ROOT_CHANNEL) ?? []) {
      this.send(socket, payload);
    }
  }

  private broadcastAction(
    channel: string,
    action: any,
    origin?: { clientId: string; clientSeq: number },
  ): void {
    this.seq += 1;
    const payload = {
      jsonrpc: "2.0",
      method: "action",
      params: {
        channel,
        action,
        serverSeq: this.seq,
        ...(origin ? { origin } : {}),
      },
    };
    for (const socket of this.subscribers.get(channel) ?? []) {
      this.send(socket, payload);
    }
  }

  private emitChatAction(chat: ChatHost, action: any): void {
    try {
      const prev = chat.chatState;
      const next = chatReducer(prev, action);
      chat.chatState = {
        ...next,
        title: chat.title,
        resource: chat.chatResource,
      };
    } catch (error) {
      log.warn("Agent host: chat reducer failed", {
        type: action?.type,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    this.broadcastAction(chat.chatResource, action);
  }

  private emitSessionAction(session: HostSession, action: any): void {
    try {
      session.sessionState = sessionReducer(session.sessionState, action);
    } catch (error) {
      log.warn("Agent host: session reducer failed", {
        type: action?.type,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    this.broadcastAction(session.resource, action);
  }

  private createActiveTurn(
    turnId: string,
    openCodeId: string,
    startedAt: number,
  ): ActiveOpenCodeTurn {
    return {
      turnId,
      openCodeId,
      startedAt,
      assistantMessageIds: new Set<string>(),
      userMessageIds: new Set<string>(),
      textParts: new Map<string, ActiveTurnTextPart>(),
      toolCalls: new Map<string, ActiveTurnToolCall>(),
      emittedResponse: false,
    };
  }

  private findPendingTaskToolCall(
    turn: ActiveOpenCodeTurn | undefined,
  ): ActiveTurnToolCall | undefined {
    if (!turn) return undefined;
    for (const toolCall of turn.toolCalls.values()) {
      if (toolCall.boundChildSessionId) continue;
      if (/^(task|subtask|agent)$/i.test(toolCall.toolName)) {
        return toolCall;
      }
    }
    return undefined;
  }

  private handleServerSessionTitleUpdate(openCodeId: string, rawTitle: string): void {
    const title = rawTitle.trim();
    if (!title) return;
    const worker = this.workerChatsByOpenCodeId.get(openCodeId);
    if (worker) {
      if (worker.title === title) return;
      worker.title = title;
      worker.chatState = { ...worker.chatState, title };
      this.emitSessionAction(worker.parentSession, {
        type: ActionType.SessionChatUpdated,
        chat: worker.chatResource,
        changes: { title },
      });
      return;
    }
    const session = this.sessionsByOpenCodeId.get(openCodeId);
    if (!session || session.title === title) return;
    session.title = title;
    session.chatState = { ...session.chatState, title };
    this.emitSessionAction(session, {
      type: ActionType.SessionTitleChanged,
      title,
    });
    this.emitSessionAction(session, {
      type: ActionType.SessionChatUpdated,
      chat: session.chatResource,
      changes: { title },
    });
    this.notifyRoot("root/sessionSummaryChanged", {
      channel: ROOT_CHANNEL,
      session: session.resource,
      changes: { title },
    });
  }

  private handleChildSessionCreated(info: any): void {
    const childId = firstString(info.id, info.sessionID, info.sessionId);
    const parentId = firstString(info.parentID, info.parentId);
    if (!childId || !parentId) return;
    if (this.workerChatsByOpenCodeId.has(childId)) return;

    const parentSession = this.sessionsByOpenCodeId.get(parentId);
    const parentWorker = this.workerChatsByOpenCodeId.get(parentId);
    const rootSession = parentSession ?? parentWorker?.parentSession;
    if (!rootSession) return;

    const parentChatHost: ChatHost | undefined = parentWorker ?? parentSession;
    if (!parentChatHost) return;

    const parentTurn = this.activeTurnsByOpenCodeId.get(parentId);
    const taskToolCall = this.findPendingTaskToolCall(parentTurn);
    const now = Date.now();
    const title =
      taskToolCall?.description ||
      taskToolCall?.agentType ||
      firstString(info.title) ||
      "Subagent";
    const workerChatResource = this.chatResourceForOpenCode(childId);
    const toolCallId = taskToolCall?.toolCallId ?? `tc-task-${childId}`;
    const origin = {
      kind: "tool",
      chat: parentChatHost.chatResource,
      toolCallId,
    };
    const worker: WorkerChat = {
      parentSession: rootSession,
      chatResource: workerChatResource,
      openCodeId: childId,
      title,
      parentChatResource: parentChatHost.chatResource,
      toolCallId,
      agentName: taskToolCall?.agentType,
      description: taskToolCall?.description,
      startedAt: now,
      turnsLoaded: true,
      working: true,
      chatState: {
        resource: workerChatResource,
        title,
        status: statusBusy(),
        modifiedAt: iso(now),
        origin,
        interactivity: "read-only",
        provider: PROVIDER_ID,
        turns: [],
      },
    };
    this.workerChatsByOpenCodeId.set(childId, worker);
    this.workerChatsByResource.set(workerChatResource, worker);
    if (taskToolCall) {
      taskToolCall.boundChildSessionId = childId;
      this.subagentByToolCallId.set(
        `${parentChatHost.chatResource}:${toolCallId}`,
        worker,
      );
    }
    this.emitSessionAction(rootSession, {
      type: ActionType.SessionChatAdded,
      summary: this.workerSummary(worker),
    });

    if (taskToolCall?.background) {
      const backgroundWorkId = `subagent-${childId}`;
      worker.backgroundWorkId = backgroundWorkId;
      worker.backgroundWorkTarget = parentChatHost;
      this.emitChatAction(parentChatHost, {
        type: ActionType.ChatBackgroundWorkSet,
        work: {
          id: backgroundWorkId,
          kind: "subagent",
          label: title,
          startedAt: iso(now),
          chat: workerChatResource,
        },
      });
    }

    const workerTurn = this.createActiveTurn(
      `worker-${childId}-${now}`,
      childId,
      now,
    );
    this.activeTurnsByOpenCodeId.set(childId, workerTurn);
    const promptText =
      taskToolCall?.taskPrompt ||
      taskToolCall?.intention ||
      taskToolCall?.description ||
      title;
    this.emitChatAction(worker, {
      type: ActionType.ChatTurnStarted,
      turnId: workerTurn.turnId,
      startedAt: iso(now),
      message: { text: promptText, origin: { kind: "tool" } },
    });
    this.emitChatAction(worker, {
      type: ActionType.ChatActivityChanged,
      activity: "Subagent working",
    });
  }

  private finishWorkerTurn(openCodeId: string, errorText?: string): void {
    const worker = this.workerChatsByOpenCodeId.get(openCodeId);
    if (!worker) return;
    const ctx = this.activeTurnsByOpenCodeId.get(openCodeId);
    if (!ctx && !worker.working) return;
    if (ctx) {
      this.activeTurnsByOpenCodeId.delete(openCodeId);
      const failure = errorText ?? ctx.errorText;
      this.finalizeOpenToolCalls(ctx, worker, Boolean(failure), failure);
      this.clearActivity(worker);
      if (failure) {
        this.emitChatAction(worker, {
          type: ActionType.ChatError,
          turnId: ctx.turnId,
          duration: Math.max(0, Date.now() - ctx.startedAt),
          part: {
            kind: ResponsePartKind.Error,
            error: { message: failure },
          },
        });
      } else {
        this.emitChatAction(worker, {
          type: ActionType.ChatTurnComplete,
          turnId: ctx.turnId,
          duration: Math.max(0, Date.now() - ctx.startedAt),
        });
      }
    }
    worker.working = false;
    worker.finishedAt = Date.now();
    this.emitSessionAction(worker.parentSession, {
      type: ActionType.SessionChatUpdated,
      chat: worker.chatResource,
      changes: {
        status: statusIdle(),
        modifiedAt: iso(worker.finishedAt),
        activity: undefined,
      },
    });
    if (worker.backgroundWorkTarget && worker.backgroundWorkId) {
      this.emitChatAction(worker.backgroundWorkTarget, {
        type: ActionType.ChatBackgroundWorkRemoved,
        id: worker.backgroundWorkId,
      });
    }
  }

  private async startEventBridge(): Promise<void> {
    if (this.eventBridgeStarted) return;
    this.eventBridgeStarted = true;
    try {
      const client: any = await this.serverManager.ensureRunning();
      if (typeof client?.event?.subscribe !== "function") {
        this.eventBridgeStarted = false;
        return;
      }
      const dir = this.resolveWorkingDirectory();
      const opts = {
        onSseError: (error: unknown) => {
          debugLog(
            "event bridge sse error",
            error instanceof Error ? error.message : String(error),
          );
        },
      };
      let events: any;
      try {
        events = await client.event.subscribe(dir ? { directory: dir } : {}, opts);
      } catch {
        events = await client.event.subscribe({}, opts);
      }
      const stream = events?.stream;
      if (!stream) {
        this.eventBridgeStarted = false;
        return;
      }
      this.eventBridgeAbort = new AbortController();
      const signal = this.eventBridgeAbort.signal;
      void (async () => {
        try {
          for await (const raw of stream) {
            if (signal.aborted) break;
            try {
              this.handleOpenCodeEvent(raw);
            } catch (error) {
              debugLog(
                "event bridge handler error",
                error instanceof Error ? error.message : String(error),
              );
            }
          }
        } catch (error) {
          if (!signal.aborted) {
            debugLog(
              "event bridge stream error",
              error instanceof Error ? error.message : String(error),
            );
          }
        } finally {
          this.eventBridgeStarted = false;
        }
      })();
    } catch (error) {
      this.eventBridgeStarted = false;
      debugLog(
        "event bridge subscribe failed",
        error instanceof Error ? error.message : String(error),
      );
    }
  }

  private handleOpenCodeEvent(raw: unknown): void {
    const evt = normalizeSdkStreamEvent(raw) as any;
    if (!evt || typeof evt.type !== "string") return;
    const properties =
      evt.properties && typeof evt.properties === "object" ? evt.properties : {};
    const part =
      properties.part && typeof properties.part === "object"
        ? properties.part
        : {};
    const info =
      properties.info && typeof properties.info === "object"
        ? properties.info
        : {};
    if (evt.type === "session.updated") {
      const title = firstString(
        properties.title,
        info.title,
        properties.info?.title,
        properties.session?.title,
      );
      const updatedId = firstString(
        properties.id,
        properties.sessionId,
        properties.sessionID,
        info.id,
        properties.session?.id,
      );
      if (updatedId && title) {
        this.handleServerSessionTitleUpdate(updatedId, title);
      }
      return;
    }
    if (evt.type === "session.created") {
      this.handleChildSessionCreated(info);
      return;
    }
    const sessionId = firstString(
      properties.sessionID,
      properties.sessionId,
      part.sessionID,
      part.sessionId,
      info.sessionID,
      info.sessionId,
      evt.type.startsWith("session.") ? info.id : undefined,
    );
    if (!sessionId) return;
    const worker = this.workerChatsByOpenCodeId.get(sessionId);
    if (worker) {
      if (evt.type === "session.idle" || evt.type === "session.completed") {
        this.finishWorkerTurn(sessionId);
        return;
      }
      if (evt.type === "session.status") {
        const statusRecord =
          (properties.status as Record<string, unknown> | undefined) ??
          (info.status as Record<string, unknown> | undefined);
        const statusValue = String(
          statusRecord?.type ?? statusRecord?.status ?? "",
        ).toLowerCase();
        if (statusValue === "idle") {
          this.finishWorkerTurn(sessionId);
          return;
        }
      }
    }
    const ctx = this.activeTurnsByOpenCodeId.get(sessionId);
    if (!ctx) return;
    const session = this.sessionsByOpenCodeId.get(sessionId);
    const target: ChatHost | undefined = worker ?? session;
    if (!target) return;

    if (evt.type === "message.updated") {
      const messageId = firstString(info.id, properties.messageID, properties.messageId);
      if (!messageId) return;
      const role = String(info.role ?? "").toLowerCase();
      if (role === "user") ctx.userMessageIds.add(messageId);
      else if (role === "assistant") ctx.assistantMessageIds.add(messageId);
      return;
    }

    if (evt.type === "session.error" || evt.type === "error") {
      const errText = this.extractErrorText(properties.error, info.error, properties);
      if (errText) ctx.errorText = errText;
      if (worker) {
        this.finishWorkerTurn(sessionId, errText ?? "Subagent failed");
      }
      return;
    }

    if (
      evt.type === "message.part.updated" ||
      evt.type === "message.part.delta" ||
      evt.type === "message.part.created"
    ) {
      const messageId = firstString(
        part.messageID,
        part.messageId,
        properties.messageID,
        properties.messageId,
      );
      if (messageId && ctx.userMessageIds.has(messageId)) return;
      if (
        messageId &&
        ctx.assistantMessageIds.size > 0 &&
        !ctx.assistantMessageIds.has(messageId)
      ) {
        return;
      }
      this.applyOpenCodePart(ctx, part, properties, target);
    }
  }

  private extractErrorText(...values: unknown[]): string | undefined {
    for (const value of values) {
      if (!value) continue;
      if (typeof value === "string" && value.trim()) return value.trim();
      if (typeof value === "object") {
        const rec = value as any;
        const nested = firstString(
          rec.message,
          rec.data?.message,
          rec.error?.message,
          rec.error?.data?.message,
          rec.name,
        );
        if (nested) return nested;
      }
    }
    return undefined;
  }

  private applyOpenCodePart(
    ctx: ActiveOpenCodeTurn,
    part: any,
    properties: any,
    target: ChatHost,
  ): void {
    if (!part || typeof part !== "object") return;
    const partType = String(part.type ?? "").toLowerCase();
    const partKey = firstString(part.id, properties.partID, properties.partId);

    if (partType === "text" || partType === "reasoning") {
      if (part.synthetic === true) return;
      const isReasoning = partType === "reasoning";
      const key = partKey ?? `${partType}-${ctx.textParts.size}`;
      const snapshot = isReasoning
        ? firstString(part.text, part.reasoning, part.thought, part.thinking)
        : firstString(part.text, part.content);
      const deltaValue = firstString(properties.delta, part.delta);
      let state = ctx.textParts.get(key);
      if (!state) {
        if (!snapshot && !deltaValue) return;
        const ahpPartId = `${isReasoning ? "rs" : "md"}-${key}`;
        const startedAt = iso(Date.now());
        this.emitChatAction(target, {
          type: ActionType.ChatResponsePart,
          turnId: ctx.turnId,
          part: isReasoning
            ? {
                kind: ResponsePartKind.Reasoning,
                id: ahpPartId,
                content: "",
                startedAt,
              }
            : { kind: ResponsePartKind.Markdown, id: ahpPartId, content: "" },
        });
        state = {
          kind: isReasoning ? "reasoning" : "text",
          ahpPartId,
          sentLength: 0,
          ...(isReasoning ? { startedAt } : {}),
        };
        ctx.textParts.set(key, state);
      }
      let delta = "";
      if (typeof snapshot === "string" && snapshot.length > state.sentLength) {
        delta = snapshot.slice(state.sentLength);
        state.sentLength = snapshot.length;
      } else if (typeof deltaValue === "string" && deltaValue.length > 0) {
        delta = deltaValue;
        state.sentLength += deltaValue.length;
      }
      if (delta) {
        if (state.kind === "reasoning") {
          this.emitChatAction(target, {
            type: ActionType.ChatReasoning,
            turnId: ctx.turnId,
            partId: state.ahpPartId,
            content: delta,
            ...(state.startedAt ? { startedAt: state.startedAt } : {}),
          });
        } else {
          this.emitChatAction(target, {
            type: ActionType.ChatDelta,
            turnId: ctx.turnId,
            partId: state.ahpPartId,
            content: delta,
          });
        }
        ctx.emittedResponse = true;
      }
      return;
    }

    const isToolPart =
      partType === "tool" || partType === "subtask" || partType === "agent";
    if (!isToolPart) return;
    const rawState =
      part.state && typeof part.state === "object" ? part.state : {};
    const toolName = String(
      firstString(part.tool, partType === "tool" ? undefined : partType) ?? "tool",
    );
    const status = String(rawState.status ?? "").toLowerCase();
    const callKey = String(
      firstString(part.callID, rawState.callID, part.id) ??
        `${toolName}-${ctx.toolCalls.size}`,
    );
    const toolCallId = `tc-${callKey}`;
    const displayName = TOOL_DISPLAY_NAMES[toolName.toLowerCase()] ?? toolName;
    const input =
      rawState.input ??
      part.input ??
      (partType === "subtask" || partType === "agent"
        ? {
            description: part.description,
            prompt: part.prompt,
            subagent_type: part.agent ?? part.name,
          }
        : undefined);
    const intention = this.describeToolIntention(
      input,
      rawState.title,
      part,
    );
    let toolCall = ctx.toolCalls.get(callKey);
    if (!toolCall) {
      const invocationMessage = firstString(rawState.title)
        ? String(rawState.title).trim()
        : intention
          ? `${displayName}: ${intention}`
          : displayName;
      const inputRecord =
        input && typeof input === "object"
          ? (input as Record<string, unknown>)
          : {};
      const description =
        firstString(inputRecord.description, intention)?.trim() ?? undefined;
      const agentType = firstString(
        inputRecord.subagent_type,
        inputRecord.agent,
        part.agent,
        part.name,
      );
      const taskPrompt = firstString(inputRecord.prompt, part.prompt);
      const background = inputRecord.background === true;
      toolCall = {
        toolCallId,
        toolName,
        displayName,
        ...(intention ? { intention } : {}),
        invocationMessage,
        ready: false,
        completed: false,
        ...(description ? { description } : {}),
        ...(agentType ? { agentType } : {}),
        ...(taskPrompt ? { taskPrompt } : {}),
        ...(background ? { background: true } : {}),
      };
      ctx.toolCalls.set(callKey, toolCall);
      this.emitChatAction(target, {
        type: ActionType.ChatToolCallStart,
        turnId: ctx.turnId,
        toolCallId,
        toolName,
        displayName,
        ...(intention ? { intention } : {}),
      });
      this.emitChatAction(target, {
        type: ActionType.ChatActivityChanged,
        activity: invocationMessage,
      });
    }

    const shouldBeReady =
      status === "running" ||
      status === "completed" ||
      status === "error" ||
      (partType !== "tool" && !status);
    if (shouldBeReady && !toolCall.ready) {
      const toolInput =
        typeof input === "string"
          ? input
          : safeJson(input ?? {});
      this.emitChatAction(target, {
        type: ActionType.ChatToolCallReady,
        turnId: ctx.turnId,
        toolCallId,
        invocationMessage: toolCall.invocationMessage,
        toolInput,
        confirmed: "not-needed",
      });
      toolCall.ready = true;
      ctx.emittedResponse = true;
    }

    if ((status === "completed" || status === "error") && toolCall.ready && !toolCall.completed) {
      const rawOutput = firstString(
        rawState.output,
        rawState.error,
        part.output,
        part.error,
      );
      const rawOutputValue =
        rawState.output ?? rawState.error ?? part.output ?? part.error;
      const outputText = rawOutput
        ? rawOutput
        : rawOutputValue != null
          ? safeJson(rawOutputValue)
          : "";
      const success = status === "completed";
      const workerForTool = this.subagentByToolCallId.get(
        `${target.chatResource}:${toolCallId}`,
      );
      const resultContent: any[] = [];
      if (workerForTool) {
        resultContent.push({
          type: "subagent",
          resource: workerForTool.chatResource,
          title: workerForTool.title,
          ...(workerForTool.agentName
            ? { agentName: workerForTool.agentName }
            : {}),
          ...(workerForTool.description
            ? { description: workerForTool.description }
            : {}),
        });
      }
      if (outputText) {
        resultContent.push({
          type: "text",
          text: truncateText(outputText, 30000),
        });
      }
      this.emitChatAction(target, {
        type: ActionType.ChatToolCallComplete,
        turnId: ctx.turnId,
        toolCallId,
        result: {
          success,
          pastTenseMessage: success
            ? `${displayName} completed`
            : `${displayName} failed`,
          ...(resultContent.length > 0 ? { content: resultContent } : {}),
          ...(success
            ? {}
            : {
                error: {
                  message: truncateText(
                    outputText || `${displayName} failed`,
                    2000,
                  ),
                },
              }),
        },
      });
      toolCall.completed = true;
      ctx.emittedResponse = true;
    }
  }

  private describeToolIntention(
    input: unknown,
    stateTitle: unknown,
    part: any,
  ): string | undefined {
    const rec =
      input && typeof input === "object" ? (input as Record<string, unknown>) : {};
    const raw = firstString(
      rec.description,
      rec.filePath,
      rec.path,
      rec.command,
      rec.pattern,
      rec.query,
      rec.url,
      rec.title,
      stateTitle,
      part.description,
      part.agent,
      part.name,
      part.prompt,
    );
    if (!raw) return undefined;
    return raw.replace(/\s+/g, " ").trim().slice(0, 200);
  }

  private finalizeOpenToolCalls(
    ctx: ActiveOpenCodeTurn,
    chat: ChatHost,
    failed: boolean,
    errorMessage?: string,
  ): void {
    for (const toolCall of ctx.toolCalls.values()) {
      if (toolCall.completed) continue;
      if (!toolCall.ready) {
        this.emitChatAction(chat, {
          type: ActionType.ChatToolCallReady,
          turnId: ctx.turnId,
          toolCallId: toolCall.toolCallId,
          invocationMessage: toolCall.invocationMessage,
          toolInput: "",
          confirmed: "not-needed",
        });
        toolCall.ready = true;
      }
      this.emitChatAction(chat, {
        type: ActionType.ChatToolCallComplete,
        turnId: ctx.turnId,
        toolCallId: toolCall.toolCallId,
        result: {
          success: !failed,
          pastTenseMessage: failed
            ? `${toolCall.displayName} interrupted`
            : `${toolCall.displayName} completed`,
          ...(failed
            ? {
                error: {
                  message: errorMessage || `${toolCall.displayName} interrupted`,
                },
              }
            : {}),
        },
      });
      toolCall.completed = true;
    }
    if (ctx.toolCalls.size > 0) ctx.emittedResponse = true;
  }

  private clearActivity(chat: ChatHost): void {
    this.emitChatAction(chat, { type: ActionType.ChatActivityChanged });
  }

  private async handleTurnStarted(
    socket: WebSocket,
    channel: string,
    action: any,
    clientId: string,
    clientSeq: number,
  ): Promise<void> {
    const session = this.chatToSession.get(channel);
    if (!session) return;
    // Apply + echo the client's write-ahead action with its origin.
    try {
      session.chatState = chatReducer(session.chatState, action);
    } catch {
      // ignore reducer issues
    }
    this.broadcastAction(channel, action, { clientId, clientSeq });

    if (session.working) {
      // Reject a second concurrent turn.
      this.emitChatAction(session, {
        type: ActionType.ChatError,
        turnId: action.turnId,
        duration: 0,
        part: {
          kind: ResponsePartKind.Error,
          error: { message: "OpenCode is already working on this session." },
        },
      });
      return;
    }

    const turnId = String(action.turnId ?? `turn-${Date.now()}`);
    const message = action.message ?? {};
    const promptText = typeof message.text === "string" ? message.text.trim() : "";
    if (!promptText) {
      this.emitChatAction(session, {
        type: ActionType.ChatTurnComplete,
        turnId,
        duration: 0,
      });
      return;
    }

    const modelId =
      typeof message?.model?.id === "string" && message.model.id.trim()
        ? message.model.id.trim()
        : this.defaultModelId;
    const parsedModel =
      this.parseModelRef(modelId) ?? this.parseModelRef(this.defaultModelId);
    let agent = "build";
    if (typeof message?.agent?.uri === "string") {
      const raw = message.agent.uri.split(":/").pop() ?? "";
      const candidate = decodeURIComponent(raw).replace(/^\/+/, "");
      if (candidate) agent = candidate;
    }

    session.working = true;
    session.sessionState = this.buildSessionState(session);
    session.chatState = {
      ...session.chatState,
      status: statusBusy(),
    };
    const startedAt = Date.now();
    const activeTurn = this.createActiveTurn(turnId, session.openCodeId, startedAt);
    this.activeTurnsByOpenCodeId.set(session.openCodeId, activeTurn);

    const run = async () => {
      try {
        await this.startEventBridge();
        const client: any = await this.serverManager.ensureRunning();
        const dir = this.resolveWorkingDirectory();
        const promptArgs: any = {
          sessionID: session.openCodeId,
          agent,
          parts: [{ type: "text", text: promptText }],
          ...(dir ? { directory: dir } : {}),
          ...(parsedModel
            ? {
                model: {
                  providerID: parsedModel.providerID,
                  modelID: parsedModel.modelID,
                },
              }
            : {}),
        };
        let response: any;
        if (typeof client.session?.prompt === "function") {
          response = await client.session.prompt(promptArgs);
        } else {
          response = await client.session.promptAsync(promptArgs);
        }
        if (response?.error) {
          throw new Error(
            typeof response.error === "string"
              ? response.error
              : JSON.stringify(response.error).slice(0, 400),
          );
        }
        const data = response?.data ?? response ?? {};
        const parts: any[] = Array.isArray(data.parts) ? data.parts : [];
        for (const part of parts) {
          this.applyOpenCodePart(activeTurn, part, {}, session);
        }
        let text = this.extractText(parts);
        if (
          !activeTurn.emittedResponse &&
          activeTurn.errorText
        ) {
          throw new Error(activeTurn.errorText);
        }
        if (!text && typeof data?.info?.error?.data?.message === "string") {
          throw new Error(data.info.error.data.message);
        }
        if (!text && typeof data?.info?.content === "string") {
          text = data.info.content;
        }

        if (!activeTurn.emittedResponse && text) {
          const partId = `part-${turnId}`;
          this.emitChatAction(session, {
            type: ActionType.ChatResponsePart,
            turnId,
            part: { kind: ResponsePartKind.Markdown, id: partId, content: "" },
          });
          this.emitChatAction(session, {
            type: ActionType.ChatDelta,
            turnId,
            partId,
            content: text,
          });
          activeTurn.emittedResponse = true;
        }
        this.finalizeOpenToolCalls(activeTurn, session, false);
        this.clearActivity(session);
        this.emitChatAction(session, {
          type: ActionType.ChatTurnComplete,
          turnId,
          duration: Math.max(0, Date.now() - startedAt),
        });
      } catch (error) {
        const errText = error instanceof Error ? error.message : String(error);
        this.finalizeOpenToolCalls(activeTurn, session, true, errText);
        this.clearActivity(session);
        this.emitChatAction(session, {
          type: ActionType.ChatError,
          turnId,
          duration: Math.max(0, Date.now() - startedAt),
          part: {
            kind: ResponsePartKind.Error,
            error: { message: errText },
          },
        });
      } finally {
        if (this.activeTurnsByOpenCodeId.get(session.openCodeId) === activeTurn) {
          this.activeTurnsByOpenCodeId.delete(session.openCodeId);
        }
        session.working = false;
        session.updatedAt = Date.now();
        session.sessionState = this.buildSessionState(session);
        session.chatState = {
          ...session.chatState,
          status: statusIdle(),
          modifiedAt: iso(session.updatedAt),
        };
      }
    };
    void run();
  }

  dispose(): void {
    this.disposed = true;
    try {
      this.eventBridgeAbort?.abort();
    } catch {
      // ignore
    }
    this.eventBridgeAbort = undefined;
    this.eventBridgeStarted = false;
    this.activeTurnsByOpenCodeId.clear();
    this.workerChatsByOpenCodeId.clear();
    this.workerChatsByResource.clear();
    this.subagentByToolCallId.clear();
    try {
      this.registration?.dispose();
    } catch {
      // ignore
    }
    for (const socket of this.connections.keys()) {
      try {
        socket.close();
      } catch {
        // ignore
      }
    }
    this.connections.clear();
    this.subscribers.clear();
    if (this.ownsServer) {
      try {
        this.wss?.close();
      } catch {
        // ignore
      }
    }
    this.wss = undefined;
    for (const disposable of this.disposables.splice(0)) {
      try {
        disposable.dispose();
      } catch {
        // ignore
      }
    }
  }
}
