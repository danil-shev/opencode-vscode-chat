import * as vscode from "vscode";
import * as crypto from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { WebSocketServer, WebSocket } from "ws";
import {
  ActionType,
  chatReducer,
  ResponsePartKind,
  TurnState,
} from "@microsoft/agent-host-protocol";
import type { OpencodeServerManager } from "./OpencodeServerManager";
import { createLogger } from "../utils/Logger";
import { LoggingCategories } from "../utils/LoggingSchema";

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
          await this.ensureChatTurnsLoaded(channel);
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
          existing.title = title;
          existing.createdAt = created;
          existing.updatedAt = updated;
          existing.sessionState = this.buildSessionState(existing);
          existing.chatState = {
            ...existing.chatState,
            title,
            modifiedAt: iso(updated),
          };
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
      title: "New chat",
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
      const turns = await this.loadTurnsFromOpenCode(session);
      session.chatState = { ...session.chatState, turns };
    } catch (error) {
      session.turnsLoaded = false;
      log.warn("Agent host: failed to load turns", {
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

  private async loadTurnsFromOpenCode(session: HostSession): Promise<any[]> {
    const client: any = await this.serverManager.ensureRunning();
    const dir = this.resolveWorkingDirectory();
    const res: any = await client.session.messages({
      sessionID: session.openCodeId,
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
    const pushTurn = (user: any, assistantText: string) => {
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
        responseParts: assistantText
          ? [{ kind: ResponsePartKind.Markdown, id: `${id}-md`, content: assistantText }]
          : [],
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
        if (pendingUser) pushTurn(pendingUser, "");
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
        const text = this.extractText(parts);
        if (pendingUser) {
          pushTurn(pendingUser, text);
          pendingUser = null;
        }
      }
    }
    if (pendingUser) pushTurn(pendingUser, "");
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

  private emitChatAction(session: HostSession, action: any): void {
    try {
      const prev = session.chatState;
      const next = chatReducer(prev, action);
      session.chatState = {
        ...next,
        title: session.title,
        resource: session.chatResource,
      };
    } catch (error) {
      log.warn("Agent host: chat reducer failed", {
        type: action?.type,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    this.broadcastAction(session.chatResource, action);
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

    const run = async () => {
      try {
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
        let text = this.extractText(parts);
        if (!text && typeof data?.info?.error?.data?.message === "string") {
          throw new Error(data.info.error.data.message);
        }
        if (!text && typeof data?.info?.content === "string") {
          text = data.info.content;
        }

        const partId = `part-${turnId}`;
        this.emitChatAction(session, {
          type: ActionType.ChatResponsePart,
          turnId,
          part: { kind: ResponsePartKind.Markdown, id: partId, content: "" },
        });
        if (text) {
          this.emitChatAction(session, {
            type: ActionType.ChatDelta,
            turnId,
            partId,
            content: text,
          });
        }
        this.emitChatAction(session, {
          type: ActionType.ChatTurnComplete,
          turnId,
          duration: Math.max(0, Date.now() - startedAt),
        });
      } catch (error) {
        const errText = error instanceof Error ? error.message : String(error);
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
