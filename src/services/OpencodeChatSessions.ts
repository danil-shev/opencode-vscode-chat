// eslint-disable-next-line @typescript-eslint/triple-slash-reference
/// <reference path="../types/proposals/vscode.proposed.chatParticipantPrivate.d.ts" />
// eslint-disable-next-line @typescript-eslint/triple-slash-reference
/// <reference path="../types/proposals/vscode.proposed.chatSessionsProvider.d.ts" />
import * as vscode from "vscode";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { OpencodeServerManager } from "./OpencodeServerManager";
import { createLogger } from "../utils/Logger";
import { LoggingCategories } from "../utils/LoggingSchema";

const log = createLogger(LoggingCategories.SERVER_MANAGER);

const DEBUG_LOG_PATH = path.join(os.tmpdir(), "opencode-chat-sessions-debug.log");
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

export const OPENCODE_CHAT_SESSION_TYPE = "opencode-chat";
export const OPENCODE_CHAT_PARTICIPANT_ID = "opencode.chat";

type ChatModelOption = {
  providerID: string;
  modelID: string;
  name: string;
  providerName: string;
};

type ChatAgentOption = {
  id: string;
  name: string;
};

type ChatCatalog = {
  models: ChatModelOption[];
  agents: ChatAgentOption[];
  defaultModelId: string;
  defaultAgent: string;
};

/**
 * Registers OpenCode as a native VS Code chat session provider ("agent") so it
 * appears next to Copilot / Claude / Codex in the Chat view, with model and
 * agent pickers. Sessions are backed by the shared OpenCode server.
 */
export class OpencodeChatSessions implements vscode.Disposable {
  private disposables: vscode.Disposable[] = [];
  private controller: any;
  private catalog: ChatCatalog | undefined;
  private sessionOptions = new Map<string, Record<string, string>>();
  private refreshRetryCount = 0;
  private refreshRetryTimer: NodeJS.Timeout | null = null;
  private disposed = false;

  constructor(private readonly serverManager: OpencodeServerManager) {}

  async register(): Promise<void> {
    try {
      debugLog("register:start", { apiKeys: Object.keys((vscode as any).chat ?? {}) });
      const chatApi: any = (vscode as any).chat;
      if (!chatApi || typeof chatApi.createChatSessionItemController !== "function") {
        debugLog("register:no chatSessionsProvider API", {
          hasChat: Boolean(chatApi),
          keys: Object.keys(chatApi ?? {}),
        });
        log.warn("Native chat sessions API is not available in this VS Code build");
        return;
      }
      if (typeof chatApi.createChatParticipant !== "function") {
        debugLog("register:no createChatParticipant");
        log.warn("chat.createChatParticipant is not available");
        return;
      }

      // Static `contributes.chatParticipants` is deprecated; use a dynamic
      // participant for the chat sessions provider instead.
      const participant: any =
        typeof chatApi.createDynamicChatParticipant === "function"
          ? chatApi.createDynamicChatParticipant(
              OPENCODE_CHAT_PARTICIPANT_ID,
              {
                name: "OpenCode",
                publisherName: "danil-shev",
                description: "OpenCode coding agent",
                fullName: "OpenCode",
              },
              async () => undefined,
            )
          : chatApi.createChatParticipant(
              OPENCODE_CHAT_PARTICIPANT_ID,
              async () => undefined,
            );
      debugLog("register:participant created", OPENCODE_CHAT_PARTICIPANT_ID);
      participant.iconPath = new vscode.ThemeIcon("comment-discussion");
      this.disposables.push(participant);

      const controller: any = chatApi.createChatSessionItemController(
        OPENCODE_CHAT_SESSION_TYPE,
        async () => {
          await this.refreshItems();
        },
      );
      controller.newChatSessionItemHandler = async (context: any) =>
        this.createNewSession(context);
      controller.getChatSessionInputState = async (
        sessionResource: vscode.Uri | undefined,
        context: any,
      ) => {
        await this.ensureCatalog();
        const stored = this.sessionOptions.get(this.resourceKey(sessionResource));
        return controller.createChatSessionInputState(
          this.buildOptionGroups(context?.previousInputState, stored),
        );
      };
      this.controller = controller;
      this.disposables.push(controller);
      debugLog("register:controller created", OPENCODE_CHAT_SESSION_TYPE);

      const contentProvider = {
        provideChatSessionContent: async (resource: vscode.Uri, _token: any) =>
          this.provideContent(resource),
        provideHandleOptionsChange: (
          resource: vscode.Uri,
          updates: ReadonlyArray<{ optionId?: string; value?: string }>,
        ) => {
          const key = this.resourceKey(resource);
          const current = this.sessionOptions.get(key) ?? {};
          for (const update of updates) {
            if (update?.optionId && typeof update.value === "string") {
              current[update.optionId] = update.value;
            }
          }
          this.sessionOptions.set(key, current);
        },
      };
      const registration: any = chatApi.registerChatSessionContentProvider(
        OPENCODE_CHAT_SESSION_TYPE,
        contentProvider,
        participant,
        { supportsInterruptions: true },
      );
      this.disposables.push(registration);
      debugLog("register:provider registered", OPENCODE_CHAT_SESSION_TYPE);

      void this.refreshItems();
    } catch (error) {
      debugLog(
        "register:error",
        error instanceof Error ? error.message : String(error),
        error instanceof Error ? error.stack : "",
      );
      throw error;
    }
  }

  private resourceKey(resource: vscode.Uri | undefined): string {
    return resource?.toString() ?? "";
  }

  private makeResource(sessionId: string): vscode.Uri {
    return vscode.Uri.parse(
      `${OPENCODE_CHAT_SESSION_TYPE}://session/${encodeURIComponent(sessionId)}`,
    );
  }

  private sessionIdFromResource(resource: vscode.Uri | undefined): string | undefined {
    if (!resource) return undefined;
    const raw = (resource.path || "")
      .replace(/^\/+/, "")
      .replace(/^session\//, "");
    if (!raw || raw === "new") return undefined;
    const last = raw.split("/").pop() || raw;
    try {
      return decodeURIComponent(last);
    } catch {
      return last;
    }
  }

  private parseModelRef(
    value: unknown,
  ): { providerID: string; modelID: string } | undefined {
    if (typeof value !== "string") return undefined;
    const trimmed = value.trim();
    const slash = trimmed.indexOf("/");
    if (slash <= 0 || slash === trimmed.length - 1) return undefined;
    return {
      providerID: trimmed.slice(0, slash),
      modelID: trimmed.slice(slash + 1),
    };
  }

  private async ensureCatalog(): Promise<void> {
    if (this.catalog) return;
    const catalog: ChatCatalog = {
      models: [],
      agents: [
        { id: "build", name: "Build" },
        { id: "plan", name: "Plan" },
      ],
      defaultModelId: "opencode/big-pickle",
      defaultAgent: "build",
    };

    try {
      const client: any = await this.serverManager.ensureRunning();
      try {
        const pl: any = await client.provider.list();
        const data = pl?.data ?? pl ?? {};
        const connected: string[] = Array.isArray(data.connected)
          ? data.connected
          : [];
        const providers: any[] = Array.isArray(data.all)
          ? data.all
          : Array.isArray(data.providers)
            ? data.providers
            : [];
        const selected = providers.filter(
          (p) => connected.length === 0 || connected.includes(p?.id),
        );
        for (const p of selected) {
          const providerID = p?.id;
          if (!providerID || !p?.models) continue;
          const providerName = p?.name ?? providerID;
          for (const [modelID, model] of Object.entries(p.models)) {
            catalog.models.push({
              providerID,
              modelID,
              name: (model as any)?.name ?? modelID,
              providerName,
            });
          }
        }
      } catch (error) {
        log.warn("Failed to read provider models for native chat", {
          error: error instanceof Error ? error.message : String(error),
        });
      }

      try {
        const cfg: any = await client.config.get();
        const cfgData = cfg?.data ?? cfg;
        const rawModel = cfgData?.model ?? cfgData?.agent?.build?.model;
        const parsed = this.parseModelRef(rawModel);
        if (parsed) {
          catalog.defaultModelId = `${parsed.providerID}/${parsed.modelID}`;
        }
      } catch {
        // ignore
      }

      try {
        const agentsRes: any = await (client as any).app.agents?.();
        const list: any[] = Array.isArray(agentsRes?.data) ? agentsRes.data : [];
        const primary = list
          .filter(
            (a) =>
              a?.name &&
              (a.mode === "primary" || a.mode === "all") &&
              !["compaction", "title", "summary"].includes(a.name),
          )
          .map((a) => ({
            id: String(a.name),
            name: String(a.name).charAt(0).toUpperCase() + String(a.name).slice(1),
          }));
        if (primary.length > 0) {
          catalog.agents = primary;
        }
      } catch {
        // ignore
      }
    } catch (error) {
      log.warn("Failed to load OpenCode catalog for native chat", {
        error: error instanceof Error ? error.message : String(error),
      });
    }

    if (catalog.models.length === 0) {
      catalog.models.push({
        providerID: "opencode",
        modelID: "big-pickle",
        name: "Big Pickle",
        providerName: "OpenCode",
      });
    }
    if (
      !catalog.models.some(
        (m) => `${m.providerID}/${m.modelID}` === catalog.defaultModelId,
      )
    ) {
      catalog.defaultModelId = `${catalog.models[0].providerID}/${catalog.models[0].modelID}`;
    }
    if (!catalog.agents.some((a) => a.id === catalog.defaultAgent)) {
      catalog.defaultAgent = catalog.agents[0]?.id ?? "build";
    }
    this.catalog = catalog;
  }

  private buildOptionGroups(
    previousInputState?: any,
    storedOptions?: Record<string, string>,
  ): any[] {
    const catalog = this.catalog!;
    const previousSelected = (groupId: string): string | undefined => {
      const groups: any[] = previousInputState?.groups ?? [];
      const group = groups.find((g) => g?.id === groupId);
      const id = group?.selected?.id;
      if (typeof id === "string" && id) return id;
      return storedOptions?.[groupId];
    };

    const modelItems = catalog.models.map((m) => {
      const id = `${m.providerID}/${m.modelID}`;
      return {
        id,
        name: `${m.name} (${m.providerName})`,
        description: id,
        default: id === catalog.defaultModelId,
      };
    });
    const modelSelectedId = previousSelected("model") ?? catalog.defaultModelId;
    const modelSelected =
      modelItems.find((i) => i.id === modelSelectedId) ??
      modelItems.find((i) => i.default) ??
      modelItems[0];

    const agentItems = catalog.agents.map((a) => ({
      id: a.id,
      name: a.name,
      default: a.id === catalog.defaultAgent,
    }));
    const agentSelectedId = previousSelected("agent") ?? catalog.defaultAgent;
    const agentSelected =
      agentItems.find((i) => i.id === agentSelectedId) ?? agentItems[0];

    return [
      { id: "model", name: "Model", items: modelItems, selected: modelSelected },
      { id: "agent", name: "Agent", items: agentItems, selected: agentSelected },
    ];
  }

  private createItem(session: any): any {
    const id = String(session?.id ?? "");
    if (!id) return undefined;
    const resource = this.makeResource(id);
    const label = session?.title || "New chat";
    const item = this.controller.createChatSessionItem(resource, label);
    item.tooltip = label;
    const created = session?.time?.created ?? session?.createdAt ?? Date.now();
    const updated = session?.time?.updated ?? session?.updatedAt ?? created;
    item.timing = {
      created,
      lastRequestStarted: updated,
      lastRequestEnded: updated,
    };
    return item;
  }

  private async refreshItems(): Promise<void> {
    if (!this.controller) return;
    try {
      const client: any = await this.serverManager.ensureRunning();
      const res: any = await client.session.list();
      const sessions: any[] = Array.isArray(res?.data) ? res.data : [];
      const items = sessions
        .filter((s) => !s?.parentID)
        .sort(
          (a, b) =>
            (b?.time?.updated ?? b?.updatedAt ?? b?.createdAt ?? 0) -
            (a?.time?.updated ?? a?.updatedAt ?? a?.createdAt ?? 0),
        )
        .map((s) => this.createItem(s))
        .filter(Boolean);
      this.controller.items.replace(items);
      this.refreshRetryCount = 0;
    } catch (error) {
      log.warn("Failed to refresh native chat session items", {
        error: error instanceof Error ? error.message : String(error),
      });
      if (!this.disposed && this.refreshRetryCount < 5) {
        this.refreshRetryCount += 1;
        const delayMs = Math.min(10_000, 1_500 * this.refreshRetryCount);
        if (this.refreshRetryTimer) clearTimeout(this.refreshRetryTimer);
        this.refreshRetryTimer = setTimeout(() => {
          this.refreshRetryTimer = null;
          void this.refreshItems();
        }, delayMs);
        if (typeof (this.refreshRetryTimer as any).unref === "function") {
          (this.refreshRetryTimer as any).unref();
        }
      }
    }
  }

  private async createNewSession(context: any): Promise<any> {
    const client: any = await this.serverManager.ensureRunning();
    const dir = this.serverManager.getWorkspaceDirectory();
    const created: any = await client.session.create({
      ...(dir ? { directory: dir } : {}),
    });
    const session = created?.data ?? created;
    const id = session?.id;
    if (!id) throw new Error("OpenCode did not return a session id");
    await this.ensureCatalog();
    const options: Record<string, string> = {};
    const groups: any[] = context?.inputState?.groups ?? [];
    for (const group of groups) {
      if (group?.id && group?.selected?.id) {
        options[group.id] = String(group.selected.id);
      }
    }
    this.sessionOptions.set(
      this.resourceKey(this.makeResource(String(id))),
      options,
    );
    return this.createItem({
      ...session,
      id,
      title: session?.title || "New chat",
    });
  }

  private async provideContent(resource: vscode.Uri): Promise<any> {
    await this.ensureCatalog();
    const catalog = this.catalog!;
    const sessionId = this.sessionIdFromResource(resource);
    const key = this.resourceKey(resource);
    const history: any[] = [];
    const options: Record<string, string> = {
      model: catalog.defaultModelId,
      agent: catalog.defaultAgent,
      ...(this.sessionOptions.get(key) ?? {}),
    };

    if (sessionId) {
      try {
        const client: any = await this.serverManager.ensureRunning();
        const res: any = await client.session.messages({ sessionID: sessionId });
        const rawMessages: any[] = Array.isArray(res?.data) ? res.data : [];
        const RequestTurn2 = (vscode as any).ChatRequestTurn2;
        const ResponseTurn2 = (vscode as any).ChatResponseTurn2;
        for (const raw of rawMessages) {
          const info = raw?.info ?? raw ?? {};
          const parts: any[] = Array.isArray(raw?.parts) ? raw.parts : [];
          if (
            info.role === "assistant" &&
            (info.summary === true ||
              info.mode === "compaction" ||
              info.agent === "compaction")
          ) {
            continue;
          }
          if (info.role === "user" && parts.some((p) => p?.type === "compaction")) {
            continue;
          }
          const text = parts
            .filter(
              (p) =>
                p?.type === "text" &&
                typeof p.text === "string" &&
                !p.synthetic,
            )
            .map((p) => p.text as string)
            .join("\n")
            .trim();
          if (!text) continue;
          if (info.role === "user") {
            const modelRef = info.model ?? {};
            const modelId =
              modelRef.providerID && modelRef.modelID
                ? `${modelRef.providerID}/${modelRef.modelID}`
                : undefined;
            if (modelId) options.model = modelId;
            if (typeof info.agent === "string" && info.agent) {
              options.agent = info.agent;
            }
            history.push(
              new RequestTurn2(
                text,
                undefined,
                [],
                "opencode",
                [],
                undefined,
                info.id,
                modelId,
                undefined,
              ),
            );
          } else if (info.role === "assistant") {
            history.push(
              new ResponseTurn2(
                [new vscode.ChatResponseMarkdownPart(text)],
                { metadata: {} },
                "opencode",
              ),
            );
          }
        }
      } catch (error) {
        log.warn("Failed to load OpenCode transcript for native chat", {
          error: error instanceof Error ? error.message : String(error),
        });
      }
    }

    if (
      !catalog.models.some(
        (m) => `${m.providerID}/${m.modelID}` === options.model,
      )
    ) {
      options.model = catalog.defaultModelId;
    }
    if (!catalog.agents.some((a) => a.id === options.agent)) {
      options.agent = catalog.defaultAgent;
    }
    this.sessionOptions.set(key, { ...options });

    return {
      history,
      options,
      requestHandler: async (
        request: vscode.ChatRequest,
        context: any,
        stream: vscode.ChatResponseStream,
        _token: vscode.CancellationToken,
      ) => this.handleRequest(sessionId, resource, request, context, stream),
    };
  }

  private async handleRequest(
    sessionId: string | undefined,
    resource: vscode.Uri,
    request: vscode.ChatRequest,
    context: any,
    stream: vscode.ChatResponseStream,
  ): Promise<any> {
    await this.ensureCatalog();
    const catalog = this.catalog!;
    if (!sessionId) {
      throw new Error("OpenCode session is not ready");
    }
    const key = this.resourceKey(resource);
    const stored = this.sessionOptions.get(key) ?? {};
    const groups: any[] = context?.chatSessionContext?.inputState?.groups ?? [];
    const selectedFromGroups = (id: string): string | undefined => {
      const group = groups.find((g) => g?.id === id);
      return typeof group?.selected?.id === "string"
        ? group.selected.id
        : undefined;
    };
    const modelOptionId =
      selectedFromGroups("model") ?? stored.model ?? catalog.defaultModelId;
    const agent =
      selectedFromGroups("agent") ?? stored.agent ?? catalog.defaultAgent;
    const parsed =
      this.parseModelRef(modelOptionId) ?? this.parseModelRef(catalog.defaultModelId)!;
    const prompt = typeof request.prompt === "string" ? request.prompt.trim() : "";
    if (!prompt) return { metadata: {} };

    const client: any = await this.serverManager.ensureRunning();
    const dir = this.serverManager.getWorkspaceDirectory();
    const response: any = await client.session.prompt({
      sessionID: sessionId,
      ...(dir ? { directory: dir } : {}),
      agent,
      model: { providerID: parsed.providerID, modelID: parsed.modelID },
      parts: [{ type: "text", text: prompt }],
    });
    if (response?.error) {
      throw new Error(
        typeof response.error === "string"
          ? response.error
          : JSON.stringify(response.error).slice(0, 400),
      );
    }
    const data = response?.data ?? response;
    const parts: any[] = Array.isArray(data?.parts) ? data.parts : [];
    let text = parts
      .filter(
        (p) => p?.type === "text" && typeof p.text === "string" && !p.synthetic,
      )
      .map((p) => p.text as string)
      .join("\n")
      .trim();
    if (!text && typeof data?.info?.error?.data?.message === "string") {
      text = `Error: ${data.info.error.data.message}`;
    }
    stream.markdown(text || "_(empty response)_");
    this.sessionOptions.set(key, {
      ...stored,
      model: `${parsed.providerID}/${parsed.modelID}`,
      agent,
    });
    return { metadata: {} };
  }

  dispose(): void {
    this.disposed = true;
    if (this.refreshRetryTimer) {
      clearTimeout(this.refreshRetryTimer);
      this.refreshRetryTimer = null;
    }
    for (const disposable of this.disposables.splice(0)) {
      try {
        disposable.dispose();
      } catch {
        // ignore
      }
    }
  }
}
