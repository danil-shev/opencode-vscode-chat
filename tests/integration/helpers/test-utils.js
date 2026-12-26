export class InMemoryMemento {
  constructor() {
    this.store = new Map();
  }

  get(key, defaultValue) {
    if (this.store.has(key)) return this.store.get(key);
    return defaultValue;
  }

  get keys() {
    return [...this.store.keys()];
  }

  async update(key, value) {
    if (value === undefined) {
      this.store.delete(key);
    } else {
      this.store.set(key, value);
    }
  }
}

export const Uri = {
  file(path) {
    return { scheme: "file", fsPath: path, path, toString: () => `file://${path}` };
  },
  parse(value) {
    return { scheme: String(value).split(":")[0], path: String(value), fsPath: String(value), toString: () => String(value) };
  },
  joinPath(base, ...parts) {
    const path = [base?.path ?? "", ...parts].join("/").replace(/\/+/g, "/");
    return { scheme: base?.scheme ?? "file", path, fsPath: path, toString: () => `file://${path}` };
  },
};

export const workspace = {
  workspaceFolders: [],
  getConfiguration: () => ({
    get: (_key, defaultValue) => defaultValue,
    update: async () => undefined,
  }),
};

export function createTestLogger() {
  const entries = [];
  let flowCounter = 0;
  const activeFlows = new Map();
  const logger = {
    error: (message, context) => entries.push({ level: "error", message, context }),
    warn: (message, context) => entries.push({ level: "warn", message, context }),
    info: (message, context) => entries.push({ level: "info", message, context }),
    debug: (message, context) => entries.push({ level: "debug", message, context }),
    aiRequest: () => {},
    aiResponse: () => {},
    aiStreamEvent: () => {},
    tokenUsage: () => {},
    serverEvent: () => {},
    sessionEvent: () => {},
    startFeatureFlow: (name, meta) => {
      const id = `flow-${++flowCounter}`;
      activeFlows.set(id, { name, ...meta });
      return id;
    },
    endFeatureFlow: (id) => {
      activeFlows.delete(id);
    },
    getActiveFeatureFlow: () => {
      const first = activeFlows.entries().next();
      if (first.done) return undefined;
      return { correlationId: first.value[0], ...first.value[1] };
    },
    featureStep: () => {},
    logStateChange: () => {},
    performance: (label, durationMs, meta) =>
      entries.push({ level: "performance", message: label, context: { durationMs, ...meta } }),
    getEntries: () => entries,
    getEntriesByLevel: (level) => entries.filter((entry) => entry.level === level),
    clear: () => {
      entries.length = 0;
      activeFlows.clear();
      flowCounter = 0;
    },
  };
  return logger;
}

export function createTestMemento() {
  return new InMemoryMemento();
}

export function firstNonEmptyString(...values) {
  for (const value of values) {
    if (typeof value === "string" && value.trim() !== "") return value;
  }
  return undefined;
}

export function captureMessages() {
  const messages = [];
  const postMessage = (message) => {
    messages.push(message);
  };
  return {
    postMessage,
    getMessages: () => [...messages],
    getLastMessage: () => messages[messages.length - 1],
    getMessagesByType: (type) => messages.filter((message) => message?.type === type),
    clear: () => {
      messages.length = 0;
    },
  };
}

export async function waitFor(predicate, timeoutMs = 2000) {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) {
      throw new Error(`waitFor timed out after ${timeoutMs}ms`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

export function createOpencodeClientStub(overrides) {
  const defaultClient = {
    session: {
      create: async () => ({ data: { id: "test-session-1" } }),
      list: async () => ({ data: [] }),
      get: async (id) => ({ data: { id, title: "Test Session" } }),
      update: async () => ({ data: {} }),
      delete: async () => ({ data: {} }),
      messages: async () => ({ data: [] }),
      children: async () => ({ data: [] }),
    },
    event: {
      subscribe: async () => ({
        stream: (async function* () {})(),
      }),
    },
    model: {
      list: async () => ({ data: [] }),
    },
    agent: {
      list: async () => ({ data: [] }),
    },
    compact: async () => ({ data: {} }),
  };
  return { ...defaultClient, ...(overrides ?? {}) };
}
