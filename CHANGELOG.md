# Changelog

Notable changes to OpenCode Workbench are documented here.

## 0.6.2 - 2026-12-23

- New OpenCode sessions no longer get the literal title `New chat`: the host lets OpenCode create its default timestamped title so OpenCode's `ensureTitle` auto-title runs after the first message.
- Added `session.updated` handling: auto-generated titles now propagate to the AHP session state (`session/titleChanged`), the chat catalog (`session/chatUpdated`) and the root summary (`root/sessionSummaryChanged`); titles also sync when refreshing sessions.
- Worker chats receive title updates through the same path.
- Switched the global OpenCode `title` agent model from Gemini to `openai/gpt-5.6-luna`.

## 0.6.1 - 2026-12-23

- Native AHP subagent chats: OpenCode child sessions spawned by the `task` tool now become read-only worker chats linked to the parent chat through `ChatOriginKind.Tool` and `ToolResultSubagentContent`.
- Worker chat transcripts stream live (markdown, reasoning, tool calls) and appear in the parent session's chat catalog via `session/chatAdded`; nested grandchildren are tracked as further worker chats.
- Background subagent tasks register `BackgroundWorkKind.Subagent` entries on the parent chat and remove them when finished.
- `task` tool results include native subagent content so VS Code Agents can open the child transcript directly from the tool card.

## 0.6.0 - 2026-12-23

- Upgraded the OpenCode AHP agent host for VS Code Agents window: live OpenCode event stream now drives rich chat state instead of a single final markdown blob.
- Emits AHP tool-call lifecycle actions (toolCallStart/toolCallReady/toolCallComplete) with inputs, outputs, errors and activity updates so native tool cards render in Agents.
- Streams model reasoning parts and markdown deltas live; final prompt response parts reconcile anything missed by the event stream.
- Hydrates historical sessions with persisted markdown, reasoning and completed tool-call parts.
- Added Qwen cost fallback: `qwen-flash-coder` alias now runs on native GPT-5.6 Luna.

## 0.5.9 - 2026-12-23

- Added nested subagent (sub-sub-agent) tracking: grandchild subtasks spawned by a child session are tracked with the child session as parent and bound to their grandchild session.
- Added a Nested Subagents section in the subagent detail modal with clickable navigation to descendant details.
- Hardened subagent guidance in AGENTS.md: only use task IDs returned by the caller's own Task calls, resolve running checkpoints explicitly, and respect depth/role/background constraints.
- Enabled OpenCode background subagents via the user environment flag `OPENCODE_EXPERIMENTAL_BACKGROUND_SUBAGENTS=true`.
- Fixed lint errors in chat sessions and server manager.

## 0.3.8 - 2026-08-03

- Improved Marketplace search ranking signals: corrected the extension category to a valid marketplace value, trimmed the keyword set to focused single-token terms, and simplified the display name.

## 0.3.0 - 2026-07-19

- Added SDK-backed session forking from a selected message, including fork hydration and subagent-history restoration.
- Improved streaming responsiveness, collapsed activity previews, and duplicate compatibility-notice handling.
- Improved Marketplace discovery metadata with a more descriptive display name, focused search keywords, and AI/Chat categories.
- Reworked the Marketplace overview to foreground the primary workflow, representative screenshots, privacy details, and support resources.

## 0.2.0 - 2026-07-18

- Migrated chat streaming and hydration to the raw OpenCode SDK event flow.
- Refreshed the chat interface around the OpenCode design system.
- Updated the tested OpenCode SDK and server compatibility contract.
