import { useMemo } from "react";
import { useChat } from "@ai-sdk/react";
import type { ChatTransport, UIMessage, UIMessageChunk } from "ai";

export interface CoagentChatTransportOptions {
  /** Chat endpoint. Defaults to `/api/chat`. */
  url?: string;
  /** Static headers, or a function returning them (e.g. for auth tokens). */
  headers?: Record<string, string> | (() => Record<string, string>);
  /** Called with every parsed chunk received from the server (normalized). */
  onChunk?: (chunk: unknown) => void;
}

export interface UseCoagentChatOptions extends CoagentChatTransportOptions {
  /** Chat id passthrough (`ChatInit.id` in the AI SDK). */
  id?: string;
}

const DEFAULT_URL = "/api/chat";
const DEFAULT_TEXT_ID = "swarm-text";
const LEGACY_TEXT_LINE = /^\d+:\s*("(?:[^"\\]|\\.)*")\s*$/;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/**
 * Normalizes a parsed server chunk into a `UIMessageChunk`.
 * Canonical chunks pass through untouched; legacy text deltas carrying
 * `textDelta` instead of `delta` (or no `type`) are rewritten, defaulting
 * the id to `swarm-text`.
 */
function normalizeChunk(raw: unknown): UIMessageChunk | null {
  if (!isRecord(raw)) {
    return null;
  }
  const delta =
    typeof raw.delta === "string"
      ? raw.delta
      : typeof raw.textDelta === "string"
        ? raw.textDelta
        : undefined;
  if (
    delta !== undefined &&
    (raw.type === "text-delta" || raw.type === undefined)
  ) {
    return {
      type: "text-delta",
      id: typeof raw.id === "string" ? raw.id : DEFAULT_TEXT_ID,
      delta,
    };
  }
  if (
    (raw.type === "text-start" || raw.type === "text-end") &&
    typeof raw.id !== "string"
  ) {
    return { ...raw, id: DEFAULT_TEXT_ID } as UIMessageChunk;
  }
  // Cast at the stream boundary: server JSON is untyped, and the AI SDK
  // validates/processes chunk shapes downstream.
  return raw as UIMessageChunk;
}

function mergeHeaders(
  target: Record<string, string>,
  headers: Record<string, string> | Headers | undefined,
): void {
  if (!headers) {
    return;
  }
  if (typeof Headers !== "undefined" && headers instanceof Headers) {
    headers.forEach((value, key) => {
      target[key] = value;
    });
    return;
  }
  Object.assign(target, headers);
}

/**
 * Creates an AI SDK `ChatTransport` that talks to a CoAgent-backed
 * `POST /api/chat` endpoint: it posts `{ messages }` and parses the
 * SSE response (`data: {jsonChunk}` lines, terminated by `data: [DONE]`)
 * into a stream of `UIMessageChunk`s.
 */
export function createCoagentChatTransport(
  opts: CoagentChatTransportOptions = {},
): ChatTransport<UIMessage> {
  const url = opts.url ?? DEFAULT_URL;

  return {
    async sendMessages({ messages, abortSignal, headers: requestHeaders }) {
      const resolvedHeaders: Record<string, string> = {
        "Content-Type": "application/json",
      };
      mergeHeaders(
        resolvedHeaders,
        typeof opts.headers === "function" ? opts.headers() : opts.headers,
      );
      mergeHeaders(resolvedHeaders, requestHeaders);

      const response = await fetch(url, {
        method: "POST",
        headers: resolvedHeaders,
        body: JSON.stringify({ messages }),
        signal: abortSignal,
      });
      if (!response.ok) {
        throw new Error(
          `Coagent chat request failed: ${response.status} ${response.statusText}`.trim(),
        );
      }
      if (!response.body) {
        throw new Error(
          `Coagent chat request failed: ${response.status} ${response.statusText} (empty response body)`.trim(),
        );
      }

      const transform = new TransformStream<UIMessageChunk, UIMessageChunk>();
      const writer = transform.writable.getWriter();
      const startedTextIds = new Set<string>();

      const emit = (chunk: UIMessageChunk): void => {
        if (chunk.type === "text-start") {
          startedTextIds.add(chunk.id);
        } else if (chunk.type === "text-delta" && !startedTextIds.has(chunk.id)) {
          // Legacy streams may send deltas without a preceding text-start;
          // the AI SDK requires a start chunk before any delta for an id.
          void writer.write({ type: "text-start", id: chunk.id });
          startedTextIds.add(chunk.id);
        }
        opts.onChunk?.(chunk);
        void writer.write(chunk);
      };

      const handlePayload = (payload: string): void => {
        const trimmed = payload.trim();
        if (!trimmed || trimmed === "[DONE]") {
          return;
        }
        const legacy = LEGACY_TEXT_LINE.exec(trimmed);
        if (legacy) {
          let delta: unknown;
          try {
            delta = JSON.parse(legacy[1] ?? "");
          } catch {
            return;
          }
          if (typeof delta === "string") {
            emit({ type: "text-delta", id: DEFAULT_TEXT_ID, delta });
          }
          return;
        }
        let parsed: unknown;
        try {
          parsed = JSON.parse(trimmed);
        } catch {
          return;
        }
        const chunk = normalizeChunk(parsed);
        if (chunk) {
          emit(chunk);
        }
      };

      void (async () => {
        const reader = response.body!.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) {
              break;
            }
            buffer += decoder.decode(value, { stream: true });
            const lines = buffer.split("\n");
            buffer = lines.pop() ?? "";
            for (const line of lines) {
              const text = line.endsWith("\r") ? line.slice(0, -1) : line;
              if (text.startsWith("data:")) {
                handlePayload(text.slice("data:".length));
              } else {
                // Tolerate bare legacy lines (e.g. `0:"hello"`).
                handlePayload(text);
              }
            }
          }
          buffer += decoder.decode();
          if (buffer) {
            for (const line of buffer.split("\n")) {
              const text = line.endsWith("\r") ? line.slice(0, -1) : line;
              if (text.startsWith("data:")) {
                handlePayload(text.slice("data:".length));
              } else {
                handlePayload(text);
              }
            }
          }
          await writer.close();
        } catch (error) {
          await writer.abort(error).catch(() => undefined);
        } finally {
          reader.releaseLock();
        }
      })();

      return transform.readable;
    },

    async reconnectToStream() {
      return null;
    },
  };
}

/**
 * `useChat` pre-wired to a CoAgent-backed `POST /api/chat` SSE endpoint.
 * Use this when integrating with an existing HTTP AI SDK route handler;
 * for pure-WebSocket streaming over the room connection, use
 * `createCoagentWsChatTransport`.
 */
export function useCoagentChat(opts: UseCoagentChatOptions = {}) {
  const { url, headers, onChunk, id } = opts;
  const transport = useMemo(
    () => createCoagentChatTransport({ url, headers, onChunk }),
    [url, headers, onChunk],
  );
  return useChat<UIMessage>({ id, transport });
}

export interface CoagentWsChatTransportOptions {
  /** Trigger the agent(s) on your room (e.g. over WebSocket or local transport) given the user's messages. */
  onSend: (messages: UIMessage[]) => void | Promise<void>;
  /** Subscribe to a `CoAgentClient` store to observe live `AgentStream` updates over WebSocket. */
  subscribe: (listener: () => void) => () => void;
  /** Read the current `streams` array from the `CoAgentClient` snapshot. */
  getStreams: () => ReadonlyArray<{
    stream_id: string;
    status: "streaming" | "completed" | "cancelled" | "failed";
    content: string;
  }>;
  /** Optional filter to bind the chat bubble to a specific stream or agent. */
  matchStream?: (streamId: string) => boolean;
}

/**
 * Pure-WebSocket `ChatTransport` for Vercel AI SDK `useChat`: streams text deltas
 * directly from CoAgent's WebSocket `AgentStream` frames instead of opening a
 * second SSE connection.
 */
export function createCoagentWsChatTransport(
  opts: CoagentWsChatTransportOptions,
): ChatTransport<UIMessage> {
  return {
    async sendMessages({ messages, abortSignal }) {
      const seenIds = new Set(opts.getStreams().map((s) => s.stream_id));
      const emittedLen = new Map<string, number>();
      const transform = new TransformStream<UIMessageChunk, UIMessageChunk>();
      const writer = transform.writable.getWriter();
      let activeStreamId: string | null = null;
      let finished = false;

      const close = () => {
        if (finished) return;
        finished = true;
        unsub();
        if (activeStreamId) {
          void writer.write({ type: "text-end", id: activeStreamId });
        }
        void writer.close().catch(() => undefined);
      };

      const check = () => {
        if (finished) return;
        const streams = opts.getStreams();
        for (const s of streams) {
          if (seenIds.has(s.stream_id)) continue;
          if (opts.matchStream && !opts.matchStream(s.stream_id)) continue;
          if (!activeStreamId) {
            activeStreamId = s.stream_id;
            void writer.write({ type: "text-start", id: s.stream_id });
          }
          if (s.stream_id !== activeStreamId) continue;
          const prev = emittedLen.get(s.stream_id) ?? 0;
          if (s.content.length > prev) {
            const delta = s.content.slice(prev);
            emittedLen.set(s.stream_id, s.content.length);
            void writer.write({ type: "text-delta", id: s.stream_id, delta });
          }
          if (s.status !== "streaming") {
            close();
            return;
          }
        }
      };

      const unsub = opts.subscribe(check);
      abortSignal?.addEventListener("abort", close, { once: true });

      try {
        await opts.onSend(messages);
        check();
      } catch (err) {
        finished = true;
        unsub();
        await writer.abort(err).catch(() => undefined);
      }

      return transform.readable;
    },

    async reconnectToStream() {
      return null;
    },
  };
}

export type CoagentChat = ReturnType<typeof useCoagentChat>;
