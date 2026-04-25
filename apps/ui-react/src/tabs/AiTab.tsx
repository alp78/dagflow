import React, { useCallback, useEffect, useRef, useState } from "react";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";

import type { AuditBundleSummary, AuditDateEntry } from "@dagflow/shared-types";

import { api, apiBaseUrl } from "../api";
import { useNotification } from "../NotificationContext";

type Message = {
  id: string;
  role: "user" | "assistant";
  content: string;
  streaming?: boolean;
  input_tokens?: number;
  output_tokens?: number;
  cost_usd?: number;
  model?: string;
};

type Conversation = {
  conversation_id: string;
  run_id: string;
  pipeline_code: string;
  business_date: string | null;
  title: string | null;
  message_count: number;
  updated_at: string | null;
};

const SUGGESTIONS = ["Summarize this run", "Explain the issues", "What formulas were applied?", "List affected tickers", "Audit the export"];

export function AiTab({ pipelineCode: propPipelineCode }: { pipelineCode?: string } = {}) {
  const pipelineCode = propPipelineCode ?? "";
  const { notify } = useNotification();
  const [dates, setDates] = useState<AuditDateEntry[]>([]);
  const [bundles, setBundles] = useState<AuditBundleSummary[]>([]);
  const [selectedDate, setSelectedDate] = useState<string | null>(null);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);

  const [conversations, setConversations] = useState<Conversation[]>([]);
  const [activeConvId, setActiveConvId] = useState<string | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  const [input, setInput] = useState("");
  const [streaming, setStreaming] = useState(false);
  const abortRef = useRef<AbortController | null>(null);
  const messagesEndRef = useRef<HTMLDivElement>(null);

  const loadDates = useCallback(async () => {
    try {
      const d = await api.getAuditDates(pipelineCode || undefined);
      setDates(d);
      if (d.length > 0) {
        setSelectedDate(d[0].business_date);
        const b = await api.getAuditBundles(d[0].business_date, pipelineCode || undefined);
        setBundles(b);
        if (b.length > 0) setSelectedRunId(b[0].run_id);
      }
    } catch (err) {
      notify({ severity: "warning", message: `Failed to load AI dates: ${err instanceof Error ? err.message : "Unknown error"}`, fixable: true, onFix: () => void loadDates() });
    }
  }, [pipelineCode]);

  const loadConversations = useCallback(async () => {
    try {
      const c = await api.getAiConversations();
      setConversations(c as unknown as Conversation[]);
    } catch (err) {
      notify({ severity: "warning", message: `Failed to load conversations: ${err instanceof Error ? err.message : "Unknown error"}`, fixable: true, onFix: () => void loadConversations() });
    }
  }, []);

  useEffect(() => { void loadDates(); void loadConversations(); }, [loadDates, loadConversations]);

  const loadConversation = async (convId: string) => {
    setActiveConvId(convId);
    try {
      const msgs = await api.getAiMessages(convId);
      setMessages(msgs.map((m, i) => ({
        id: String(m.message_id ?? i),
        role: m.role as "user" | "assistant",
        content: String(m.content ?? ""),
        input_tokens: m.input_tokens as number | undefined,
        output_tokens: m.output_tokens as number | undefined,
        cost_usd: m.cost_usd as number | undefined,
        model: m.model as string | undefined,
      })));
      const conv = conversations.find((c) => c.conversation_id === convId);
      if (conv) setSelectedRunId(conv.run_id);
    } catch (err) {
      notify({ severity: "warning", message: `Failed to load conversation: ${err instanceof Error ? err.message : "Unknown error"}` });
    }
  };

  const startNewChat = () => {
    setActiveConvId(null);
    setMessages([]);
    setInput("");
  };

  const deleteConversation = async (convId: string) => {
    try {
      await api.deleteAiConversation(convId);
      setConversations((prev) => prev.filter((c) => c.conversation_id !== convId));
      if (activeConvId === convId) startNewChat();
    } catch (err) {
      notify({ severity: "warning", message: `Failed to delete conversation: ${err instanceof Error ? err.message : "Unknown error"}` });
    }
  };

  const scrollToBottom = () => {
    messagesEndRef.current?.scrollIntoView({ behavior: "smooth" });
  };

  useEffect(scrollToBottom, [messages]);

  const sendMessage = async (text: string) => {
    if (!text.trim() || streaming || !selectedRunId) return;
    const q = text.trim();
    setInput("");

    const userMsg: Message = { id: crypto.randomUUID(), role: "user", content: q };
    const assistantId = crypto.randomUUID();
    setMessages((prev) => [...prev, userMsg, { id: assistantId, role: "assistant", content: "", streaming: true }]);
    setStreaming(true);

    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    try {
      const res = await api.askRunStream(selectedRunId, q, pipelineCode || undefined, activeConvId || undefined);
      if (!res.body) throw new Error("No response body");

      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let sseBuffer = "";
      let blockBuffer = "";

      const flushBlock = (text: string) => {
        if (!text) return;
        setMessages((prev) => prev.map((m) => m.id === assistantId ? { ...m, content: m.content + text } : m));
      };

      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        sseBuffer += decoder.decode(value, { stream: true });
        const sseLines = sseBuffer.split("\n\n");
        sseBuffer = sseLines.pop() ?? "";

        for (const line of sseLines) {
          if (!line.startsWith("data: ")) continue;
          try {
            const payload = JSON.parse(line.slice(6));
            if (payload.type === "start" && payload.conversation_id) {
              setActiveConvId(payload.conversation_id);
            } else if (payload.type === "token" && payload.text) {
              blockBuffer += payload.text;
              let boundary = blockBuffer.lastIndexOf("\n\n");
              if (boundary === -1) boundary = blockBuffer.lastIndexOf("\n#");
              if (boundary === -1) boundary = blockBuffer.lastIndexOf("\n|");
              if (boundary === -1) boundary = blockBuffer.lastIndexOf("\n```");
              if (boundary === -1) boundary = blockBuffer.lastIndexOf("\n---");
              if (boundary >= 0) {
                const ready = blockBuffer.slice(0, boundary + 1);
                blockBuffer = blockBuffer.slice(boundary + 1);
                flushBlock(ready);
              }
            } else if (payload.type === "done") {
              flushBlock(blockBuffer);
              blockBuffer = "";
              setMessages((prev) => prev.map((m) => m.id === assistantId ? {
                ...m, streaming: false,
                input_tokens: payload.input_tokens,
                output_tokens: payload.output_tokens,
                cost_usd: payload.cost_usd,
                model: payload.model,
              } : m));
              void loadConversations();
            } else if (payload.type === "error") {
              setMessages((prev) => prev.map((m) => m.id === assistantId ? { ...m, streaming: false, content: payload.message } : m));
            }
          } catch { /* skip malformed lines */ }
        }
      }
    } catch (err) {
      if ((err as Error).name !== "AbortError") {
        setMessages((prev) => prev.map((m) => m.id === assistantId ? { ...m, streaming: false, content: m.content || `Error: ${err}` } : m));
      }
    } finally {
      setStreaming(false);
    }
  };

  const handleDateChange = async (e: React.ChangeEvent<HTMLSelectElement>) => {
    const d = e.target.value;
    setSelectedDate(d);
    try {
      const b = await api.getAuditBundles(d, pipelineCode || undefined);
      setBundles(b);
      if (b.length > 0) setSelectedRunId(b[0].run_id);
    } catch (err) {
      notify({ severity: "warning", message: `Failed to load bundles for date: ${err instanceof Error ? err.message : "Unknown error"}` });
    }
  };

  const exportConversation = () => {
    if (!activeConvId) return;
    window.open(`${apiBaseUrl}/ai/conversations/${activeConvId}/export`, "_blank");
  };

  const groupConversations = () => {
    const now = new Date();
    const today = now.toISOString().slice(0, 10);
    const yesterday = new Date(now.getTime() - 86400000).toISOString().slice(0, 10);
    const groups: Record<string, Conversation[]> = { Today: [], Yesterday: [], Older: [] };
    for (const c of conversations) {
      const d = (c.updated_at ?? "").slice(0, 10);
      if (d === today) groups.Today.push(c);
      else if (d === yesterday) groups.Yesterday.push(c);
      else groups.Older.push(c);
    }
    return groups;
  };

  const grouped = groupConversations();

  return (
    <section className="ai-layout">
      <div className="ai-root">
        <div className="ai-sidebar">
          <button type="button" className="ai-new-chat" onClick={startNewChat}>+ New Chat</button>
          <div className="ai-conv-list">
            {Object.entries(grouped).map(([label, convs]) => convs.length > 0 && (
              <React.Fragment key={label}>
                <div className="ai-conv-group-label">{label}</div>
                {convs.map((c) => (
                  <div key={c.conversation_id} className={`ai-conv-item ${activeConvId === c.conversation_id ? "active" : ""}`}>
                    <button type="button" className="ai-conv-btn" onClick={() => void loadConversation(c.conversation_id)}>
                      {c.title || "Untitled"}
                    </button>
                    <button type="button" className="ai-conv-delete" onClick={() => void deleteConversation(c.conversation_id)} title="Delete">×</button>
                  </div>
                ))}
              </React.Fragment>
            ))}
          </div>
        </div>

        <div className="ai-main">
          <div className="ai-header">
            <h2>AI Assistant</h2>
            <div className="ai-run-selector">
              {selectedDate && <span className="ai-run-label">{selectedDate}</span>}
              {selectedRunId && <span className="ai-run-label">{pipelineCode || "—"} — {selectedRunId.slice(0, 8)}</span>}
              {activeConvId && (
                <button type="button" className="ghost-button" onClick={exportConversation}>Export</button>
              )}
            </div>
          </div>

          <div className="ai-messages">
            {messages.length === 0 && !streaming && (
              <div className="ai-welcome">
                <div className="ai-welcome-title">Ask about this pipeline run</div>
                <p>Select a run above, then ask any question. The AI will answer using the full pipeline context: step metadata, data quality issues, lineage, and asset metrics.</p>
                <div className="ai-suggestions">
                  {SUGGESTIONS.map((s) => (
                    <button key={s} type="button" className="ai-chip" onClick={() => void sendMessage(s)}>{s}</button>
                  ))}
                </div>
              </div>
            )}
            {messages.map((msg) => (
              <div key={msg.id} className={`ai-msg ${msg.role}`}>
                <div className="ai-msg-avatar">{msg.role === "user" ? "You" : "AI"}</div>
                <div className="ai-msg-body">
                  {msg.role === "assistant" ? (
                    <div className={`ai-msg-content ai-md ${msg.streaming ? "streaming" : ""}`}>
                      <Markdown remarkPlugins={[remarkGfm]}>{msg.content || ""}</Markdown>
                    </div>
                  ) : (
                    <div className="ai-msg-content">{msg.content}</div>
                  )}
                  {msg.role === "assistant" && !msg.streaming && msg.input_tokens != null && (
                    <div className="ai-token-badge">
                      {msg.model} · {msg.input_tokens?.toLocaleString()} in / {msg.output_tokens?.toLocaleString()} out · ${(msg.cost_usd ?? 0).toFixed(4)}
                    </div>
                  )}
                </div>
              </div>
            ))}
            {streaming && messages[messages.length - 1]?.content === "" && (
              <div className="ai-thinking">
                <span className="ai-thinking-dot" />
                <span className="ai-thinking-dot" />
                <span className="ai-thinking-dot" />
              </div>
            )}
            <div ref={messagesEndRef} />
          </div>

          <div className="ai-input-area">
            <form className="ai-input-row" onSubmit={(e) => { e.preventDefault(); void sendMessage(input); }}>
              <input
                type="text"
                className="ai-input"
                placeholder={selectedRunId ? "Ask about this pipeline run..." : "Select a run first..."}
                value={input}
                onChange={(e) => setInput(e.target.value)}
                disabled={streaming || !selectedRunId}
              />
              {streaming ? (
                <button type="button" className="ai-stop-btn" onClick={() => abortRef.current?.abort()}>Stop</button>
              ) : (
                <button type="submit" className="ai-send-btn" disabled={!input.trim() || !selectedRunId}>Send</button>
              )}
            </form>
          </div>
        </div>
      </div>
    </section>
  );
}
