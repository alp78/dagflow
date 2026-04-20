import { useState } from "react";
import { useUser } from "./UserContext";

export function UsernamePrompt() {
  const { needsUsername, setUsername } = useUser();
  const [input, setInput] = useState("");

  if (!needsUsername) return null;

  function handleSubmit() {
    if (input.trim()) setUsername(input);
  }

  return (
    <div className="modal-backdrop">
      <div className="confirm-dialog" style={{ minWidth: 320 }}>
        <h3 style={{ margin: "0 0 0.5rem", fontSize: "1rem", color: "var(--text-primary)" }}>
          Welcome to Dagflow
        </h3>
        <p style={{ margin: "0 0 0.75rem", fontSize: "0.85rem", color: "var(--text-secondary)" }}>
          Enter your name. It will be recorded on every action you take.
        </p>
        <input
          type="text"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => { if (e.key === "Enter") handleSubmit(); }}
          autoFocus
          placeholder="Your name"
          style={{
            width: "100%",
            padding: "0.4rem 0.5rem",
            background: "var(--bg-canvas)",
            border: "1px solid var(--border-strong)",
            borderRadius: "0.25rem",
            color: "var(--text-primary)",
            fontSize: "0.85rem",
            boxSizing: "border-box",
          }}
        />
        <div className="confirm-dialog-actions" style={{ marginTop: "0.75rem" }}>
          <button
            className="primary-button"
            onClick={handleSubmit}
            disabled={!input.trim()}
          >
            Continue
          </button>
        </div>
      </div>
    </div>
  );
}
