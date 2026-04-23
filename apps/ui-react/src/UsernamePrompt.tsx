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
      <div className="confirm-dialog username-prompt">
        <h3 className="username-prompt__title">Welcome to Dagflow</h3>
        <p className="username-prompt__copy">
          Enter your name. It will be recorded on every action you take.
        </p>
        <input
          className="username-prompt__input"
          type="text"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") handleSubmit();
          }}
          autoFocus
          placeholder="Your name"
        />
        <div className="confirm-dialog-actions">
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
