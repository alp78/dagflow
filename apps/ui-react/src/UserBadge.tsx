import { useEffect, useRef, useState } from "react";
import { useUser } from "./UserContext";

export function UserBadge() {
  const { username, setUsername } = useUser();
  const [open, setOpen] = useState(false);
  const [input, setInput] = useState(username);
  const [saving, setSaving] = useState(false);
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    setInput(username);
    function handleClick(e: MouseEvent) {
      if (ref.current && !ref.current.contains(e.target as Node)) setOpen(false);
    }
    document.addEventListener("mousedown", handleClick);
    return () => document.removeEventListener("mousedown", handleClick);
  }, [open, username]);

  function handleSave() {
    if (!input.trim() || saving) return;
    setSaving(true);
    setUsername(input).then(() => setOpen(false)).finally(() => setSaving(false));
  }

  const initial = username[0]?.toUpperCase() ?? "?";

  return (
    <div className="user-badge" ref={ref}>
      <button className="ghost-button user-badge-trigger" onClick={() => setOpen((v) => !v)}>
        <span className="user-badge-avatar">{initial}</span>
        {username}
      </button>
      {open && (
        <div className="user-badge-dropdown">
          <input
            type="text"
            value={input}
            onChange={(e) => setInput(e.target.value)}
            onKeyDown={(e) => { if (e.key === "Enter") handleSave(); }}
            autoFocus
            disabled={saving}
          />
          <button className="primary-button" onClick={handleSave} disabled={!input.trim() || saving}>
            {saving ? "Saving…" : "Save"}
          </button>
        </div>
      )}
    </div>
  );
}
