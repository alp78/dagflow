import { createContext, useContext, useEffect, useState, type ReactNode } from "react";

import { api } from "./api";

export const DAGFLOW_USER_STORAGE_KEY = "dagflow.username";

type UserContextValue = {
  username: string;
  needsUsername: boolean;
  setUsername: (name: string) => Promise<void>;
  loading: boolean;
};

const UserContext = createContext<UserContextValue>({
  username: "anonymous",
  needsUsername: false,
  setUsername: async () => {},
  loading: true,
});

export function UserProvider({ children }: { children: ReactNode }) {
  const [username, setUsernameState] = useState<string>(
    () => localStorage.getItem(DAGFLOW_USER_STORAGE_KEY)?.trim() || "",
  );
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    api.me()
      .then((data) => {
        const name = data.display_name || data.username;
        localStorage.setItem(DAGFLOW_USER_STORAGE_KEY, name);
        setUsernameState(name);
      })
      .catch(() => {})
      .finally(() => setLoading(false));
  }, []);

  const needsUsername = !loading && username.length === 0;

  async function setUsername(name: string) {
    const trimmed = name.trim();
    if (!trimmed) return;
    try {
      const result = await api.login(trimmed);
      const displayName = result.display_name || result.username;
      localStorage.setItem(DAGFLOW_USER_STORAGE_KEY, displayName);
      setUsernameState(displayName);
    } catch {
      localStorage.setItem(DAGFLOW_USER_STORAGE_KEY, trimmed);
      setUsernameState(trimmed);
    }
  }

  return (
    <UserContext.Provider value={{ username: username || "anonymous", needsUsername, setUsername, loading }}>
      {children}
    </UserContext.Provider>
  );
}

export const useUser = () => useContext(UserContext);
