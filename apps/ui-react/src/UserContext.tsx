import { createContext, useContext, useState, type ReactNode } from "react";

export const DAGFLOW_USER_STORAGE_KEY = "dagflow.username";

type UserContextValue = {
  username: string;
  needsUsername: boolean;
  setUsername: (name: string) => void;
};

const UserContext = createContext<UserContextValue>({
  username: "anonymous",
  needsUsername: false,
  setUsername: () => {},
});

export function UserProvider({ children }: { children: ReactNode }) {
  const [username, setUsernameState] = useState<string>(() => {
    return localStorage.getItem(DAGFLOW_USER_STORAGE_KEY)?.trim() || "";
  });

  const needsUsername = username.length === 0;

  function setUsername(name: string) {
    const trimmed = name.trim();
    if (!trimmed) return;
    localStorage.setItem(DAGFLOW_USER_STORAGE_KEY, trimmed);
    setUsernameState(trimmed);
  }

  return (
    <UserContext.Provider value={{ username: username || "anonymous", needsUsername, setUsername }}>
      {children}
    </UserContext.Provider>
  );
}

export const useUser = () => useContext(UserContext);
