import ReactDOM from "react-dom/client";

import App from "./App";
import { CaptureLockProvider } from "./CaptureLockContext";
import { UserProvider } from "./UserContext";
import "./styles.css";

ReactDOM.createRoot(document.getElementById("root")!).render(
  <UserProvider>
    <CaptureLockProvider>
      <App />
    </CaptureLockProvider>
  </UserProvider>,
);
