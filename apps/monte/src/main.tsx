import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
// The console's faces, bundled: Inter and Roboto Mono.
import "./ds/fonts.css";
import "./ds/base.css";
import { App } from "./app/App.tsx";
import { adoptLegacyUrl } from "./app/legacyUrl.ts";

adoptLegacyUrl();

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
