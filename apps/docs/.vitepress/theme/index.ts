import DefaultTheme from "vitepress/theme";
import type { Theme } from "vitepress";
import { clearTitleHash } from "./clear-title-hash";
import "./custom.css";

export default {
  extends: DefaultTheme,
  enhanceApp({ router }) {
    if (!import.meta.env.SSR) {
      clearTitleHash(router);
    }
  },
} satisfies Theme;
