import { nextTick } from "vue";
import type { Router } from "vitepress";

// Search links to a page's title as `/page#page-title`. Remove that hash: the
// plain URL opens the same place.
export function clearTitleHash(router: Router) {
  const clear = () => {
    const title = document.querySelector(".VPDoc h1[id]");
    if (title && location.hash === `#${encodeURIComponent(title.id)}`) {
      // Keep `history.state`: VitePress's Back button handling needs it.
      history.replaceState(history.state, "", location.pathname + location.search);
    }
  };

  // Choosing the title of the page already open changes only the hash.
  window.addEventListener("hashchange", clear);

  const previous = router.onAfterRouteChange;
  router.onAfterRouteChange = async (to) => {
    await previous?.(to);
    // The new page's title is in the DOM only after the next tick.
    await nextTick();
    clear();
  };
}
