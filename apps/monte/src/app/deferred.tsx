import { lazy, useState, type ComponentType } from "react";

/**
 * A page whose code is fetched when it is first shown, or before with
 * `preload`. Once here it renders at once: React's `lazy` alone would show the
 * fallback for a moment even then.
 */
export function deferred<P extends object>(load: () => Promise<ComponentType<P>>) {
  let ready: ComponentType<P> | null = null;
  const fetched = () => load().then(component => {
    ready = component;
    return { default: component };
  });
  const Lazy = lazy(fetched) as unknown as ComponentType<P>;
  function Deferred(props: P) {
    // Chosen once per mount: changing it later would start the page over.
    const [Page] = useState(() => ready ?? Lazy);
    return <Page {...props} />;
  }
  /** A failure is left for when the page is opened, which asks again. */
  Deferred.preload = () => { if (!ready) fetched().catch(() => {}); };
  return Deferred;
}
