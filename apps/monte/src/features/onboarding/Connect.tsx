import { useMemo } from "react";
import { ConnectionPanel, type Link } from "../connection/ConnectionPanel.tsx";
import { connection } from "./scenes.ts";
import { Scene, Step, type HeadingRef } from "./Step.tsx";

function ConnectionScene({ link, data }: { link: Link; data: boolean }) {
  const paint = useMemo(() => connection(link, data), [link, data]);
  return <Scene paint={paint} tone={link === "down" ? "critical" : undefined} label={`The link to the backend: ${link}`} />;
}

export function Connect({ headingRef, onLinked }: HeadingRef & { onLinked: (linked: boolean) => void }) {
  return (
    <ConnectionPanel intro={{
      onLinked,
      render: ({ link, data, direct }, panel) => (
        <Step
          headingRef={headingRef}
          title="Connect to the backend"
          subtitle={direct ? "Where the strategies report." : "Through an SSH tunnel, with your own keys."}
          scene={<ConnectionScene link={link} data={data} />}
        >
          {panel}
        </Step>
      ),
    }} />
  );
}
