import type { SettingsTab } from "../../app/router.ts";
import { Bone, PageHeader, Skeleton, Tabs } from "../../ds/index.ts";
import { SETTINGS_TABS, settingsTab } from "./tabs.ts";
import "./settings.css";

export function SettingsSkeleton({ tab }: { tab?: SettingsTab }) {
  return (
    <Skeleton label="settings" className="page settings">
      <PageHeader title="Settings" />
      <div className="settings__panel">
        <div className="settings__tabs"><Tabs label="Settings" items={SETTINGS_TABS} value={settingsTab(tab)} onChange={() => {}} /></div>
        <div className="settings__rows">
          {[300, 610, 260, 380, 340].map((width, i) => (
            <div key={width} className="ds-list-item ds-list-item--lg">
              <span className="ds-list-item__tile" />
              <div className="ds-list-item__body">
                <span className="ds-list-item__title"><Bone w={[52, 150, 124, 86, 78][i]} /></span>
                <span className="ds-list-item__detail"><span><Bone w={width} />{i === 1 ? <><br /><Bone w={170} /></> : null}</span></span>
              </div>
              <span className="ds-list-item__action"><Bone w={[150, 36, 36, 168, 68][i]} h={i === 1 || i === 2 ? 22 : 30} round /></span>
            </div>
          ))}
        </div>
      </div>
    </Skeleton>
  );
}
