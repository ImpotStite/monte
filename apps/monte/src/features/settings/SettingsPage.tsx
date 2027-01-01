// Settings: every preference the console keeps, in one place. Each also has
// its own control where it is used (a shortcut, a command, a button on the
// page); here they are together, with what each does.

import { useLayoutEffect, useRef, type ReactNode } from "react";
import { Button, KeyCombo, type IconName, Segmented, Select, Stepper, Switch, Tabs, useToast, ListItem, PageHeader, SectionLabel } from "../../ds/index.ts";
import { backendLabel, clickTradingBuilt, controlsEnabled } from "../../lib/api.ts";
import { isDesktop, isSecondaryWindow, toggleDrawer, toggleWatch } from "../../lib/desktop.ts";
import { navigate, type SettingsTab } from "../../app/router.ts";
import { ConnectionPanel } from "../connection/ConnectionPanel.tsx";
import { LEVELS, MARKET_WINDOWS, setPref, state, useStore, useTopics, waitingForStrategies } from "../../lib/store.ts";
import { notificationDetail, testNotification, toggleNotifications } from "../../app/notifications.ts";
import { refusalNote } from "../../app/controls.tsx";
import { RANGES } from "../strategy/ranges.ts";
import { preloadSounds } from "../../lib/sounds.ts";
import { IDLE_DISARM_MS, armable, setArmed, trading } from "../../lib/clickTrading.ts";
import { AppearanceSettings } from "./Appearance.tsx";
import { SETTINGS_TABS, settingsTab } from "./tabs.ts";
import { showIntro } from "../onboarding/intro.ts";
import "./settings.css";

/** One setting: what it is and what it does on the left, its control on the right. */
function Row({ icon, title, detail, children }: { icon: IconName; title: string; detail?: ReactNode; children: ReactNode }) {
  return <ListItem as="div" size="lg" leading={icon} title={title} detail={detail} action={children} />;
}

function Toggle({ label, checked, onChange, disabled }: { label: string; checked: boolean; onChange: (on: boolean) => void; disabled?: boolean }) {
  return <Switch checked={checked} onChange={onChange} disabled={disabled}><span className="sr-only">{label}</span></Switch>;
}

/** A heading inside a tab, when it holds settings for more than one page. */
function Group({ children }: { children: ReactNode }) {
  return <SectionLabel as="h2" className="settings__group">{children}</SectionLabel>;
}

export function SettingsPage({ tab: requested, onShortcuts }: { tab?: SettingsTab; onShortcuts: () => void }) {
  useTopics("prefs", "status", "trading");
  const waiting = useStore(waitingForStrategies);
  const toast = useToast();
  const tab = settingsTab(requested);
  const tabBar = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    if (tab !== "connection") return;
    const selected = tabBar.current?.querySelector<HTMLElement>('[aria-selected="true"]');
    selected?.focus({ preventScroll: true });
    selected?.scrollIntoView({ block: "nearest", inline: "nearest" });
  }, [tab]);
  const prefs = state.prefs;
  const tabs = SETTINGS_TABS;
  return (
    <div className="page settings">
      <PageHeader title="Settings" />
      <div className="settings__panel">
        <div className="settings__tabs" ref={tabBar}>
          <Tabs label="Settings" items={tabs} value={tab} onChange={next => navigate({ page: "settings", tab: next })} />
        </div>
        <div className="settings__rows" role="tabpanel" aria-label={tabs.find(t => t.value === tab)?.label}>
          {tab === "general" ? (
            <>
              <Row icon="sun" title="Theme" detail={<>Light or dark; palettes and colours under Appearance. Also <KeyCombo keys="shift+t" /></>}>
                <Select label="Theme" value={prefs.themeMode} onChange={value => setPref("themeMode", value)} options={[{ value: "dark", label: "Dark" }, { value: "light", label: "Light" }, { value: "system", label: "System" }]} />
              </Row>
              <Row icon="bell" title="Desktop notifications" detail={<>Critical alerts, automatic mode changes and connection loss while in the background. {notificationDetail(prefs.notify)}</>}>
                {prefs.notify ? <Button size="sm" onClick={() => void testNotification(toast)}>Test</Button> : null}
                <Toggle label="Desktop notifications" checked={prefs.notify} onChange={() => void toggleNotifications(toast)} />
              </Row>
              {clickTradingBuilt ? <Row icon="pulse" title="Sounds" detail="Click trading only: arming and disarming it, and an order placed or not.">
                <Toggle label="Sounds" checked={prefs.sounds} onChange={on => { if (on) preloadSounds(); setPref("sounds", on); }} />
              </Row> : null}
              <Row icon="sidebar" title="Folded navigation" detail={<>Only icons and status dots down the left. Also <KeyCombo keys="mod+b" /></>}>
                <Toggle label="Folded navigation" checked={prefs.navCollapsed} onChange={on => setPref("navCollapsed", on)} />
              </Row>
              <Row icon="info" title="Introduction" detail="The five steps of the first start again: connection, controls, alerts and keys.">
                <Button size="sm" variant="secondary" onClick={event => { event.currentTarget.focus(); showIntro(); }}>Show the introduction</Button>
              </Row>
              <Row icon="grip" title="Card order" detail="Cards you dragged into another order, on every page, go back to their own.">
                <Button size="sm" variant="secondary" disabled={Object.keys(prefs.layouts).length === 0} onClick={() => { setPref("layouts", {}); toast("Cards back in their own order", "ok"); }}>Reset</Button>
              </Row>
            </>
          ) : null}
          {tab === "appearance" ? <AppearanceSettings /> : null}
          {tab === "keyboard" ? (
            <>
              <Row icon="keyboard" title="Single-key shortcuts" detail="Keys such as j, k and g o. Turn them off for voice input.">
                <Toggle label="Single-key shortcuts" checked={prefs.characterKeys} onChange={on => setPref("characterKeys", on)} />
              </Row>
              <Row icon="log" title="Every shortcut" detail={<>All of them, by page. Also <KeyCombo keys="?" /></>}>
                <Button size="sm" variant="secondary" onClick={onShortcuts}>Show shortcuts</Button>
              </Row>
            </>
          ) : null}
          {tab === "views" ? (
            <>
              <Group>Strategy page</Group>
              <Row icon="chart" title="Performance range" detail="How much history the performance charts show.">
                <Segmented label="Performance range" value={prefs.chartRange} onChange={value => setPref("chartRange", value)} options={RANGES} />
              </Row>
              <Row icon="layers" title="Book depth" detail="Levels each side in a strategy's books.">
                <Stepper label="Strategy book levels" value={prefs.bookLevels} min={LEVELS.min} max={LEVELS.max} onChange={value => setPref("bookLevels", value)} />
              </Row>
              <Group>Instruments</Group>
              <Row icon="markets" title="Chart window" detail="Time shown by market charts.">
                <Segmented label="Chart window" value={prefs.marketWindow} onChange={value => setPref("marketWindow", value)} options={MARKET_WINDOWS.map(w => ({ value: w.value, label: w.label }))} />
              </Row>
              <Row icon="orders" title="Our orders on charts" detail="Each order's life and our fills, drawn over the market.">
                <Toggle label="Our orders on charts" checked={prefs.marketOrders} onChange={on => setPref("marketOrders", on)} />
              </Row>
              <Row icon="layers" title="Book depth" detail="Levels each side in the instrument books.">
                <Stepper label="Instrument book levels" value={prefs.levels} min={LEVELS.min} max={LEVELS.max} onChange={value => setPref("levels", value)} />
              </Row>
            </>
          ) : null}
          {tab === "desktop" ? (
            <>
              <Row icon="panelRight" title="Drawer" detail={<>A small monte on a screen edge or in the notch. Also <KeyCombo keys="mod+shift+d" /></>}>
                <Button size="sm" variant="secondary" onClick={() => toggleDrawer()}>Show or hide</Button>
              </Row>
              <Row icon="popout" title="Watch window" detail={<>The fleet in a few lines, kept above other apps. Also <KeyCombo keys="mod+shift+m" /></>}>
                <Button size="sm" variant="secondary" onClick={() => toggleWatch()}>Show or hide</Button>
              </Row>
            </>
          ) : null}
          {tab === "connection" ? (
            <>
              {isDesktop && !isSecondaryWindow ? <>
                <Group>Backend connection</Group>
                <ConnectionPanel />
              </> : <Row icon="pulse" title="Backend" detail={isSecondaryWindow ? "Manage the connection in the main window." : "Where the console reads the fleet from."}>
                <span className="settings__value">{backendLabel}</span>
              </Row>}
              {/* "status" re-renders this when the backend starts or stops refusing controls. */}
              <Row
                icon="bolt"
                title="Controls"
                detail={!controlsEnabled ? "Read only: modes and limits are changed elsewhere."
                  : state.controlsRefused ? `${refusalNote(state.controlsRefused)}.`
                    : state.access === "available" ? "The backend accepts controls." : "Waiting for backend verification."}
              >
                <span className="settings__value">{!controlsEnabled ? "Off" : state.controlsRefused ? "Refused" : state.access === "available" ? "On" : state.access === "checking" ? "Checking" : "Unknown"}</span>
              </Row>
              {clickTradingBuilt ? (
                <Row
                  icon="target"
                  title="Click trading"
                  detail={armable() ?? `Orders placed from a book's price grid, each through a ticket, into the strategy that trades it. Off at every launch, and again after ${IDLE_DISARM_MS / 60_000} minutes unused.`}
                >
                  <Toggle label="Click trading" checked={trading.armed} disabled={!!armable() && !trading.armed} onChange={setArmed} />
                </Row>
              ) : null}
              <Row icon="info" title="State" detail={state.connection.message || undefined}>
                <span className="settings__value">{{ live: waiting ? "Connected · No strategies" : "Connected", degraded: "Degraded", down: "Disconnected", connecting: "Connecting" }[state.connection.state]}</span>
              </Row>
            </>
          ) : null}
        </div>
      </div>
      <p className="settings__note">Kept in this {isDesktop ? "app" : "browser"}. A link to a view still carries that view's own choices.</p>
    </div>
  );
}
