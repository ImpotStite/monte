// A few sounds for the moments that matter in click trading: arming it,
// disarming it, an order placed and an order not placed. Nothing else in the
// console makes a sound, so these always mean something. Off in Settings. The
// sounds ship with the console (public/sounds), so nothing is fetched from
// elsewhere and the desktop app works offline.

import ButtonSounds from "button-sounds";
import { state } from "./store.ts";

/** The sounds the console uses; each is a file in public/sounds. */
export type SoundName = "tonal-on" | "tonal-off" | "lock-open" | "lock-closed";
const NAMES: SoundName[] = ["tonal-on", "tonal-off", "lock-open", "lock-closed"];

const VOLUME = 0.32;

export function soundsOn(): boolean {
  return state.prefs.sounds;
}

/** Plays a cue now, if sounds are on. */
export function cue(name: SoundName): void {
  if (!soundsOn()) return;
  ButtonSounds.press(name, { volume: VOLUME });
}

let loaded = false;
/** Fetches the sounds ahead of the first cue (when sounds are turned on). */
export function preloadSounds() {
  if (loaded) return;
  loaded = true;
  for (const name of NAMES) ButtonSounds.load(name);
}

/** Points the player at the shipped sounds. Returns nothing to undo. */
export function initSounds(base = `${import.meta.env?.BASE_URL ?? "/"}sounds/`): () => void {
  ButtonSounds.setPath(base);
  if (soundsOn()) preloadSounds();
  return () => {};
}
