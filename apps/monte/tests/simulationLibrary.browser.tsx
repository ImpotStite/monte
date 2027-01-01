// Run through the local development server. Only the test database is opened.
import { createRoot } from "react-dom/client";
import { flushSync } from "react-dom";
import { ImportButton } from "../src/features/simulations/ImportedResults.tsx";
import { readPage, readRun, removeRun, saveRun } from "../src/features/simulations/library.ts";

const status = document.getElementById("status")!;
const root = document.getElementById("picker")!;
const name = "monte-simulation-import-test";
const open = indexedDB.open.bind(indexedDB);
indexedDB.open = (_, version) => open(name, version);

function check(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

async function pickFolder() {
  const app = createRoot(root);
  const completed = new Promise<void>((resolve, reject) => {
    flushSync(() => app.render(<ImportButton onImported={resolve} onError={reject} />));
  });
  const input = root.querySelector("input")!;
  input.addEventListener("click", event => event.preventDefault());
  root.querySelector("button")!.click();
  check(input.multiple && input.webkitdirectory, "Folder selection unavailable.");
  const transfer = new DataTransfer();
  function add(filename: string, value: unknown) {
    const file = new File([JSON.stringify(value)], filename);
    Object.defineProperty(file, "webkitRelativePath", { value: "test/" + filename });
    transfer.items.add(file);
  }
  add("research.json", { hypothesis: "Check fills", phase: "training" });
  add("simulation.json", { start_ns: 1, end_ns: 2, instruments: ["X.AUSDC"] });
  add("summary.json", { pnl: 1, instr_stats: { "X.AUSDC": {
    num_fills: 1, volume: 2, pass_volume: 2, num_submit_attempts: 1, num_submit_rejects: 0,
  } } });
  input.files = transfer.files;
  input.dispatchEvent(new Event("change", { bubbles: true }));
  await completed;
  check(!input.value, "The file input was not reset.");
  app.unmount();
}

async function testLibrary() {
  const pending = sessionStorage.getItem(name);
  if (!pending) {
    await new Promise<void>((resolve, reject) => {
      const cleanup = indexedDB.deleteDatabase(name);
      cleanup.onsuccess = () => resolve();
      cleanup.onblocked = cleanup.onerror = () => reject(new Error("Close other copies of this test."));
    });
    await pickFolder();
    await pickFolder();
    const page = await readPage(1, []);
    check(!page.temporary && page.total === 1, "Duplicate or temporary import.");
    sessionStorage.setItem(name, page.runs[0].id);
    location.reload();
    return;
  }
  sessionStorage.removeItem(name);
  const saved = await readRun(pending);
  check(saved?.cases[0].summary.pnl === 1, "Result missing after reload.");
  await saveRun({ ...saved, notes: {}, id: "another", savedAt: saved.savedAt + 1 });
  const page = await readPage(1, []);
  check(page.total === 2 && page.runs.length === 1 && page.runs[0].id === "another", "Unexpected page order.");
  check((await readPage(1, [pending])).runs.length === 2, "Linked case missing from comparison.");
  const filtered = await readPage(1, ["another"], "check fills");
  check(filtered.total === 1 && filtered.visible[0] === pending && filtered.runs.length === 2, "Wrong group or pin.");
  check(filtered.groups.length === 2, "Missing hypothesis after reload.");
  await removeRun("another");
  await removeRun(saved.id);
  check(!(await readRun(saved.id)) && !(await readPage(1, [])).groups.length, "Removal failed.");
  status.textContent = "PASS · Folder input, duplicate, reload, grouping, paging, linked comparison and removal.";
}

testLibrary().catch(error => { status.textContent = "FAIL · " + String(error); });
