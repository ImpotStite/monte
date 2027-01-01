import { useEffect, useState, useSyncExternalStore } from "react";
import { isImported } from "../../lib/simulations.ts";
import { groupHistory, historyItem, type HistoryGroup, type HistoryItem } from "./research.ts";
import type { ImportedRun } from "./importResults.ts";

const PAGE_SIZE = 10;
const temporaryRuns = new Map<string, ImportedRun>();
const listeners = new Set<() => void>();
let version = 0;
let opening: Promise<IDBDatabase | null> | undefined;

function changed() {
  version++;
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

function openLibrary() {
  opening ??= new Promise<IDBDatabase>((resolve, reject) => {
    let blocked = false;
    const request = indexedDB.open("monte-simulation-results", 3);
    request.onupgradeneeded = event => {
      const runs = event.oldVersion === 0
        ? request.result.createObjectStore("runs", { keyPath: "id" })
        : request.transaction!.objectStore("runs");
      const history = request.result.createObjectStore("history", { keyPath: "id" });
      // One-time migration. Keep only the small grouping fields in the index.
      if (event.oldVersion) {
        const scan = runs.openCursor();
        scan.onsuccess = () => {
          const cursor = scan.result;
          if (!cursor) return;
          history.put(historyItem(cursor.value));
          cursor.continue();
        };
      }
    };
    request.onsuccess = () => {
      const db = request.result;
      if (blocked) return db.close();
      db.onversionchange = () => { db.close(); opening = undefined; };
      resolve(db);
    };
    request.onerror = () => reject(request.error);
    request.onblocked = () => {
      blocked = true;
      reject(new Error("Close older console windows to open the library."));
    };
  }).catch(() => null);
  return opening;
}

function read(store: IDBObjectStore, id: string): Promise<ImportedRun | undefined> {
  return new Promise((resolve, reject) => {
    const request = store.get(id);
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

export async function readRun(id: string) {
  const db = await openLibrary();
  if (!db) return temporaryRuns.get(id);
  return read(db.transaction("runs").objectStore("runs"), id);
}

interface Page {
  runs: ImportedRun[];
  total: number;
  groups: HistoryGroup[];
  visible: string[];
  temporary: boolean;
}

// A hypothesis can span multiple pages. Only fetch full results for the
// visible page and cases pinned by the comparison URL.
export async function readPage(limit: number, pinned: string[], group?: string | null): Promise<Page> {
  const db = await openLibrary();
  const select = (items: HistoryItem[]) => {
    const groups = groupHistory(items);
    const keys = group === undefined
      ? items.sort((a, b) => b.time - a.time).map(item => item.id)
      : groups.find(item => item.key === group)?.ids ?? [];
    const visible = keys.slice(0, limit);
    const ids = [...new Set([...visible, ...pinned])];
    return { groups, visible, ids, total: keys.length };
  };
  if (!db) {
    const { ids, ...page } = select([...temporaryRuns.values()].reverse().map(historyItem));
    return { ...page, runs: ids.flatMap(id => temporaryRuns.get(id) ?? []), temporary: true };
  }
  return new Promise((resolve, reject) => {
    const tx = db.transaction(["runs", "history"]);
    const history = tx.objectStore("history").getAll();
    history.onerror = () => reject(history.error);
    history.onsuccess = () => {
      const { ids, ...page } = select(history.result);
      const store = tx.objectStore("runs");
      Promise.all(ids.map(id => read(store, id))).then(values => {
        const runs = values.filter((run): run is ImportedRun => run !== undefined);
        resolve({ ...page, runs, temporary: false });
      }, reject);
    };
  });
}

function useVersion() {
  return useSyncExternalStore(subscribe, () => version);
}

export function useImportedRun(caseId: string) {
  const id = caseId.split("--")[0];
  const revision = useVersion();
  const [entry, setEntry] = useState<{ id: string; run?: ImportedRun; failed?: boolean }>();
  useEffect(() => {
    let active = true;
    readRun(id).then(run => { if (active) setEntry({ id, run }); },
      () => { if (active) setEntry({ id, failed: true }); });
    return () => { active = false; };
  }, [id, revision]);
  return entry?.id === id ? entry : undefined;
}

export function useLibrary(compare: string[], group?: string | null) {
  const revision = useVersion();
  const [paging, setPaging] = useState({ group, limit: PAGE_SIZE });
  const limit = paging.group === group ? paging.limit : PAGE_SIZE;
  const [page, setPage] = useState<Page & { group?: string | null }>();
  const [failed, setFailed] = useState(false);
  const pinned = [...new Set(compare.filter(isImported).map(id => id.split("--")[0]))].join(",");
  const [requested, setRequested] = useState("");
  useEffect(() => {
    let active = true;
    readPage(limit, pinned ? pinned.split(",") : [], group).then(result => {
      if (!active) return;
      setPage({ ...result, group });
      setRequested(pinned);
      setFailed(false);
    }, () => { if (active) setFailed(true); });
    return () => { active = false; };
  }, [limit, pinned, revision, group]);
  const current = page?.group === group ? page : undefined;
  return {
    ready: Boolean(page || failed), failed, temporary: page?.temporary,
    runs: page?.runs ?? [], total: current?.total ?? 0,
    loadedComparison: !failed && page && requested === pinned,
    groups: page?.groups ?? [], visible: new Set(current?.visible ?? []), loadingGroup: !current && !failed,
    showMore: () => setPaging({ group, limit: limit + PAGE_SIZE }),
  };
}

async function write(id: string, run?: ImportedRun) {
  const db = await openLibrary();
  if (db) {
    await new Promise<void>((resolve, reject) => {
      const tx = db.transaction(["runs", "history"], "readwrite");
      const store = tx.objectStore("runs");
      const history = tx.objectStore("history");
      if (run) {
        store.put(run);
        history.put(historyItem(run));
      } else {
        store.delete(id);
        history.delete(id);
      }
      tx.oncomplete = () => resolve();
      tx.onabort = () => reject(tx.error);
    });
  } else {
    temporaryRuns.delete(id);
    if (run) temporaryRuns.set(id, run);
  }
  changed();
}

export const saveRun = (run: ImportedRun) => write(run.id, run);
export const removeRun = (id: string) => write(id);
