// Treat paths in a spec as declarations, never as locations to open.
const pathOf = (file: File) => file.webkitRelativePath || file.name;
const folder = (path: string) => path.slice(0, path.lastIndexOf("/") + 1);

export function resultFiles(selection: Iterable<File>) {
  const files = new Map<string, File>();
  let size = 0;
  for (const file of selection) {
    if (!["simulation.json", "summary.json", "result.json", "research.json"].includes(file.name)) continue;
    const path = pathOf(file);
    if (files.has(path)) throw new Error("Duplicate file paths. Select one run folder.");
    files.set(path, file);
    size += file.size;
    if (files.size > 260 || size > 8 * 1024 * 1024) {
      throw new Error("Select a smaller run. The limit is 256 cases and 8 MiB of JSON.");
    }
  }
  const specs = Array.from(files.values()).filter(file => file.name === "simulation.json");
  if (specs.length !== 1) throw new Error("Choose one run folder containing a single simulation.json and its results.");
  const spec = specs[0];
  const parent = folder(pathOf(spec));
  const root = parent.split("/")[0];
  const adjacent = (name: string) => files.get(parent + name);
  const notes = adjacent("research.json");
  const rootNotes = files.get(root + "/research.json");
  if (notes && rootNotes && notes !== rootNotes) {
    throw new Error("Two research.json files found. Keep just the notes for this run.");
  }
  return {
    spec, root,
    research: notes ?? rootNotes,
    get legacy() {
      const summary = adjacent("summary.json");
      const result = adjacent("result.json");
      if (summary && result) throw new Error("Ambiguous results. Keep only the summary.json or result.json for this run.");
      return summary ?? result;
    },
    declared: (paths: string[]) => matchOutputs(paths, files, root, parent),
  };
}

// A moved batch may have a different root. Relocate the entire tree once,
// keeping every case's relative path. Never search for a missing leaf.
function matchOutputs(paths: string[], files: Map<string, File>, root: string, parent: string): File[] {
  const parts = paths.map(path => {
    const pieces = path.replaceAll("\\", "/").split("/").filter(p => p && p !== ".");
    if (pieces.includes("..") || pieces.at(-1) !== "summary.json") {
      throw new Error("Expected a summary.json output inside the selected run.");
    }
    return pieces;
  });
  const first = parts[0];
  let shared = 0;
  while (shared < first.length - 1 && parts.every(path => path[shared] === first[shared])) shared++;
  const directories = first.slice(0, shared);
  const anchor = directories.indexOf(root);
  if (anchor !== directories.lastIndexOf(root)) throw new Error("Ambiguous run folder in the declared output paths.");
  const prefix = root ? root + "/" : "";
  // For a renamed batch the Python writer puts the spec alongside the
  // first output. That directory must confirm the new root independently.
  const firstFolder = first.slice(shared, -1).join("/");
  const moved = anchor < 0 && shared > 0 && paths.length > 1 && firstFolder !== ""
    && parent === prefix + firstFolder + "/" && !parts.some(path => files.has(prefix + path.join("/")));
  const strip = anchor >= 0 ? anchor + 1 : moved ? shared : 0;
  const used = new Set<File>();
  return parts.map(path => {
    const relative = path.slice(strip).join("/");
    const file = files.get(prefix + relative);
    if (!file || (moved && [...files.keys()].some(key => key !== pathOf(file) && key.endsWith("/" + relative)))) {
      throw new Error("Missing or ambiguous declared summary.json. Select the whole batch or original run folder.");
    }
    if (used.has(file)) throw new Error("Two cases point to the same summary.");
    used.add(file);
    return file;
  });
}
