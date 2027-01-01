"use strict";

// A multi-select dropdown for a table filter. `selected` is null for
// everything, otherwise a Set of the chosen values (possibly empty).
class FilterMenu {
  // options() returns [{ value, label, count }] in display order.
  constructor(root, { key, plural, all = `All ${plural}`, one = label => label, options, onChange }) {
    Object.assign(this, { root, plural, all, one, options, onChange, selected: null });
    root.classList.add("filter");
    root.innerHTML = `<div class="filter-trigger"><button type="button" aria-expanded="false" aria-controls="${key}Menu" data-action="toggle"></button><button type="button" data-action="clear" aria-label="Clear ${plural} filter" hidden>×</button></div>
      <div class="filter-menu" id="${key}Menu" hidden>
        <input type="search" aria-label="Search ${plural}" placeholder="Search ${plural}">
        <div class="filter-actions"><button type="button" data-action="none">Deselect All</button><button type="button" data-action="all">Select All</button></div>
        <div class="filter-options"></div><div class="filter-no-matches" hidden>No matches</div>
      </div>`;
    this.menu = root.querySelector(".filter-menu");
    this.toggle = root.querySelector('[data-action="toggle"]');
    this.search = root.querySelector('input[type="search"]');
    this.search.addEventListener("input", () => this.applySearch());
    root.addEventListener("change", event => {
      if (event.target.type !== "checkbox") return;
      const all = this.options().map(option => option.value);
      const next = new Set(this.selected ?? all);
      const { value } = event.target.closest(".filter-option").dataset;
      if (event.target.checked) next.add(value); else next.delete(value);
      this.set(all.every(option => next.has(option)) ? null : next);
    });
    root.addEventListener("click", event => {
      const button = event.target.closest("button");
      if (!button) return;
      const { action } = button.dataset;
      if (action === "toggle") { if (this.menu.hidden) this.open(); else this.close(); }
      if (action === "clear") { this.set(null); this.toggle.focus(); }
      if (action === "all") this.set(null);
      if (action === "none") this.set(new Set());
      if (action === "only") this.set(new Set([button.closest(".filter-option").dataset.value]));
    });
    document.addEventListener("click", event => {
      // A redraw can detach the clicked option, so ask for the event's path.
      if (!event.composedPath().includes(root)) this.close();
    });
    root.addEventListener("keydown", event => {
      if (event.key !== "Escape" || this.menu.hidden) return;
      this.close();
      this.toggle.focus();
    });
  }

  set(selected) {
    this.selected = selected;
    this.onChange();
  }

  open() {
    this.menu.hidden = false;
    this.toggle.setAttribute("aria-expanded", "true");
    this.menu.style.left = "0px";
    // Fit the options, then hold that width while a search hides some of them.
    this.menu.style.width = "";
    this.menu.style.width = `${Math.ceil(this.menu.getBoundingClientRect().width)}px`;
    const overflow = this.menu.getBoundingClientRect().right - document.documentElement.clientWidth + 16;
    if (overflow > 0) this.menu.style.left = `${-overflow}px`;
    this.search.focus();
  }

  close() {
    this.menu.hidden = true;
    this.toggle.setAttribute("aria-expanded", "false");
    this.search.value = "";
    this.applySearch();
  }

  applySearch() {
    const text = this.search.value.trim().toLowerCase();
    let visible = 0;
    for (const row of this.root.querySelectorAll(".filter-option")) {
      row.hidden = !row.querySelector("label").textContent.toLowerCase().includes(text);
      if (!row.hidden) visible++;
    }
    this.root.querySelector(".filter-no-matches").hidden = visible > 0;
  }

  render() {
    const { esc } = InstrumentsTable;
    const { selected } = this;
    const options = this.options();
    const label = value => options.find(option => option.value === value)?.label ?? value;
    this.toggle.textContent = `${selected === null ? this.all
      : selected.size === 1 ? this.one(label([...selected][0])) : `${selected.size} ${this.plural}`} ▾`;
    this.root.querySelector('[data-action="clear"]').hidden = selected === null;
    this.root.querySelector(".filter-trigger").classList.toggle("active", selected !== null);
    // Redrawing the options must not drop the keyboard focus inside them.
    const focused = document.activeElement.closest(".filter-option");
    const focusedValue = this.root.contains(focused) ? focused.dataset.value : null;
    const control = document.activeElement.tagName === "INPUT" ? "input" : "button";
    this.root.querySelector(".filter-options").innerHTML = options.map(option =>
      `<div class="filter-option" data-value="${esc(option.value)}"><label><input type="checkbox" ${selected === null || selected.has(option.value) ? "checked" : ""}><span>${esc(option.label)}</span></label><span class="filter-count">${option.count}</span><button type="button" data-action="only" aria-label="Only ${esc(option.label)}">Only</button></div>`).join("");
    this.applySearch();
    if (focusedValue !== null) {
      [...this.root.querySelectorAll(".filter-option")]
        .find(row => row.dataset.value === focusedValue)?.querySelector(control).focus();
    }
  }
}
