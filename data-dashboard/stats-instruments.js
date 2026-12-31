function statsMatches(instruments, query) {
  const words = query.toUpperCase().trim().split(/\s+/);
  return instruments.filter(id => {
    const name = id.toUpperCase();
    return words.every(word => name.includes(word));
  });
}

function createStatsInstrumentSearch(input, list, onSelect) {
  let instruments = [], selected = '', matches = [], active = -1;

  function highlight(index) {
    list.children[active]?.setAttribute('aria-selected', 'false');
    active = index;
    const option = list.children[index];
    if (!option) {
      input.removeAttribute('aria-activedescendant');
      return;
    }
    option.setAttribute('aria-selected', 'true');
    input.setAttribute('aria-activedescendant', option.id);
    option.scrollIntoView({ block: 'nearest' });
  }

  function showMatches() {
    matches = statsMatches(instruments, input.value);
    list.replaceChildren();
    for (const [index, id] of matches.entries()) {
      const option = document.createElement('div');
      option.id = 'instrument-' + index;
      option.setAttribute('role', 'option');
      option.textContent = id;
      list.append(option);
    }
    if (!matches.length) {
      const message = document.createElement('div');
      message.textContent = instruments.length ? 'No matches' : 'No instruments available';
      list.append(message);
    }
    list.hidden = false;
    list.scrollTop = 0;
    input.setAttribute('aria-expanded', 'true');
    const exact = matches.indexOf(input.value.trim().toUpperCase());
    highlight(matches.length ? Math.max(0, exact) : -1);
  }

  function close() {
    input.value = selected;
    list.hidden = true;
    input.setAttribute('aria-expanded', 'false');
    highlight(-1);
  }

  function choose(id) {
    if (!id) return;
    input.blur();
    // Choosing the displayed instrument again must supersede any pending request.
    onSelect(id);
  }

  input.addEventListener('focus', () => {
    input.value = '';
    showMatches();
  });
  input.addEventListener('input', showMatches);
  input.addEventListener('blur', close);
  // Keep the input focused until the click selects an option.
  list.addEventListener('mousedown', event => event.preventDefault());
  list.addEventListener('click', event => choose(event.target.closest('[role="option"]')?.textContent));
  input.addEventListener('keydown', event => {
    if (event.isComposing) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      input.blur();
    } else if (event.key === 'Enter') {
      event.preventDefault();
      choose(matches[active]);
    } else if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      if (matches.length) highlight((active + (event.key === 'ArrowDown' ? 1 : -1) + matches.length) % matches.length);
    }
  });
  document.addEventListener('keydown', event => {
    if (!(event.ctrlKey || event.metaKey) || event.key.toLowerCase() !== 'k') return;
    event.preventDefault();
    input.focus();
    input.select();
  });

  return {
    close: () => input.blur(),
    setData(values, value) {
      instruments = values;
      selected = value;
      if (document.activeElement === input) showMatches();
      else close();
    },
  };
}
