// Group UTC hours from the selected range. Missing values remain gaps.
function hourlyChartBuckets(rows, start, end, maxBars = 200) {
  const hourMs = 3600000, startMs = Date.parse(`${start}T00:00:00Z`);
  const hours = Math.round((Date.parse(`${end}T00:00:00Z`) - startMs) / hourMs) + 24;
  // Keep bars readable within the viewport, extending to whole-day periods as needed.
  const periods = [1, 2, 3, 4, 6, 8, 12, 24];
  const bucketHours = hours <= maxBars ? 1
    : periods.find(size => Math.ceil(hours / size) < maxBars)
      ?? Math.ceil(hours / (24 * (maxBars - 1))) * 24;
  const buckets = Array.from({ length: Math.ceil(hours / bucketHours) }, () => ({}));
  const sumFields = ['notional', 'base_volume', 'buy_notional', 'sell_notional'];
  const meanFields = ['start_price', 'min_trade_price', 'max_trade_price', 'avg_bbo_spread_bps',
    ...[100, 1000, 10000, 25000, 50000, 100000].map(n => `spread_bps_${n}`)];
  const fields = [...sumFields, ...meanFields];
  const counts = buckets.map(() => ({}));
  for (const row of rows) {
    const hour = Math.round((Date.parse(`${row.date}T00:00:00Z`) - startMs) / hourMs) + row.hour;
    if (!Number.isInteger(hour) || hour < 0 || hour >= hours) continue;
    const index = Math.floor(hour / bucketHours);
    for (const field of fields) {
      if (!Number.isFinite(row[field])) continue;
      buckets[index][field] = (buckets[index][field] ?? 0) + row[field];
      counts[index][field] = (counts[index][field] ?? 0) + 1;
    }
  }
  buckets.forEach((bucket, index) => {
    for (const field of fields) {
      if (!counts[index][field]) bucket[field] = null;
      else if (meanFields.includes(field)) bucket[field] /= counts[index][field];
    }
  });
  const stamp = hour => new Date(startMs + hour * hourMs).toISOString().slice(0, 16).replace('T', ' ');
  const label = index => {
    const from = stamp(index * bucketHours);
    if (bucketHours === 1) return from;
    const to = stamp(Math.min(hours, (index + 1) * bucketHours));
    return `${from} - ${from.slice(0, 10) === to.slice(0, 10) ? to.slice(11) : to}`;
  };
  return { hours, bucketHours, buckets, startMs, label };
}

// Size the chart to its card; range length only changes aggregation and tick density.
function hourlyChartDimensions(container) {
  const width = Math.max(240, container.clientWidth - 30);
  const margin = Math.min(90, width * 0.18);
  const plotWidth = width - margin * 2;
  return { width, left: margin, right: margin,
    maxBars: Math.max(2, Math.min(200, Math.floor(plotWidth / 8))),
    maxTicks: Math.max(2, Math.floor(plotWidth / 70)) };
}

function hourlyChartTickStep(hours, bucketHours, maxTicks) {
  const minimum = Math.max(bucketHours, Math.ceil(hours / maxTicks));
  return [1, 2, 3, 4, 6, 8, 12, 24].find(size => size >= minimum)
    ?? Math.ceil(minimum / 24) * 24;
}

/* Hourly UTC spread charts. Missing buckets remain gaps, not zeroes. */
function renderSpreadCharts(container, rows, start, end, enabled = [true, true, true, true, true, true]) {
  container.replaceChildren();
  if (!rows.length) return;
  const { width, left, right, maxBars, maxTicks } = hourlyChartDimensions(container);
  const { hours, bucketHours, buckets, startMs, label } = hourlyChartBuckets(rows, start, end, maxBars);
  const hourMs = 3600000, count = buckets.length;
  const thresholds = [100, 1000, 10000, 25000, 50000, 100000];
  const labels = ['$100', '$1k', '$10k', '$25k', '$50k', '$100k'];
  const colors = ['#2563eb', '#0d9488', '#b45309', '#dc2626', '#0891b2', '#9333ea'];
  const step = hourlyChartTickStep(hours, bucketHours, maxTicks);
  const height = 300, top = 16, bottom = 54;
  const plotWidth = width - left - right, plotHeight = height - top - bottom;
  const x = index => left + (index + 0.5) / count * plotWidth;
  let axis = spreadChartAxis(buckets, thresholds, enabled);
  const y = value => top + (axis.max - value) / axis.max * plotHeight;
  const stamp = hour => new Date(startMs + hour * hourMs).toISOString();
  const fmt = value => value == null ? 'No data' : `${new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(value)} bps`;
  const card = document.createElement('div');
  card.className = 'spread-chart';
  const renderGrid = () => axis.ticks.map(value => `<line x1="${left}" x2="${width - right}" y1="${y(value)}" y2="${y(value)}" stroke="var(--line)"/><text x="${left - 8}" y="${y(value) + 4}" text-anchor="end">${axis.format(value)}</text>`).join('');
  let ticks = '';
  for (let hour = 0; hour < hours; hour += step) {
    const date = stamp(hour);
    ticks += `<line x1="${x(hour / bucketHours)}" x2="${x(hour / bucketHours)}" y1="${top}" y2="${height - bottom}" stroke="${hour % 24 === 0 ? 'color-mix(in srgb, var(--line) 50%, var(--muted))' : 'var(--line)'}"/>`;
    ticks += `<text x="${x(hour / bucketHours)}" y="${height - 30}" text-anchor="middle">${date.slice(11, 13)}:00</text>`;
    if (hour % 24 === 0) ticks += `<text x="${x(hour / bucketHours)}" y="${height - 12}" text-anchor="middle">${date.slice(5, 10)}</text>`;
  }
  const renderSeries = () => thresholds.map((threshold, index) => {
    if (!enabled[index]) return '';
    let path = '', connected = false, dots = '';
    for (let hour = 0; hour < count; hour++) {
      const value = buckets[hour]?.[`spread_bps_${threshold}`];
      if (value == null || !Number.isFinite(value)) { connected = false; continue; }
      path += `${connected ? 'L' : 'M'}${x(hour)},${y(value)} `;
      dots += `<circle cx="${x(hour)}" cy="${y(value)}" r="2"/>`;
      connected = true;
    }
    return `<g class="spread-series"><path d="${path}" fill="none" stroke="${colors[index]}" stroke-width="2"/><g fill="${colors[index]}">${dots}</g></g>`;
  }).join('');
  card.innerHTML = `<h2>Spreads <span class="source">bps · UTC · ${bucketHours}h periods</span></h2>
    <div class="spread-chart-body">
    <div class="spread-toggles" role="group" aria-label="Spread series" style="right: ${right / width * 100}%">
      ${labels.map((label, index) => `<button type="button" aria-pressed="${enabled[index]}" aria-label="${label} spread" style="--series-color:${colors[index]}">${label.slice(1)}</button>`).join('')}
    </div>
    <div class="chart-scroll"><svg viewBox="0 0 ${width} ${height}" role="img" aria-label="Spreads in basis points, ${bucketHours}-hour periods, UTC">
      <defs><clipPath id="spread-clip"><rect x="${left}" y="${top}" width="${plotWidth}" height="${plotHeight}"/></clipPath></defs>
      <g fill="var(--muted)" font-size="11"><g class="spread-grid">${renderGrid()}</g>${ticks}</g>
      <g class="spread-series-container" clip-path="url(#spread-clip)">${renderSeries()}</g>
      <line class="cursor" y1="${top}" y2="${height - bottom}" stroke="var(--muted)" stroke-dasharray="3 3" visibility="hidden"/>
      <rect class="hover-area" x="${left}" y="${top}" width="${plotWidth}" height="${plotHeight}" fill="transparent" tabindex="0" role="slider" aria-label="${bucketHours}-hour period; use arrow keys" aria-valuemin="0" aria-valuemax="${count - 1}" aria-valuenow="0"/>
    </svg></div></div><div class="chart-tooltip" role="tooltip" hidden></div>`;
  container.append(card);
  card.querySelectorAll('.spread-toggles button').forEach((button, index) => {
    button.addEventListener('click', () => {
      enabled[index] = !enabled[index];
      button.setAttribute('aria-pressed', String(enabled[index]));
      axis = spreadChartAxis(buckets, thresholds, enabled);
      card.querySelector('.spread-grid').innerHTML = renderGrid();
      card.querySelector('.spread-series-container').innerHTML = renderSeries();
      card.querySelector('.chart-tooltip').hidden = true;
      card.querySelector('.cursor').setAttribute('visibility', 'hidden');
    });
  });
  attachHourlyChartTooltip(card, count, x, left, plotWidth, hour => {
    const row = buckets[hour];
    return `${label(hour)}\n` + thresholds.flatMap((n, i) => enabled[i] ? [`${labels[i]}: ${fmt(row?.[`spread_bps_${n}`])}`] : []).join('\n');
  }, true);
}

// Keep the full view capped at 100 bps, and fit smaller visible spreads.
function spreadChartAxis(rows, thresholds, enabled) {
  const values = rows.flatMap(row => thresholds.flatMap((threshold, index) => {
    const value = row[`spread_bps_${threshold}`];
    return enabled[index] && Number.isFinite(value) ? [Math.min(100, Math.max(0, value))] : [];
  }));
  return roundChartAxis(values.length ? values : [100], true);
}

function attachHourlyChartTooltip(card, hours, x, left, plotWidth, text, centered = false) {
  const svg = card.querySelector('svg'), area = card.querySelector('.hover-area');
  const tooltip = card.querySelector('.chart-tooltip'), cursor = card.querySelector('.cursor');
  let selected = 0;
  function show(hour, pointer) {
    selected = Math.max(0, Math.min(hours - 1, hour));
    tooltip.textContent = text(selected);
    tooltip.hidden = false;
    tooltip.style.top = '42px';
    tooltip.style.left = 'auto';
    tooltip.style.right = '16px';
    if (pointer) {
      const bounds = tooltip.getBoundingClientRect();
      if (pointer.clientX >= bounds.left && pointer.clientX <= bounds.right
          && pointer.clientY >= bounds.top && pointer.clientY <= bounds.bottom) {
        tooltip.style.left = '16px';
        tooltip.style.right = 'auto';
      }
    }
    cursor.setAttribute('x1', x(selected)); cursor.setAttribute('x2', x(selected));
    cursor.setAttribute('visibility', 'visible');
    area.setAttribute('aria-valuenow', selected);
    area.setAttribute('aria-valuetext', tooltip.textContent);
  }
  const hide = () => { tooltip.hidden = true; cursor.setAttribute('visibility', 'hidden'); };
  area.addEventListener('pointermove', event => {
    const point = new DOMPoint(event.clientX, event.clientY).matrixTransform(svg.getScreenCTM().inverse());
    show(centered ? Math.floor((point.x - left) / plotWidth * hours)
      : Math.round((point.x - left) / plotWidth * (hours - 1)), event);
  });
  area.addEventListener('pointerleave', hide);
  area.addEventListener('focus', () => show(selected));
  area.addEventListener('blur', hide);
  area.addEventListener('keydown', event => {
    if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
      event.preventDefault(); show(selected + (event.key === 'ArrowRight' ? 1 : -1));
    }
  });
}

// Use 1, 2, or 5 times a power of ten for readable ticks at any price scale.
function roundChartAxis(values, zeroBased = false) {
  const finite = values.filter(value => value != null && Number.isFinite(value));
  let low = zeroBased ? 0 : finite.length ? Math.min(...finite) : 0;
  let high = finite.length ? Math.max(...finite) : 1;
  if (high === low) {
    const padding = Math.abs(high) * 0.05 || 1;
    if (!zeroBased) low -= padding;
    high += padding;
  }
  const rawStep = (high - low) / 5;
  const power = 10 ** Math.floor(Math.log10(rawStep));
  const fraction = rawStep / power;
  const step = (fraction <= 1 ? 1 : fraction <= 2 ? 2 : fraction <= 5 ? 5 : 10) * power;
  const min = Math.floor(low / step) * step;
  const max = Math.ceil(high / step) * step;
  const ticks = Array.from({ length: Math.round((max - min) / step) + 1 }, (_, i) => min + i * step);
  const decimals = Math.max(0, -Math.floor(Math.log10(step)));
  const format = value => new Intl.NumberFormat(undefined, {
    maximumFractionDigits: Math.min(20, decimals),
  }).format(value);
  return { min, max, ticks, format };
}

function renderNotionalPriceChart(container, rows, start, end) {
  if (!rows.length) return;
  const { width, left, right, maxBars, maxTicks } = hourlyChartDimensions(container);
  const { hours, bucketHours, buckets, startMs, label } = hourlyChartBuckets(rows, start, end, maxBars);
  const hourMs = 3600000, count = buckets.length;
  const priceLabel = bucketHours === 1 ? 'Start price' : 'Average start price';
  const step = hourlyChartTickStep(hours, bucketHours, maxTicks);
  const height = 300;
  const top = 30, bottom = 54;
  const plotWidth = width - left - right, plotHeight = height - top - bottom;
  const x = index => left + (index + 0.5) / count * plotWidth;
  const notionalAxis = roundChartAxis(buckets.map(row => row.notional), true);
  const priceAxis = roundChartAxis(buckets.map(row => row.start_price));
  const y = (axis, value) => top + (axis.max - value) / (axis.max - axis.min) * plotHeight;
  const stamp = hour => new Date(startMs + hour * hourMs).toISOString();
  const grid = notionalAxis.ticks.map(value => `<line x1="${left}" x2="${width - right}" y1="${y(notionalAxis, value)}" y2="${y(notionalAxis, value)}" stroke="var(--line)"/><text x="${left - 8}" y="${y(notionalAxis, value) + 4}" text-anchor="end">${notionalAxis.format(value)}</text>`).join('');
  const priceTicks = priceAxis.ticks.map(value => `<text x="${width - right + 8}" y="${y(priceAxis, value) + 4}">${priceAxis.format(value)}</text>`).join('');
  let ticks = '', bars = '', path = '', dots = '', connected = false;
  const barWidth = plotWidth / count * 0.7;
  for (let hour = 0; hour < hours; hour += step) {
    const date = stamp(hour);
    ticks += `<line x1="${x(hour / bucketHours)}" x2="${x(hour / bucketHours)}" y1="${top}" y2="${height - bottom}" stroke="${hour % 24 === 0 ? 'color-mix(in srgb, var(--line) 50%, var(--muted))' : 'var(--line)'}"/>`;
    ticks += `<text x="${x(hour / bucketHours)}" y="${height - 30}" text-anchor="middle">${date.slice(11, 13)}:00</text>`;
    if (hour % 24 === 0) ticks += `<text x="${x(hour / bucketHours)}" y="${height - 12}" text-anchor="middle">${date.slice(5, 10)}</text>`;
  }
  for (let hour = 0; hour < count; hour++) {
    const row = buckets[hour];
    if (row?.notional != null && Number.isFinite(row.notional)) {
      const barY = y(notionalAxis, row.notional);
      bars += `<rect x="${x(hour) - barWidth / 2}" y="${barY}" width="${barWidth}" height="${Math.max(0, y(notionalAxis, 0) - barY)}"/>`;
    }
    if (row?.start_price == null || !Number.isFinite(row.start_price)) { connected = false; continue; }
    path += `${connected ? 'L' : 'M'}${x(hour)},${y(priceAxis, row.start_price)} `;
    dots += `<circle cx="${x(hour)}" cy="${y(priceAxis, row.start_price)}" r="2"/>`;
    connected = true;
  }
  const card = document.createElement('div');
  card.className = 'spread-chart';
  card.innerHTML = `<h2>Notional traded and ${priceLabel.toLowerCase()} <span class="source">UTC · ${bucketHours}h periods</span></h2>
    <div class="chart-legend"><span><i style="background:#2563eb;height:10px"></i>Notional traded · left axis</span><span><i style="background:#b45309"></i>${priceLabel} · right axis</span></div>
    <div class="chart-scroll"><svg viewBox="0 0 ${width} ${height}" role="img" aria-label="Notional traded as bars with ${priceLabel.toLowerCase()} as a line, ${bucketHours}-hour periods, UTC">
      <g fill="var(--muted)" font-size="11"><text x="${left}" y="14">Notional</text><text x="${width - right}" y="14" text-anchor="end">Price</text>${grid}${priceTicks}${ticks}</g>
      <g class="notional-bars" fill="#2563eb" fill-opacity="0.55">${bars}</g>
      <g class="start-price-series"><path d="${path}" fill="none" stroke="#b45309" stroke-width="2"/><g fill="#b45309">${dots}</g></g>
      <line class="cursor" y1="${top}" y2="${height - bottom}" stroke="var(--muted)" stroke-dasharray="3 3" visibility="hidden"/>
      <rect class="hover-area" x="${left}" y="${top}" width="${plotWidth}" height="${plotHeight}" fill="transparent" tabindex="0" role="slider" aria-label="Notional and price ${bucketHours}-hour period; use arrow keys" aria-valuemin="0" aria-valuemax="${count - 1}" aria-valuenow="0"/>
    </svg></div><div class="chart-tooltip" role="tooltip" hidden></div>`;
  container.append(card);
  const fmt = (value, digits) => value == null ? 'No data' : new Intl.NumberFormat(undefined, digits).format(value);
  attachHourlyChartTooltip(card, count, x, left, plotWidth, hour => {
    const row = buckets[hour];
    return `${label(hour)}\nNotional traded: ${fmt(row?.notional, { maximumFractionDigits: 2 })}\n${priceLabel}: ${fmt(row?.start_price, { maximumSignificantDigits: 12 })}`;
  }, true);
}
