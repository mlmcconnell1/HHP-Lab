// The atlas runs both from local files and under HF-Site's same-origin CSP.
const search = document.getElementById('area-search');
if (search) {
  const items = document.querySelectorAll('.area');
  function filterAreas() {
    const query = search.value.trim().toLowerCase();
    let shown = 0;
    for (const item of items) {
      item.hidden = !item.dataset.search.includes(query);
      if (!item.hidden) shown++;
    }
    document.getElementById('result-count').textContent = `${shown} of ${items.length} areas`;
  }
  search.addEventListener('input', filterAreas);
  filterAreas();
}

const svg = document.getElementById('atlas-map');
if (svg) {
  const box = svg.viewBox.baseVal;
  const width = box.width, height = box.height;
  const labels = [...svg.querySelectorAll('text')];
  const readout = document.getElementById('feature');
  let scale = 1, x = 0, y = 0, drag = null;

  // Keep text readable at screen scale. Give CoC IDs first choice of space.
  function placeLabels() {
    const unit = 1 / svg.getScreenCTM().a;
    const used = [];
    for (const label of labels) {
      if (label.classList.contains('is-hidden')) continue;
      const cx = label.x.baseVal[0].value, cy = label.y.baseVal[0].value;
      const size = label.classList.contains('coc-label') ? 13 : 11;
      const half = (label.textContent.length * size * 0.31 + 3) * unit;
      let baseline = cy;
      const free = () => used.every(other =>
        Math.abs(other.y - baseline) > 15 * unit || Math.abs(other.x - cx) > half + other.half);
      if (!free()) baseline += 16 * unit;
      const visible = free() && cx >= x && cx <= x + width / scale
        && baseline >= y && baseline <= y + height / scale;
      label.setAttribute('visibility', visible ? 'visible' : 'hidden');
      if (visible) {
        used.push({x: cx, y: baseline, half});
        label.setAttribute('transform',
          `translate(${cx} ${baseline}) scale(${unit}) translate(${-cx} ${-cy})`);
      }
    }
  }

  function redraw() {
    svg.setAttribute('viewBox', `${x} ${y} ${width / scale} ${height / scale}`);
    placeLabels();
  }

  function zoom(factor, cx = x + width / (2 * scale), cy = y + height / (2 * scale)) {
    const old = scale;
    scale = Math.max(1, Math.min(16, scale * factor));
    x += (cx - x) * (1 - old / scale);
    y += (cy - y) * (1 - old / scale);
    redraw();
  }

  function inspect(event) {
    const feature = event.target.closest('path');
    if (feature) readout.textContent = feature.getAttribute('aria-label');
  }
  svg.addEventListener('focusin', inspect);
  svg.addEventListener('pointerover', inspect);
  svg.addEventListener('pointerdown', event => {
    inspect(event);
    drag = {x, y, left: event.clientX, top: event.clientY};
    svg.setPointerCapture(event.pointerId);
  });
  svg.addEventListener('pointermove', event => {
    if (!drag) return;
    const unit = 1 / svg.getScreenCTM().a;
    x = drag.x - (event.clientX - drag.left) * unit;
    y = drag.y - (event.clientY - drag.top) * unit;
    redraw();
  });
  svg.addEventListener('lostpointercapture', () => { drag = null; });
  svg.addEventListener('wheel', event => {
    event.preventDefault();
    const point = new DOMPoint(event.clientX, event.clientY)
      .matrixTransform(svg.getScreenCTM().inverse());
    zoom(event.deltaY < 0 ? 1.2 : 1 / 1.2, point.x, point.y);
  }, {passive: false});
  document.getElementById('zoom-in').addEventListener('click', () => zoom(1.4));
  document.getElementById('zoom-out').addEventListener('click', () => zoom(1 / 1.4));
  document.getElementById('reset-view').addEventListener('click', () => {
    x = y = 0;
    scale = 1;
    redraw();
  });
  for (const input of document.querySelectorAll('[data-layer]')) {
    function toggle() {
      for (const feature of svg.querySelectorAll('.' + input.dataset.layer)) {
        feature.classList.toggle('is-hidden', !input.checked);
      }
      placeLabels();
    }
    input.addEventListener('change', toggle);
    toggle();
  }
  new ResizeObserver(placeLabels).observe(svg);
}
