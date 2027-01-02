const CLIMATE_GRID_W = 3600, CLIMATE_GRID_H = 1800;
const climateGridCache = new Map();
const climateGridPending = new Map();
const koppenMaskCache = new Map();
const koppenMaskPending = new Map();

const COLORS = {
  1: [0, 0, 255], 2: [0, 120, 255], 3: [70, 170, 250], 4: [255, 0, 0],
  5: [255, 150, 150], 6: [245, 165, 0], 7: [255, 220, 100], 8: [255, 255, 0],
  9: [200, 200, 0], 10: [150, 150, 0], 11: [150, 255, 150], 12: [100, 200, 100],
  13: [50, 150, 50], 14: [200, 255, 80], 15: [100, 255, 80], 16: [50, 200, 0],
  17: [255, 0, 255], 18: [200, 0, 200], 19: [150, 50, 150], 20: [150, 100, 150],
  21: [170, 175, 255], 22: [90, 120, 220], 23: [75, 80, 180], 24: [50, 0, 135],
  25: [0, 255, 255], 26: [55, 200, 255], 27: [0, 125, 125], 28: [0, 70, 95],
  29: [178, 178, 178], 30: [102, 102, 102]
};

const KOPPEN_COLOR_LIST = Object.entries(COLORS).map(([k, rgb]) => [+k, rgb[0], rgb[1], rgb[2]]);
const KOPPEN_RGB_TO_CLASS = new Map();

function rgbToKoppenClass(r, g, b) {
  const key = (r << 16) | (g << 8) | b;
  const cached = KOPPEN_RGB_TO_CLASS.get(key);
  if (cached !== undefined) return cached;
  let bestClass = 0, bestDist = Infinity;
  for (let i = 0; i < KOPPEN_COLOR_LIST.length; i++) {
    const c = KOPPEN_COLOR_LIST[i];
    const d = Math.abs(r - c[1]) + Math.abs(g - c[2]) + Math.abs(b - c[3]);
    if (d < bestDist) { bestDist = d; bestClass = c[0]; }
  }
  KOPPEN_RGB_TO_CLASS.set(key, bestClass);
  return bestClass;
}

function hslToRgbBytes(hDeg, sPct, lPct) {
  const h = ((hDeg % 360) + 360) % 360 / 360;
  const s = sPct / 100, l = lPct / 100;
  const q = l < 0.5 ? l * (1 + s) : l + s - l * s;
  const p = 2 * l - q;
  const htr = (t) => {
    if (t < 0) t += 1;
    if (t > 1) t -= 1;
    if (t < 1 / 6) return p + (q - p) * 6 * t;
    if (t < 1 / 2) return q;
    if (t < 2 / 3) return p + (q - p) * (2 / 3 - t) * 6;
    return p;
  };
  return [Math.round(htr(h + 1 / 3) * 255), Math.round(htr(h) * 255), Math.round(htr(h - 1 / 3) * 255)];
}

const TEMP_LUT = (() => {
  const lut = new Uint8ClampedArray(1301 * 4);
  const pts = [
    [-70.15, 314.0, 0.0, 100.0], [-60.0, 314.0, 0.0, 98.0],
    [-50.0, 314.0, 8.0, 92.0], [-40.0, 314.0, 22.1, 73.3],
    [-35.0, 311.1, 39.7, 45.5], [-25.15, 280.5, 31.7, 50.6],
    [-15.15, 178.1, 46.3, 73.7], [-8.15, 172.9, 39.9, 58.2],
    [-4.15, 195.5, 40.3, 56.7], [0.0, 217.1, 47.9, 57.1],
    [0.85, 152.6, 29.5, 37.8], [9.85, 69.3, 71.9, 33.5],
    [20.85, 44.9, 96.8, 48.4], [29.85, 16.8, 81.8, 50.4],
    [46.85, 11.8, 100.0, 13.9]
  ];
  for (let i = 0; i <= 1300; i++) {
    const t = Math.max(-70.15, Math.min(46.85, i / 10 - 75.0));
    let h = pts[0][1], s = pts[0][2], l = pts[0][3];
    for (let j = 0; j < pts.length - 1; j++) {
      if (t >= pts[j][0] && t <= pts[j + 1][0]) {
        const r = (t - pts[j][0]) / (pts[j + 1][0] - pts[j][0]);
        h = pts[j][1] + r * (pts[j + 1][1] - pts[j][1]);
        s = pts[j][2] + r * (pts[j + 1][2] - pts[j][2]);
        l = pts[j][3] + r * (pts[j + 1][3] - pts[j][3]);
        break;
      }
    }
    const [R, G, B] = hslToRgbBytes(h, s, l);
    lut[i * 4] = R; lut[i * 4 + 1] = G; lut[i * 4 + 2] = B; lut[i * 4 + 3] = 255;
  }
  return lut;
})();

const PRECIP_LUT = (() => {
  const lut = new Uint8ClampedArray(501 * 4);
  for (let p = 0; p <= 500; p++) {
    const hue = 270 * Math.pow(p / 500, 0.7);
    const [R, G, B] = hslToRgbBytes(hue, 100, 40);
    lut[p * 4] = R; lut[p * 4 + 1] = G; lut[p * 4 + 2] = B; lut[p * 4 + 3] = 255;
  }
  return lut;
})();

const HUE_50_LUT = (() => {
  const lut = new Uint8ClampedArray(361 * 3);
  for (let h = 0; h <= 360; h++) {
    const [R, G, B] = hslToRgbBytes(h, 100, 50);
    lut[h * 3] = R; lut[h * 3 + 1] = G; lut[h * 3 + 2] = B;
  }
  return lut;
})();

const MONTH_EXTREME_RGB = [
  [194, 9, 86], [204, 0, 199], [122, 0, 204], [0, 91, 204],
  [6, 151, 197], [2, 201, 148], [2, 201, 33], [146, 204, 0],
  [204, 162, 0], [204, 118, 0], [204, 61, 0], [204, 0, 0]
];

const KOPPEN_SHIFT_RGB = {
  '-3': [255, 0, 0], '-2': [255, 128, 0], '-1': [255, 255, 0],
  '0': [0, 255, 0], '1': [0, 255, 255], '2': [0, 0, 255], '3': [128, 0, 255]
};

async function loadClimateGrid(baseUrl, era, key, maxEntries) {
  const cacheKey = `${era}/${key}`;
  if (climateGridCache.has(cacheKey)) return climateGridCache.get(cacheKey);
  if (climateGridPending.has(cacheKey)) return climateGridPending.get(cacheKey);

  const p = (async () => {
    const resp = await fetch(`${baseUrl}${era}/data/${key}.bin.gz`);
    if (!resp.ok) throw new Error(`Failed ${cacheKey}: ${resp.status}`);
    const ds = new DecompressionStream('gzip');
    const ab = await new Response(resp.body.pipeThrough(ds)).arrayBuffer();
    const arr = key.startsWith('t_') ? new Int16Array(ab)
      : (key === 'p_max' || key === 'p_min') ? new Uint8Array(ab)
      : new Uint16Array(ab);
    if (climateGridCache.size >= maxEntries) {
      climateGridCache.delete(climateGridCache.keys().next().value);
    }
    climateGridCache.set(cacheKey, arr);
    climateGridPending.delete(cacheKey);
    return arr;
  })().catch(err => {
    climateGridPending.delete(cacheKey);
    throw err;
  });

  climateGridPending.set(cacheKey, p);
  return p;
}

async function fetchKoppenMaskPixels(baseUrl, era, z, x, y) {
  const key = `${era}/${z}/${x}/${y}`;
  if (koppenMaskCache.has(key)) return koppenMaskCache.get(key);
  if (koppenMaskPending.has(key)) return koppenMaskPending.get(key);

  const p = (async () => {
    const resp = await fetch(`${baseUrl}${era}/tiles_koppen/${z}/${x}/${y}.png?v=3`);
    if (!resp.ok) {
      koppenMaskCache.set(key, null);
      koppenMaskPending.delete(key);
      return null;
    }
    const blob = await resp.blob();
    const bmp = await createImageBitmap(blob);
    const c = new OffscreenCanvas(256, 256);
    const ctx = c.getContext('2d', { willReadFrequently: true });
    ctx.drawImage(bmp, 0, 0, 256, 256);
    bmp.close();
    const pixels = ctx.getImageData(0, 0, 256, 256).data;
    if (koppenMaskCache.size >= 128) {
      koppenMaskCache.delete(koppenMaskCache.keys().next().value);
    }
    koppenMaskCache.set(key, pixels);
    koppenMaskPending.delete(key);
    return pixels;
  })().catch(() => {
    koppenMaskPending.delete(key);
    return null;
  });

  koppenMaskPending.set(key, p);
  return p;
}

function buildTileCoordLUTs(z, x, y) {
  const mapSize = 256 * (1 << z);
  const lonIdx = new Int32Array(256);
  const latIdx = new Int32Array(256);
  for (let i = 0; i < 256; i++) {
    const lon = 360 * (((x * 256 + i) / mapSize) - 0.5);
    lonIdx[i] = ((Math.floor((lon + 180) / 360 * CLIMATE_GRID_W) % CLIMATE_GRID_W) + CLIMATE_GRID_W) % CLIMATE_GRID_W;
    const yNorm = 0.5 - ((y * 256 + i) / mapSize);
    const lat = 90 - 360 * Math.atan(Math.exp(-yNorm * 2 * Math.PI)) / Math.PI;
    const ly = Math.floor((90 - lat) / 180 * CLIMATE_GRID_H);
    latIdx[i] = (ly >= 0 && ly < CLIMATE_GRID_H) ? ly : -1;
  }
  return { lonIdx, latIdx };
}

async function emptyBitmap() {
  return createImageBitmap(new ImageData(1, 1));
}

self.onmessage = async (e) => {
  const { id, url, baseUrl, isMobile } = e.data;
  const maxEntries = isMobile ? 36 : 72;
  try {
    const cleanUrl = url.split('?')[0];
    const parts = cleanUrl.replace('climate://', '').split('/');
    const mode = parts[0];

    if (mode === 'single') {
      const type = parts[1];
      const y = +parts[parts.length - 1], x = +parts[parts.length - 2], z = +parts[parts.length - 3];
      const m = parts[parts.length - 4];
      const era = parts.slice(2, parts.length - 4).join('/');
      const gridKey = type === 'temp' ? `t_${m}` : type === 'precip' ? `p_${m}` : type === 'precip_max' ? 'p_max' : 'p_min';

      const [mask, grid] = await Promise.all([
        fetchKoppenMaskPixels(baseUrl, era, z, x, y),
        loadClimateGrid(baseUrl, era, gridKey, maxEntries)
      ]);
      if (!mask) {
        const bmp = await emptyBitmap();
        self.postMessage({ id, bmp }, [bmp]);
        return;
      }

      const { lonIdx, latIdx } = buildTileCoordLUTs(z, x, y);
      const out = new Uint8ClampedArray(256 * 256 * 4);
      for (let py = 0; py < 256; py++) {
        const ly = latIdx[py];
        if (ly < 0) continue;
        const rowOff = ly * CLIMATE_GRID_W;
        const pRow = py * 256;
        for (let px = 0; px < 256; px++) {
          const o = (pRow + px) * 4;
          if (mask[o + 3] < 128) continue;
          const val = grid[rowOff + lonIdx[px]];
          if (type === 'temp') {
            const idx = Math.max(0, Math.min(1300, val + 750)) * 4;
            out[o] = TEMP_LUT[idx]; out[o + 1] = TEMP_LUT[idx + 1]; out[o + 2] = TEMP_LUT[idx + 2]; out[o + 3] = 255;
          } else if (type === 'precip') {
            const idx = Math.max(0, Math.min(500, Math.floor(val / 10))) * 4;
            out[o] = PRECIP_LUT[idx]; out[o + 1] = PRECIP_LUT[idx + 1]; out[o + 2] = PRECIP_LUT[idx + 2]; out[o + 3] = 255;
          } else {
            const rgb = MONTH_EXTREME_RGB[val] || MONTH_EXTREME_RGB[0];
            out[o] = rgb[0]; out[o + 1] = rgb[1]; out[o + 2] = rgb[2]; out[o + 3] = 255;
          }
        }
      }
      const bmp = await createImageBitmap(new ImageData(out, 256, 256));
      self.postMessage({ id, bmp }, [bmp]);
      return;
    }

    if (mode === 'compare') {
      const type = parts[1];
      const y = +parts[parts.length - 1], x = +parts[parts.length - 2], z = +parts[parts.length - 3];
      const m = parts[parts.length - 4];
      const era1 = parts[2].replace('~', '/');
      const era2 = parts[3].replace('~', '/');

      if (type === 'koppen') {
        const [m1, m2] = await Promise.all([
          fetchKoppenMaskPixels(baseUrl, era1, z, x, y),
          fetchKoppenMaskPixels(baseUrl, era2, z, x, y)
        ]);
        if (!m1 || !m2) {
          const bmp = await emptyBitmap();
          self.postMessage({ id, bmp }, [bmp]);
          return;
        }
        const out = new Uint8ClampedArray(256 * 256 * 4);
        for (let o = 0; o < out.length; o += 4) {
          if (m1[o + 3] < 128) continue;
          const c1 = rgbToKoppenClass(m1[o], m1[o + 1], m1[o + 2]);
          const c2 = rgbToKoppenClass(m2[o], m2[o + 1], m2[o + 2]);
          let rawDiff = c2 - c1;
          if ((c1 <= 3 && c2 >= 4 && c2 <= 7) || (c2 <= 3 && c1 >= 4 && c1 <= 7)) rawDiff = -rawDiff;
          const diff = Math.max(-3, Math.min(3, rawDiff));
          const rgb = KOPPEN_SHIFT_RGB[String(diff)];
          out[o] = rgb[0]; out[o + 1] = rgb[1]; out[o + 2] = rgb[2]; out[o + 3] = 255;
        }
        const bmp = await createImageBitmap(new ImageData(out, 256, 256));
        self.postMessage({ id, bmp }, [bmp]);
        return;
      }

      const gridKey = type === 'temp' ? `t_${m}` : type === 'precip' ? `p_${m}` : type === 'precip_max' ? 'p_max' : 'p_min';
      const [mask, g1, g2] = await Promise.all([
        fetchKoppenMaskPixels(baseUrl, era1, z, x, y),
        loadClimateGrid(baseUrl, era1, gridKey, maxEntries),
        loadClimateGrid(baseUrl, era2, gridKey, maxEntries)
      ]);
      if (!mask) {
        const bmp = await emptyBitmap();
        self.postMessage({ id, bmp }, [bmp]);
        return;
      }

      const { lonIdx, latIdx } = buildTileCoordLUTs(z, x, y);
      const out = new Uint8ClampedArray(256 * 256 * 4);
      for (let py = 0; py < 256; py++) {
        const ly = latIdx[py];
        if (ly < 0) continue;
        const rowOff = ly * CLIMATE_GRID_W;
        const pRow = py * 256;
        for (let px = 0; px < 256; px++) {
          const o = (pRow + px) * 4;
          if (mask[o + 3] < 128) continue;
          const gi = rowOff + lonIdx[px];
          if (type === 'precip_max' || type === 'precip_min') {
            const diff = ((g2[gi] - g1[gi] + 18) % 12) - 6;
            const rgb = MONTH_EXTREME_RGB[(diff + 6) % 12];
            out[o] = rgb[0]; out[o + 1] = rgb[1]; out[o + 2] = rgb[2]; out[o + 3] = 255;
            continue;
          }
          let hue = 120;
          if (type === 'temp') {
            const diffF = ((g2[gi] - g1[gi]) * 0.1) * 1.8;
            hue = diffF >= 0
              ? 120 * (1 - Math.min(1, diffF / 8.0))
              : 120 + 120 * Math.min(1, Math.abs(diffF) / 4.0);
          } else {
            const isAnnual = m === '12';
            const p1 = g1[gi] * (isAnnual ? 1.2 : 0.1), p2 = g2[gi] * (isAnnual ? 1.2 : 0.1);
            const diffPct = (p2 - p1) / Math.max(Math.abs(p1), isAnnual ? 50.0 : 15.0) * 100.0;
            const norm = Math.min(1, Math.abs(diffPct) / 50.0);
            hue = diffPct >= 0 ? 120 + 120 * norm : 120 * (1 - norm);
          }
          const hi = Math.max(0, Math.min(360, Math.round(hue))) * 3;
          out[o] = HUE_50_LUT[hi]; out[o + 1] = HUE_50_LUT[hi + 1]; out[o + 2] = HUE_50_LUT[hi + 2]; out[o + 3] = 255;
        }
      }
      const bmp = await createImageBitmap(new ImageData(out, 256, 256));
      self.postMessage({ id, bmp }, [bmp]);
      return;
    }

    const bmp = await emptyBitmap();
    self.postMessage({ id, bmp }, [bmp]);
  } catch (err) {
    self.postMessage({ id, error: err.message });
  }
};
