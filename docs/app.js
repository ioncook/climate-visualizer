// HARDWARE ACCELERATION & OPTIMIZATIONS
maplibregl.prewarm();
maplibregl.workerCount = Math.max(2, navigator.hardwareConcurrency || 2);

// Global State (Initialized early to prevent ReferenceErrors)
let queryAbortController = null;
let lastLatLng = null;
let isPopupOpen = false;
let currentMonth = "12";
let currentLayerType = "koppen";
let lastQueryData = null;
let lockedTooltipCoords = "";
let currentBasemapId = "topo";
let activePopups = [];
let activeLineType = null;
let activeLineVal = null;

const COLORS = {
  1: "rgb(0, 0, 255)", 2: "rgb(0, 120, 255)", 3: "rgb(70, 170, 250)", 4: "rgb(255, 0, 0)",
  5: "rgb(255, 150, 150)", 6: "rgb(245, 165, 0)", 7: "rgb(255, 220, 100)", 8: "rgb(255, 255, 0)",
  9: "rgb(200, 200, 0)", 10: "rgb(150, 150, 0)", 11: "rgb(150, 255, 150)", 12: "rgb(100, 200, 100)",
  13: "rgb(50, 150, 50)", 14: "rgb(200, 255, 80)", 15: "rgb(100, 255, 80)", 16: "rgb(50, 200, 0)",
  17: "rgb(255, 0, 255)", 18: "rgb(200, 0, 200)", 19: "rgb(150, 50, 150)", 20: "rgb(150, 100, 150)",
  21: "rgb(170, 175, 255)", 22: "rgb(90, 120, 220)", 23: "rgb(75, 80, 180)", 24: "rgb(50, 0, 135)",
  25: "rgb(0, 255, 255)", 26: "rgb(55, 200, 255)", 27: "rgb(0, 125, 125)", 28: "rgb(0, 70, 95)",
  29: "rgb(178, 178, 178)", 30: "rgb(102, 102, 102)"
};

const LEGENDS = {
  1: ["Af", "Tropical rainforest"], 2: ["Am", "Tropical monsoon"], 3: ["Aw", "Tropical savanna"],
  4: ["BWh", "Arid desert, hot"], 5: ["BWk", "Arid desert, cold"], 6: ["BSh", "Semi-arid, hot"], 7: ["BSk", "Semi-arid, cold"],
  8: ["Csa", "Temperate, dry summer, hot summer"], 9: ["Csb", "Temperate, dry summer, warm summer"], 10: ["Csc", "Temperate, dry summer, cold summer"],
  11: ["Cwa", "Temperate, dry winter, hot summer"], 12: ["Cwb", "Temperate, dry winter, warm summer"], 13: ["Cwc", "Temperate, dry winter, cold summer"],
  14: ["Cfa", "Temperate, no dry season, hot summer"], 15: ["Cfb", "Temperate, no dry season, warm summer"], 16: ["Cfc", "Temperate, no dry season, cold summer"],
  17: ["Dsa", "Cold, dry summer, hot summer"], 18: ["Dsb", "Cold, dry summer, warm summer"], 19: ["Dsc", "Cold, dry summer, cold summer"], 20: ["Dsd", "Cold, dry summer, very cold winter"],
  21: ["Dwa", "Cold, dry winter, hot summer"], 22: ["Dwb", "Cold, dry winter, warm summer"], 23: ["Dwc", "Cold, dry winter, cold summer"], 24: ["Dwd", "Cold, dry winter, very cold winter"],
  25: ["Dfa", "Cold, no dry season, hot summer"], 26: ["Dfb", "Cold, no dry season, warm summer"], 27: ["Dfc", "Cold, no dry season, cold summer"], 28: ["Dfd", "Cold, no dry season, very cold winter"],
  29: ["ET", "Polar tundra / Highland"], 30: ["EF", "Polar frost / Ice cap"]
};

const urlParams = new URLSearchParams(window.location.search);
const LAYER_TO_CODE = { koppen: 'k', temp: 't', precip: 'p', precip_max: 'x', precip_min: 'n', none: '0' };
const CODE_TO_LAYER = { k: 'koppen', t: 'temp', p: 'precip', x: 'precip_max', n: 'precip_min', '0': 'none' };
const ALL_ERA_VALUES = [
  "1901_1930", "1931_1960", "1961_1990", "1991_2020",
  "2041_2070/ssp119", "2041_2070/ssp126", "2041_2070/ssp245", "2041_2070/ssp370", "2041_2070/ssp434", "2041_2070/ssp460", "2041_2070/ssp585",
  "2071_2099/ssp119", "2071_2099/ssp126", "2071_2099/ssp245", "2071_2099/ssp370", "2071_2099/ssp434", "2071_2099/ssp460", "2071_2099/ssp585"
];

function decodeEraParam(val) {
  if (!val) return null;
  if (/^\d+$/.test(val)) return ALL_ERA_VALUES[parseInt(val, 10)] || null;
  return val;
}

const _camParts = (urlParams.get('c') || '').split(',').map(Number);
const initialLat = !isNaN(_camParts[0]) && urlParams.has('c') ? _camParts[0] : (parseFloat(urlParams.get('lat')) || 20);
const initialLng = !isNaN(_camParts[1]) && urlParams.has('c') ? _camParts[1] : (parseFloat(urlParams.get('lng')) || 0);
const initialZ = !isNaN(_camParts[2]) && urlParams.has('c') ? _camParts[2] : (parseFloat(urlParams.get('z')) || 1.5);
const initialPitch = !isNaN(_camParts[3]) && urlParams.has('c') ? _camParts[3] : (parseFloat(urlParams.get('pitch')) || 0);
const initialBearing = !isNaN(_camParts[4]) && urlParams.has('c') ? _camParts[4] : (parseFloat(urlParams.get('b')) || 0);

const eraSelect = document.getElementById('era');
const compareSelect = document.getElementById('compare');
const basemapSelect = document.getElementById('basemap');
const unitsSelect = document.getElementById('units');
const opacitySlider = document.getElementById('layer-opacity');
const projectionSelect = document.getElementById('projection');

const _initEra = decodeEraParam(urlParams.get('e') || urlParams.get('era'));
const _initComp = decodeEraParam(urlParams.get('v') || urlParams.get('comp'));
if (_initEra) eraSelect.value = _initEra;
if (_initComp) compareSelect.value = _initComp;

const map = new maplibregl.Map({
  container: 'map',
  style: {
    version: 8,
    sources: {},
    layers: []
  },
  center: [initialLng, initialLat],
  zoom: initialZ,
  pitch: initialPitch,
  bearing: initialBearing,
  maxZoom: 18,
  maxPitch: 75,
  pixelRatio: Math.min(window.devicePixelRatio, 2),
  projection: (localStorage.getItem('climate_projection') || 'mercator'),
  antialias: false,
  trackResize: true,
  collectResourceTiming: false,
  attributionControl: true,
  centerClampedToGround: false,

  transformRequest: (url, resourceType) => {
    if (resourceType === 'Tile' && (url.includes('tiles_koppen') || url.includes('compare'))) {
      const match = url.match(/\/(\d+)\/(\d+)\/(\d+)\.png/);
      if (match) {
        const z = parseInt(match[1]);
        const y = parseInt(match[3]);
        const total = Math.pow(2, z);
        if (z > 4 && (y < total * 0.05 || y > total * 0.95)) {
          return { url: 'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=' };
        }
      }
    }
  }
});

window.addEventListener('resize', () => {
  map.resize();
});

// Recover from mobile tab backgrounding / WebGL texture eviction causing mismatched tile squares
function refreshActiveLayerOnResume() {
  if (!map || !map.isStyleLoaded()) return;
  const source = map.getSource('data-source');
  if (source && currentLayerType !== 'none') {
    if (typeof source.reload === 'function') {
      source.reload();
    } else {
      updateLayers();
    }
  }
  map.triggerRepaint();
}
document.addEventListener('visibilitychange', () => {
  if (!document.hidden) refreshActiveLayerOnResume();
});
window.addEventListener('pageshow', (e) => {
  if (e.persisted) refreshActiveLayerOnResume();
});
map.getCanvas().addEventListener('webglcontextrestored', refreshActiveLayerOnResume);

function getDepth(latLng) {
  if (!latLng || !map || !map.transform) return 0;
  const isGlobe = (projectionSelect && projectionSelect.value === 'globe') || (map.transform && map.transform.isGlobeRendering);
  if (isGlobe) {
    const globMat = map.transform._globeViewProjMatrixNoCorrection ||
      (map.transform.currentTransform && map.transform.currentTransform._globeViewProjMatrixNoCorrection);
    if (globMat) {
      const radLat = latLng.lat * Math.PI / 180;
      const radLng = latLng.lng * Math.PI / 180;
      const cosLat = Math.cos(radLat);
      const x = Math.sin(radLng) * cosLat;
      const y = Math.sin(radLat);
      const z = Math.cos(radLng) * cosLat;
      return x * globMat[3] + y * globMat[7] + z * globMat[11] + globMat[15];
    }
  } else {
    const pixMat = map.transform._pixelMatrix3D || map.transform._pixelMatrix;
    if (pixMat) {
      const worldSize = map.transform.worldSize;
      const centerLng = map.getCenter().lng;
      const lng = latLng.lng + Math.round((centerLng - latLng.lng) / 360) * 360;
      const mx = (lng + 180) / 360 * worldSize;
      const radLat = latLng.lat * Math.PI / 180;
      const my = (1 - Math.log(Math.tan(radLat) + 1 / Math.cos(radLat)) / Math.PI) / 2 * worldSize;
      return mx * pixMat[3] + my * pixMat[7] + pixMat[15];
    }
  }
  return 1;
}

function isLocationVisible(latLng) {
  if (!latLng || isNaN(latLng.lat) || isNaN(latLng.lng)) return false;
  if (!map || !map.transform) return false;

  const isGlobe = (projectionSelect && projectionSelect.value === 'globe') || (map.transform && map.transform.isGlobeRendering);
  let lng = latLng.lng;
  if (!isGlobe) {
    const centerLng = map.getCenter().lng;
    lng += Math.round((centerLng - lng) / 360) * 360;
  }
  const mapLngLat = maplibregl.LngLat.convert([lng, latLng.lat]);

  // 1. Clip space W (behind camera plane) check
  let w = 1;
  
  if (isGlobe) {
    const globMat = map.transform._globeViewProjMatrixNoCorrection ||
      (map.transform.currentTransform && map.transform.currentTransform._globeViewProjMatrixNoCorrection);
    if (globMat) {
      const radLat = latLng.lat * Math.PI / 180;
      const radLng = lng * Math.PI / 180;
      const cosLat = Math.cos(radLat);
      const x = Math.sin(radLng) * cosLat;
      const y = Math.sin(radLat);
      const z = Math.cos(radLng) * cosLat;
      w = x * globMat[3] + y * globMat[7] + z * globMat[11] + globMat[15];
    }
  } else {
    const pixMat = map.transform._pixelMatrix3D || map.transform._pixelMatrix;
    if (pixMat) {
      const worldSize = map.transform.worldSize;
      const mx = (lng + 180) / 360 * worldSize;
      const radLat = latLng.lat * Math.PI / 180;
      const my = (1 - Math.log(Math.tan(radLat) + 1 / Math.cos(radLat)) / Math.PI) / 2 * worldSize;
      w = mx * pixMat[3] + my * pixMat[7] + pixMat[15];
    }
  }

  // If W <= 0, point is behind camera plane
  if (w <= 0) return false;

  // 2. MapLibre Globe/Terrain occlusion check
  if (typeof map.transform.isLocationOccluded === 'function') {
    if (map.transform.isLocationOccluded(mapLngLat)) {
      return false;
    }
  }

  // 3. Screen projection bounds check (with padding so popup body isn't clipped early)
  const point = map.project([lng, latLng.lat]);
  const canvas = map.getCanvas();
  if (!canvas) return false;

  const width = canvas.clientWidth || map.transform.width || window.innerWidth;
  const height = canvas.clientHeight || map.transform.height || window.innerHeight;

  const pad = 400;
  if (point.x < -pad || point.x > width + pad || point.y < -pad || point.y > height + pad) {
    return false;
  }

  // 4. MapLibre 3D surface check (prevents sky floating in 3D / globe mode)
  if (typeof map.transform.isPointOnMapSurface === 'function') {
    if (!map.transform.isPointOnMapSurface(point)) {
      return false;
    }
  }

  return true;
}

function updatePopupMarkerVisibility() {
  if (activePopups.length === 0) return;
  const isMobile = window.innerWidth < 600;

  // Sort desktop popups by depth so popup nearest to camera is on top
  if (!isMobile) {
    const depths = activePopups.map(item => ({
      item,
      depth: getDepth(item.latLng)
    }));
    // Sort descending by depth: farthest first (lower z-index), nearest last (highest z-index)
    depths.sort((a, b) => b.depth - a.depth);
    depths.forEach((entry, idx) => {
      const el = (entry.item.popup && entry.item.popup.getElement ? entry.item.popup.getElement() : entry.item.popup?._container);
      if (el) {
        const nextZ = String(2000 + idx + 1);
        if (el.style.zIndex !== nextZ) el.style.zIndex = nextZ;
      }
    });
  }

  activePopups.forEach(item => {
    const visible = isLocationVisible(item.latLng);
    const popupEl = (item.popup && item.popup.getElement ? item.popup.getElement() : item.popup?._container);
    if (popupEl && item.popup && item.popup.isOpen()) {
      const popupVisible = isMobile ? true : visible;
      const nextOp = popupVisible ? '1' : '0';
      if (popupEl.style.opacity !== nextOp) {
        popupEl.style.opacity = nextOp;
        popupEl.style.visibility = popupVisible ? 'visible' : 'hidden';
        popupEl.style.pointerEvents = popupVisible ? 'auto' : 'none';
      }
    }

    if (item.marker) {
      const markerEl = item.marker.getElement();
      if (markerEl) {
        const nextOp = visible ? '1' : '0';
        if (markerEl.style.opacity !== nextOp) {
          markerEl.style.opacity = nextOp;
          markerEl.style.visibility = visible ? 'visible' : 'hidden';
          markerEl.style.pointerEvents = visible ? 'auto' : 'none';
        }
      }
    }
  });
}

map.on('move', updatePopupMarkerVisibility);
map.on('render', updatePopupMarkerVisibility);

// Forward wheel events from the popup to the map canvas to allow zooming when scrolling over the popup
map.getContainer().addEventListener('wheel', (e) => {
  const popup = e.target.closest('.maplibregl-popup');
  if (popup) {
    e.preventDefault();
    const canvas = map.getCanvas();
    const forwardEvent = new WheelEvent('wheel', {
      deltaX: e.deltaX,
      deltaY: e.deltaY,
      deltaZ: e.deltaZ,
      deltaMode: e.deltaMode,
      clientX: e.clientX,
      clientY: e.clientY,
      screenX: e.screenX,
      screenY: e.screenY,
      ctrlKey: e.ctrlKey,
      altKey: e.altKey,
      shiftKey: e.shiftKey,
      metaKey: e.metaKey,
      bubbles: true,
      cancelable: true
    });
    canvas.dispatchEvent(forwardEvent);
  }
}, { passive: false });

const BASEMAPS = {
  topo: { url: 'https://a.tile.opentopomap.org/{z}/{x}/{y}.png', attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors, SRTM' },
  dark: { url: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}', attribution: '&copy; Esri, HERE, Garmin, &copy; OpenStreetMap contributors' },
  light: { url: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}', attribution: '&copy; Esri, HERE, Garmin, &copy; OpenStreetMap contributors' },
  osm: { url: 'https://tile.openstreetmap.org/{z}/{x}/{y}.png', attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors' },
  satellite: { url: 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', attribution: '&copy; Esri, Earthstar Geographics' }
};

currentMonth = urlParams.get('m') || "12";
currentLayerType = CODE_TO_LAYER[urlParams.get('l')] || urlParams.get('layer') || 'koppen';
lastLatLng = (urlParams.get('plat') && urlParams.get('plng')) ?
  { lat: parseFloat(urlParams.get('plat')), lng: parseFloat(urlParams.get('plng')) } : null;
isPopupOpen = urlParams.get('p') === '1' && lastLatLng !== null;

const initialPinnedToLoad = [];
const pinParam = urlParams.get('pin');
if (pinParam) {
  for (const entry of pinParam.split(';')) {
    const parts = entry.split(',');
    if (parts.length >= 3) {
      const la = parseFloat(parts[0]), lo = parseFloat(parts[1]);
      const e = decodeEraParam(parts[2]);
      const v = parts[3] ? decodeEraParam(parts[3]) : 'none';
      if (!isNaN(la) && !isNaN(lo) && e) {
        initialPinnedToLoad.push({ lat: la, lng: lo, era: e, comp: v || 'none' });
      }
    }
  }
}

let initialCoordLine = null;
const clParam = urlParams.get('cl');
if (clParam) {
  const parts = clParam.split(',');
  if (parts.length === 2 && (parts[0] === 'lat' || parts[0] === 'lng')) {
    const v = parseFloat(parts[1]);
    if (!isNaN(v)) initialCoordLine = { type: parts[0], val: v };
  }
}

// Capture popup locations before any syncUrl() call. Startup calls updateLayers()
// (and therefore syncUrl) before the map 'load' handler runs, and an empty
// activePopups list would otherwise delete `p` from the URL.
const initialPopupsToLoad = [];
const pParam = urlParams.get('p');
if (pParam && pParam !== '1') {
  for (const pair of pParam.split(';')) {
    const parts = pair.split(',');
    if (parts.length === 2) {
      const la = parseFloat(parts[0]);
      const lo = parseFloat(parts[1]);
      if (!isNaN(la) && !isNaN(lo)) initialPopupsToLoad.push({ lat: la, lng: lo });
    }
  }
} else {
  const plat = parseFloat(urlParams.get('plat'));
  const plng = parseFloat(urlParams.get('plng'));
  if (!isNaN(plat) && !isNaN(plng)) initialPopupsToLoad.push({ lat: plat, lng: plng });
}
window.isInitialLoadingPopups = initialPopupsToLoad.length > 0;

let wasCoordsContextMenuFired = false;

function handleCoordContextMenu(mapsUrl, event) {
  const isTouch = event.pointerType === 'touch' || ('ontouchstart' in window && event.button === 0);
  if (isTouch) {
    event.preventDefault();
    event.stopPropagation();
    wasCoordsContextMenuFired = true;
    if (navigator.vibrate) try { navigator.vibrate(50); } catch(e){}
    window.location.href = mapsUrl;
    return false;
  }
}
window.handleCoordContextMenu = handleCoordContextMenu;

function handleCoordClick(type, val, mapsUrl, event) {
  event.stopPropagation();
  
  if (wasCoordsContextMenuFired) {
    wasCoordsContextMenuFired = false;
    event.preventDefault();
    return false;
  }

  const isNewTab = event.button === 1 || event.ctrlKey || event.metaKey || event.shiftKey;
  if (isNewTab) {
    event.preventDefault();
    window.open(mapsUrl, '_blank');
    return false;
  }

  event.preventDefault();
  window.toggleCoordinateLine(type, val);
  return false;
}
window.handleCoordClick = handleCoordClick;

function buildCoordsHtml(lat, lng) {
  const clampedLat = Math.max(-90, Math.min(90, lat));
  const wrappedLng = ((lng + 180) % 360 + 360) % 360 - 180;
  const latAbs = Math.abs(clampedLat).toFixed(2), lngAbs = Math.abs(wrappedLng).toFixed(2);
  const latDir = clampedLat >= 0 ? 'N' : 'S', lngDir = wrappedLng >= 0 ? 'E' : 'W';
  const mapsUrl = `https://www.google.com/maps/search/?api=1&query=${clampedLat},${wrappedLng}`;
  
  return `
    <a href="${mapsUrl}" target="_blank" rel="noopener"
       style="color: inherit; text-decoration: underline; cursor: pointer; -webkit-user-select: none; user-select: none; line-height: inherit;" 
       oncontextmenu="return window.handleCoordContextMenu('${mapsUrl}', event)"
       onclick="return window.handleCoordClick('lat', ${clampedLat}, '${mapsUrl}', event)"
       ondblclick="event.stopPropagation(); window.hideCoordinateLine()">
      ${latAbs}° ${latDir}
    </a>
    <a href="${mapsUrl}" target="_blank" rel="noopener"
       style="color: inherit; text-decoration: underline; cursor: pointer; -webkit-user-select: none; user-select: none; line-height: inherit;" 
       oncontextmenu="return window.handleCoordContextMenu('${mapsUrl}', event)"
       onclick="return window.handleCoordClick('lng', ${wrappedLng}, '${mapsUrl}', event)"
       ondblclick="event.stopPropagation(); window.hideCoordinateLine()">
      ${lngAbs}° ${lngDir}
    </a>
  `;
}

if (lastLatLng) {
  lockedTooltipCoords = buildCoordsHtml(lastLatLng.lat, lastLatLng.lng);
}

function setupBasemap(id) {
  // Toggle pure black background layer
  if (id === 'none') {
    if (!map.getLayer('black-basemap')) {
      map.addLayer({
        id: 'black-basemap',
        type: 'background',
        paint: { 'background-color': '#000000' }
      }, 'bottom-anchor');
    }
    map.setLayoutProperty('black-basemap', 'visibility', 'visible');
    if (map.getLayer('basemap-layer')) map.setLayoutProperty('basemap-layer', 'visibility', 'none');
    return;
  } else {
    if (map.getLayer('black-basemap')) map.setLayoutProperty('black-basemap', 'visibility', 'none');
  }

  let config = BASEMAPS[id];
  if (!config) {
    id = 'topo';
    config = BASEMAPS.topo;
    currentBasemapId = 'topo';
    if (basemapSelect) basemapSelect.value = 'topo';
  }
  const { url, attribution } = config;
  if (map.getLayer('basemap-layer')) map.removeLayer('basemap-layer');
  if (map.getSource('basemap-source')) map.removeSource('basemap-source');

  map.addSource('basemap-source', {
    type: 'raster',
    tiles: [url],
    tileSize: 256,
    attribution: attribution
  });

  map.addLayer({
    id: 'basemap-layer',
    type: 'raster',
    source: 'basemap-source',
    paint: { 'raster-fade-duration': 0 }
  }, 'middle-anchor');
}

basemapSelect.addEventListener('change', (e) => {
  currentBasemapId = basemapSelect.value;
  localStorage.setItem('climate_basemap', currentBasemapId);
  setupBasemap(currentBasemapId);
});

projectionSelect.addEventListener('change', () => {
  const proj = projectionSelect.value;
  localStorage.setItem('climate_projection', proj);
  if (proj === 'globe') {
    map.setProjection({ type: 'globe' });
    map.dragRotate.enable();
    map.dragPan.enable();
  } else {
    map.setProjection({ type: 'mercator' });
    map.setBearing(0);
    map.dragRotate.enable();
  }
  applyTerrainState();
  if (initialPitch) map.setPitch(initialPitch);
  if (initialBearing) map.setBearing(initialBearing);
  updateLayers();
});

function applyTerrainState() {
  const terrainMode = document.getElementById('terrain-select').value;
  const exInput = document.getElementById('terrain-exaggeration');
  const viz = (terrainMode === 'hillshade' || terrainMode === '3d') ? 'visible' : 'none';

  if (map.getLayer('hillshade-layer')) map.setLayoutProperty('hillshade-layer', 'visibility', viz);

  const isMobile = window.innerWidth < 600;
  const isGlobe = projectionSelect.value === 'globe';

  if (terrainMode === '3d') {
    if (exInput.type === 'text') {
      exInput.type = 'number';
      exInput.value = exInput.dataset.prev || '2.0';
    }
    exInput.disabled = false;
    let exVal = parseFloat(exInput.value);
    if (isNaN(exVal)) exVal = 0;
    if (exVal > 0) map.setTerrain({ 'source': 'terrain-source', 'exaggeration': exVal });
    else map.setTerrain(null);
  } else {
    if (exInput.type === 'text') {
      exInput.type = 'number';
      exInput.value = exInput.dataset.prev || '2.0';
    }
    exInput.disabled = false;
    map.setTerrain(null);
    try {
      if (map.painter && map.painter.terrain) map.painter.terrain = null;
      if (map.transform && map.transform._elevation !== undefined) map.transform._elevation = 0;
      if (map.transform && map.transform.elevation !== undefined) map.transform.elevation = 0;
    } catch (e) { }
    map.triggerRepaint();
  }
  const globeOpt = Array.from(projectionSelect.options).find(o => o.value === 'globe');
  if (globeOpt) {
    globeOpt.disabled = false;
    globeOpt.text = 'Globe';
  }
}

// --- Mobile Globe + Terrain: Fix post-touch camera snap ---
// Removed to restore native pinch-zoom smoothness and inertia.

function updateBorders() {
  const mode = document.getElementById('borders-select').value;
  localStorage.setItem('climate_borders_mode', mode);

  if (!map.getSource('borders-source')) {
    map.addSource('borders-source', {
      type: 'geojson',
      data: './borders.json'
    });
  }
  if (!map.getSource('state-borders-source')) {
    map.addSource('state-borders-source', {
      type: 'geojson',
      data: './borders_state.json'
    });
  }

  // Handle National Borders
  if (mode === 'national' || mode === 'state') {
    if (!map.getLayer('borders-layer')) {
      map.addLayer({
        id: 'borders-layer',
        type: 'line',
        source: 'borders-source',
        paint: { 'line-color': '#000000', 'line-width': 1.0, 'line-opacity': 1.0 }
      });
    }
    map.setLayoutProperty('borders-layer', 'visibility', 'visible');
    map.moveLayer('borders-layer');
  } else {
    if (map.getLayer('borders-layer')) map.setLayoutProperty('borders-layer', 'visibility', 'none');
  }

  // Handle State Borders
  if (mode === 'state') {
    if (!map.getLayer('state-borders-layer')) {
      map.addLayer({
        id: 'state-borders-layer',
        type: 'line',
        source: 'state-borders-source',
        paint: { 'line-color': '#000000', 'line-width': 0.75, 'line-opacity': 0.5 }
      });
    }
    map.setLayoutProperty('state-borders-layer', 'visibility', 'visible');
    // State borders should go below national borders if possible
    if (map.getLayer('borders-layer')) {
      map.moveLayer('state-borders-layer', 'borders-layer');
    } else {
      map.moveLayer('state-borders-layer');
    }
  } else {
    if (map.getLayer('state-borders-layer')) map.setLayoutProperty('state-borders-layer', 'visibility', 'none');
  }
}

document.getElementById('borders-select').addEventListener('change', updateBorders);

map.on('load', () => {
  if (!map.getLayer('bottom-anchor')) map.addLayer({ id: 'bottom-anchor', type: 'background', paint: { 'background-opacity': 0 } });
  if (!map.getLayer('middle-anchor')) map.addLayer({ id: 'middle-anchor', type: 'background', paint: { 'background-opacity': 0 } });
  if (!map.getLayer('top-anchor')) map.addLayer({ id: 'top-anchor', type: 'background', paint: { 'background-opacity': 0 } });

  if (!map.getSource('terrain-source')) {
    map.addSource('terrain-source', {
      'type': 'raster-dem',
      'tiles': ['https://s3.amazonaws.com/elevation-tiles-prod/terrarium/{z}/{x}/{y}.png'],
      'tileSize': 512,
      'encoding': 'terrarium',
      'maxzoom': 14
    });
  }

  if (!map.getSource('hillshade-source')) {
    map.addSource('hillshade-source', {
      'type': 'raster-dem',
      'tiles': ['https://s3.amazonaws.com/elevation-tiles-prod/terrarium/{z}/{x}/{y}.png'],
      'tileSize': 512,
      'encoding': 'terrarium',
      'maxzoom': 14
    });
  }

  if (!map.getLayer('hillshade-layer')) {
    map.addLayer({
      id: 'hillshade-layer',
      type: 'hillshade',
      source: 'hillshade-source',
      paint: {
        'hillshade-exaggeration': 0.3,
        'hillshade-shadow-color': 'rgba(0,0,0,0.5)',
        'hillshade-highlight-color': 'rgba(255,255,255,0.1)'
      }
    });
  }


  loadStoredSettings();

  const era = eraSelect.value;
  const comp = compareSelect.value;
  const isComp = comp !== 'none' && era !== comp && (currentMonth === "12" || currentLayerType === 'koppen');

  const erasValues = ["1901_1930", "1931_1960", "1961_1990", "1991_2020"];
  let era1 = era;
  let era2 = comp;
  if (isComp && erasValues.indexOf(era1) > erasValues.indexOf(era2)) [era1, era2] = [era2, era1];

  const tilePrefix = isComp ? `compare/${era1}_${era2}` : era;
  const baseUrl = window.location.origin + window.location.pathname.substring(0, window.location.pathname.lastIndexOf('/') + 1);
  const initialTileUrl = baseUrl + `${tilePrefix}/tiles_koppen/{z}/{x}/{y}.png?v=3`;

  if (!map.getSource('data-source')) {
    map.addSource('data-source', {
      type: 'raster',
      tiles: [initialTileUrl],
      tileSize: 256,
      maxzoom: 7
    });
  }

  map.addLayer({
    id: 'data-layer',
    type: 'raster',
    source: 'data-source',
    paint: {
      'raster-opacity': 0.75,
      'raster-opacity-transition': { duration: 0 },
      'raster-resampling': 'nearest',
      'raster-fade-duration': 0
    }
  });

  const proj = projectionSelect.value;
  if (proj === 'globe') {
    map.setProjection({ type: 'globe' });
    map.dragRotate.enable();
  } else {
    map.setProjection({ type: 'mercator' });
    if (!initialPitch) map.setPitch(0);
    if (!initialBearing) map.setBearing(0);
    map.dragRotate.enable();
  }



  window.applyTerrainState = applyTerrainState;
  const terrainSelect = document.getElementById('terrain-select');
  const storedTerrain = localStorage.getItem('climate_terrain');
  if (storedTerrain) {
    terrainSelect.value = storedTerrain;
  } else {
    const storedHill = localStorage.getItem('climate_hillshade') === 'true';
    terrainSelect.value = storedHill ? '3d' : 'off';
  }
  window.isInitialLoadingPopups = initialPopupsToLoad.length > 0 || initialPinnedToLoad.length > 0;
  applyTerrainState();
  if (initialPitch) map.setPitch(initialPitch);
  if (initialBearing) map.setBearing(initialBearing);
  updateLayers();
  if (initialPopupsToLoad.length > 0 || initialPinnedToLoad.length > 0) {
    isPopupOpen = initialPopupsToLoad.length > 0;
    requestAnimationFrame(async () => {
      for (const pin of initialPinnedToLoad) {
        await restorePinnedPopup(pin);
      }
      for (const pt of initialPopupsToLoad) {
        await queryLocation(pt.lat, pt.lng, true);
      }
      window.isInitialLoadingPopups = false;
      syncUrl();
    });
  }
  updateBorders();
  if (initialCoordLine) {
    showCoordinateLine(initialCoordLine.type, initialCoordLine.val);
  }
});


function isCompareMode() {
  const era = eraSelect.value;
  const comp = compareSelect.value;
  return comp !== 'none' && comp !== era;
}

document.getElementById('terrain-select').addEventListener('change', (e) => {
  localStorage.setItem('climate_terrain', e.target.value);
  applyTerrainState();
});

const terrainExInput = document.getElementById('terrain-exaggeration');
function updateTerrainExaggeration() {
  const val = parseFloat(terrainExInput.value);
  if (isNaN(val)) return;
  localStorage.setItem('climate_exaggeration', val);
  if (document.getElementById('terrain-select').value === '3d') {
    if (val > 0) {
      map.setTerrain({ 'source': 'terrain-source', 'exaggeration': val });
    } else {
      map.setTerrain(null);
      // Directly reset MapLibre internal state that setTerrain(null) doesn't clear,
      // to match the exact state on a fresh page load where setTerrain was never called.
      try {
        if (map.painter && map.painter.terrain) map.painter.terrain = null;
        if (map.transform && map.transform._elevation !== undefined) map.transform._elevation = 0;
        if (map.transform && map.transform.elevation !== undefined) map.transform.elevation = 0;
      } catch (e) { }
      map.triggerRepaint();
    }
  }
}
terrainExInput.addEventListener('change', updateTerrainExaggeration);
terrainExInput.addEventListener('input', updateTerrainExaggeration);
terrainExInput.addEventListener('wheel', (e) => {
  e.preventDefault();
  const delta = e.deltaY > 0 ? -0.5 : 0.5;
  let val = (parseFloat(terrainExInput.value) + delta);
  val = Math.max(0, Math.min(20, val));
  terrainExInput.value = val.toFixed(1);
  terrainExInput.dispatchEvent(new Event('change'));
});

let pinnedPopups = [];

function syncUrl() {
  if (!map) return;
  const center = map.getCenter();
  const zoom = Number(map.getZoom().toFixed(2));
  const pitch = Math.round(map.getPitch());
  const bearing = Math.round(((map.getBearing() % 360) + 360) % 360);
  const params = new URLSearchParams();

  let cam = `${Number(center.lat.toFixed(3))},${Number(center.lng.toFixed(3))},${zoom}`;
  if (pitch !== 0 || bearing !== 0) {
    cam += `,${pitch}`;
    if (bearing !== 0) cam += `,${bearing}`;
  }
  params.set('c', cam);

  const lCode = LAYER_TO_CODE[currentLayerType] || 'k';
  if (lCode !== 'k') params.set('l', lCode);
  if (String(currentMonth) !== '12') params.set('m', currentMonth);

  const eIdx = ALL_ERA_VALUES.indexOf(eraSelect.value);
  if (eIdx >= 0 && eraSelect.value !== '1991_2020') params.set('e', String(eIdx));
  if (compareSelect.value !== 'none') {
    const vIdx = ALL_ERA_VALUES.indexOf(compareSelect.value);
    if (vIdx >= 0) params.set('v', String(vIdx));
  }

  if (activePopups.length > 0) {
    params.set('p', activePopups.map(item => `${Number(item.latLng.lat.toFixed(3))},${Number(item.latLng.lng.toFixed(3))}`).join(';'));
  }

  if (pinnedPopups.length > 0) {
    params.set('pin', pinnedPopups.map(pp => {
      const pe = ALL_ERA_VALUES.indexOf(pp.era);
      const pv = pp.comp && pp.comp !== 'none' ? ALL_ERA_VALUES.indexOf(pp.comp) : -1;
      return `${Number(pp.lat.toFixed(3))},${Number(pp.lng.toFixed(3))},${pe >= 0 ? pe : pp.era}${pv >= 0 ? ',' + pv : ''}`;
    }).join(';'));
  }

  if (activeLineType && activeLineVal !== null) {
    params.set('cl', `${activeLineType},${Number(activeLineVal.toFixed(3))}`);
  }

  window.history.replaceState({}, '', `${window.location.pathname}?${params.toString()}`);
}

// --- CLIENT-SIDE CLIMATE TILE PROTOCOL (compact binary grids + 1km coastline mask) ---
const CLIMATE_GRID_W = 3600, CLIMATE_GRID_H = 1800;
const climateGridCache = new Map();
const climateGridPending = new Map();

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

const KOPPEN_COLOR_LIST = Object.entries(COLORS).map(([k, v]) => {
  const p = v.match(/\d+/g);
  return [+k, +p[0], +p[1], +p[2]];
});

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

let _emptyTileBuf = null;
async function getEmptyTileBuffer() {
  if (_emptyTileBuf) return _emptyTileBuf;
  const c = document.createElement('canvas');
  c.width = 1; c.height = 1;
  _emptyTileBuf = await new Promise(res => c.toBlob(b => b.arrayBuffer().then(res), 'image/png'));
  return _emptyTileBuf;
}

function getBaseUrl() {
  return window.location.origin + window.location.pathname.substring(0, window.location.pathname.lastIndexOf('/') + 1);
}

async function loadClimateGrid(era, key) {
  const cacheKey = `${era}/${key}`;
  if (climateGridCache.has(cacheKey)) return climateGridCache.get(cacheKey);
  if (climateGridPending.has(cacheKey)) return climateGridPending.get(cacheKey);

  const p = (async () => {
    const resp = await fetch(`${getBaseUrl()}${era}/data/${key}.bin.gz`);
    if (!resp.ok) throw new Error(`Failed to load ${cacheKey}: ${resp.status}`);
    const ds = new DecompressionStream('gzip');
    const ab = await new Response(resp.body.pipeThrough(ds)).arrayBuffer();
    const arr = key.startsWith('t_') ? new Int16Array(ab)
      : (key === 'p_max' || key === 'p_min') ? new Uint8Array(ab)
      : new Uint16Array(ab);
    const maxEntries = window.innerWidth < 600 ? 36 : 72;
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

function createTileCanvas() {
  const c = document.createElement('canvas');
  c.width = 256;
  c.height = 256;
  return c;
}

const koppenMaskCache = new Map();
const koppenMaskPending = new Map();

async function fetchKoppenMaskPixels(era, z, x, y, signal) {
  const key = `${era}/${z}/${x}/${y}`;
  if (koppenMaskCache.has(key)) return koppenMaskCache.get(key);
  if (koppenMaskPending.has(key)) return koppenMaskPending.get(key);

  const p = (async () => {
    const resp = await fetch(`${getBaseUrl()}${era}/tiles_koppen/${z}/${x}/${y}.png?v=3`, { signal });
    if (!resp.ok) {
      koppenMaskCache.set(key, null);
      koppenMaskPending.delete(key);
      return null;
    }
    const blob = await resp.blob();
    const bmp = await createImageBitmap(blob);
    const c = createTileCanvas();
    const ctx = c.getContext('2d', { willReadFrequently: true });
    ctx.drawImage(bmp, 0, 0, 256, 256);
    bmp.close();
    const pixels = ctx.getImageData(0, 0, 256, 256).data;
    if (koppenMaskCache.size >= 96) {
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

function encodeTilePng(rgba) {
  return createImageBitmap(new ImageData(rgba, 256, 256));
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

const _tileWorker = (typeof Worker !== 'undefined' && typeof OffscreenCanvas !== 'undefined')
  ? new Worker('tile-worker.js?v=5')
  : null;
let _tileReqId = 0;
const _tilePending = new Map();
if (_tileWorker) {
  _tileWorker.onmessage = (e) => {
    const { id, bmp, error } = e.data;
    const entry = _tilePending.get(id);
    if (!entry) { if (bmp) bmp.close(); return; }
    _tilePending.delete(id);
    if (error) entry.reject(new Error(error));
    else entry.resolve({ data: bmp });
  };
}

maplibregl.addProtocol('climate', async (params, abortController) => {
  if (_tileWorker) {
    return new Promise((resolve, reject) => {
      const id = ++_tileReqId;
      _tilePending.set(id, { resolve, reject });
      if (abortController && abortController.signal) {
        abortController.signal.addEventListener('abort', () => {
          _tilePending.delete(id);
          reject(new DOMException('Aborted', 'AbortError'));
        }, { once: true });
      }
      _tileWorker.postMessage({
        id,
        url: params.url,
        baseUrl: getBaseUrl(),
        isMobile: window.innerWidth < 600
      });
    });
  }
  const cleanUrl = params.url.split('?')[0];
  const parts = cleanUrl.replace('climate://', '').split('/');
  const mode = parts[0];
  const signal = abortController.signal;

  if (mode === 'single') {
    const type = parts[1];
    const y = +parts[parts.length - 1], x = +parts[parts.length - 2], z = +parts[parts.length - 3];
    const m = parts[parts.length - 4];
    const era = parts.slice(2, parts.length - 4).join('/');
    const gridKey = type === 'temp' ? `t_${m}` : type === 'precip' ? `p_${m}` : type === 'precip_max' ? 'p_max' : 'p_min';
    const [mask, grid] = await Promise.all([
      fetchKoppenMaskPixels(era, z, x, y, signal),
      loadClimateGrid(era, gridKey)
    ]);
    if (!mask) return { data: await getEmptyTileBuffer() };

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
    return { data: await encodeTilePng(out) };
  }

  if (mode === 'compare') {
    const type = parts[1];
    const y = +parts[parts.length - 1], x = +parts[parts.length - 2], z = +parts[parts.length - 3];
    const m = parts[parts.length - 4];
    // era1 and era2 may each contain a '/' (e.g. 2041_2070/ssp126), so encode '/' as '~' in URL
    const era1 = parts[2].replace('~', '/');
    const era2 = parts[3].replace('~', '/');

    if (type === 'koppen') {
      const [m1, m2] = await Promise.all([
        fetchKoppenMaskPixels(era1, z, x, y, signal),
        fetchKoppenMaskPixels(era2, z, x, y, signal)
      ]);
      if (!m1 || !m2) return { data: await getEmptyTileBuffer() };
      const out = new Uint8ClampedArray(256 * 256 * 4);
      for (let o = 0; o < out.length; o += 4) {
        if (m1[o + 3] < 128) continue;
        const c1 = rgbToKoppenClass(m1[o], m1[o + 1], m1[o + 2]);
        const c2 = rgbToKoppenClass(m2[o], m2[o + 1], m2[o + 2]);
        let rawDiff = c2 - c1;
        // Reverse A<->B shifts: A (1-3) -> B (4-7) is drier (warmer/drier), B -> A is wetter (cooler/wetter)
        if ((c1 <= 3 && c2 >= 4 && c2 <= 7) || (c2 <= 3 && c1 >= 4 && c1 <= 7)) {
          rawDiff = -rawDiff;
        }
        const diff = Math.max(-3, Math.min(3, rawDiff));
        const rgb = KOPPEN_SHIFT_RGB[String(diff)];
        out[o] = rgb[0]; out[o + 1] = rgb[1]; out[o + 2] = rgb[2]; out[o + 3] = 255;
      }
      return { data: await encodeTilePng(out) };
    }

    const gridKey = type === 'temp' ? `t_${m}` : type === 'precip' ? `p_${m}` : type === 'precip_max' ? 'p_max' : 'p_min';
    const [mask, g1, g2] = await Promise.all([
      fetchKoppenMaskPixels(era1, z, x, y, signal),
      loadClimateGrid(era1, gridKey),
      loadClimateGrid(era2, gridKey)
    ]);
    if (!mask) return { data: await getEmptyTileBuffer() };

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
        let hue = 120;
        if (type === 'temp') {
          const diffF = ((g2[gi] - g1[gi]) * 0.1) * 1.8;
          hue = diffF >= 0
            ? 120 * (1 - Math.min(1, diffF / 8.0))
            : 120 + 120 * Math.min(1, Math.abs(diffF) / 4.0);
        } else if (type === 'precip') {
          const isAnnual = m === '12';
          const p1 = g1[gi] * (isAnnual ? 1.2 : 0.1), p2 = g2[gi] * (isAnnual ? 1.2 : 0.1);
          const diffPct = (p2 - p1) / Math.max(Math.abs(p1), isAnnual ? 50.0 : 15.0) * 100.0;
          const norm = Math.min(1, Math.abs(diffPct) / 50.0);
          hue = diffPct >= 0 ? 120 + 120 * norm : 120 * (1 - norm);
        } else {
          // Circular month shift (-6..+6 months) using MONTH_EXTREME_RGB with July (idx 6) = 0 (no change)
          const diff = ((g2[gi] - g1[gi] + 18) % 12) - 6;
          const rgb = MONTH_EXTREME_RGB[(diff + 6) % 12];
          out[o] = rgb[0]; out[o + 1] = rgb[1]; out[o + 2] = rgb[2]; out[o + 3] = 255;
          continue;
        }
        const hi = Math.max(0, Math.min(360, Math.round(hue))) * 3;
        out[o] = HUE_50_LUT[hi]; out[o + 1] = HUE_50_LUT[hi + 1]; out[o + 2] = HUE_50_LUT[hi + 2]; out[o + 3] = 255;
      }
    }
    return { data: await encodeTilePng(out) };
  }

  return { data: await getEmptyTileBuffer() };
});

const HISTORICAL_ERAS = ["1901_1930", "1931_1960", "1961_1990", "1991_2020"];
const FUTURE_PERIODS = ["2041_2070", "2071_2099"];
const SSP_OPTIONS = [
  { id: 'ssp119', label: '1-1.9' },
  { id: 'ssp126', label: '1-2.6' },
  { id: 'ssp245', label: '2-4.5' },
  { id: 'ssp370', label: '3-7.0' },
  { id: 'ssp434', label: '4-3.4' },
  { id: 'ssp460', label: '4-6.0' },
  { id: 'ssp585', label: '5-8.5' }
];
const ALL_PERIOD_SLOTS = [...HISTORICAL_ERAS, ...FUTURE_PERIODS];

function getEraSortKey(eraVal) {
  if (!eraVal || eraVal === 'none') return -1;
  const base = eraVal.split('/')[0];
  const pIdx = ALL_PERIOD_SLOTS.indexOf(base);
  const ssp = eraVal.split('/')[1];
  const sIdx = ssp ? SSP_OPTIONS.findIndex(s => s.id === ssp) : 0;
  return pIdx * 10 + Math.max(0, sIdx);
}

function formatEraLabel(eraVal, short = false) {
  if (!eraVal || eraVal === 'none') return 'Compare to...';
  if (eraVal.includes('/')) {
    const [period, ssp] = eraVal.split('/');
    const sspObj = SSP_OPTIONS.find(s => s.id === ssp);
    const sspLabel = sspObj ? sspObj.label : ssp;
    return `${period.replace('_', '-')} (${sspLabel})`;
  }
  return short ? eraVal.replace('_', '-') : `${eraVal.replace('_', '-')} Averages`;
}

function getPreferredFutureSsp(otherSelectEl) {
  const otherVal = otherSelectEl ? otherSelectEl.value : '';
  if (otherVal && otherVal.includes('/')) {
    return otherVal.split('/')[1];
  }
  return 'ssp245';
}

function populateHiddenFutureOptions(selectEl) {
  FUTURE_PERIODS.forEach(period => {
    SSP_OPTIONS.forEach(ssp => {
      const val = `${period}/${ssp.id}`;
      if (!Array.from(selectEl.options).some(o => o.value === val)) {
        const opt = document.createElement('option');
        opt.value = val;
        opt.textContent = formatEraLabel(val);
        selectEl.appendChild(opt);
      }
    });
  });
}

function initCascadingEraDropdown(selectEl, otherSelectEl, wrapId, btnId, menuId, includeNone, urlParamKey) {
  populateHiddenFutureOptions(selectEl);
  const shortKey = urlParamKey === 'era' ? 'e' : 'v';
  const rawUrlVal = urlParams.get(shortKey) || (urlParamKey ? urlParams.get(urlParamKey) : null);
  const uv = decodeEraParam(rawUrlVal);
  if (uv && Array.from(selectEl.options).some(o => o.value === uv)) {
    selectEl.value = uv;
  }
  const wrap = document.getElementById(wrapId);
  const btn = document.getElementById(btnId);
  const menu = document.getElementById(menuId);
  if (!wrap || !btn || !menu) return;

  const syncBtn = () => {
    btn.textContent = formatEraLabel(selectEl.value);
    menu.querySelectorAll('.era-menu-item, .era-submenu-item').forEach(el => {
      const v = el.dataset.value;
      const isActive = Boolean(v === selectEl.value || (el.dataset.period && selectEl.value.startsWith(el.dataset.period + '/')));
      el.classList.toggle('active', isActive);
    });
  };

  const setVal = (val) => {
    if (selectEl.value !== val) {
      selectEl.value = val;
      selectEl.dispatchEvent(new Event('change'));
    }
    syncBtn();
    menu.querySelectorAll('.era-menu-item.sub-open').forEach(el => el.classList.remove('sub-open'));
    wrap.classList.remove('open');
  };

  let html = '';
  if (includeNone) {
    html += `<div class="era-menu-item" data-value="none">Compare to...</div>`;
  }
  HISTORICAL_ERAS.forEach(era => {
    html += `<div class="era-menu-item" data-value="${era}">${era.replace('_', '-')} Averages</div>`;
  });
  FUTURE_PERIODS.forEach(period => {
    html += `
      <div class="era-menu-item has-sub" data-period="${period}">
        <span>${period.replace('_', '-')}</span>
        <span class="era-menu-arrow">&#9656;</span>
        <div class="era-submenu">
          ${SSP_OPTIONS.map(s => `<div class="era-submenu-item" data-value="${period}/${s.id}">${s.label}</div>`).join('')}
        </div>
      </div>`;
  });
  menu.innerHTML = html;

  btn.addEventListener('click', (e) => {
    e.stopPropagation();
    const wasOpen = wrap.classList.contains('open');
    document.querySelectorAll('.era-dropdown-wrap.open').forEach(w => w.classList.remove('open'));
    if (!wasOpen) wrap.classList.add('open');
  });

  menu.addEventListener('click', (e) => {
    e.stopPropagation();
    const sub = e.target.closest('.era-submenu-item');
    if (sub) { setVal(sub.dataset.value); return; }
    const item = e.target.closest('.era-menu-item');
    if (!item) return;
    if (item.dataset.period) {
      if (window.innerWidth < 600) {
        const wasOpen = item.classList.contains('sub-open');
        menu.querySelectorAll('.era-menu-item.sub-open').forEach(el => el.classList.remove('sub-open'));
        if (!wasOpen) item.classList.add('sub-open');
        return;
      }
      const ssp = getPreferredFutureSsp(otherSelectEl);
      setVal(`${item.dataset.period}/${ssp}`);
    } else if (item.dataset.value) {
      setVal(item.dataset.value);
    }
  });

  // Wheel scrolling over the button steps through periods, skipping the option selected in the other dropdown
  const slots = includeNone ? ['none', ...ALL_PERIOD_SLOTS] : [...ALL_PERIOD_SLOTS];
  const resolveSlotVal = (slot) => FUTURE_PERIODS.includes(slot)
    ? `${slot}/${getPreferredFutureSsp(otherSelectEl)}`
    : slot;
  btn.addEventListener('wheel', (e) => {
    e.preventDefault();
    const curBase = selectEl.value.split('/')[0];
    let idx = slots.indexOf(curBase);
    if (idx < 0) idx = 0;
    const dir = e.deltaY > 0 ? 1 : -1;
    let nextIdx = idx + dir;
    while (nextIdx >= 0 && nextIdx < slots.length) {
      const nextSlot = slots[nextIdx];
      const nextVal = resolveSlotVal(nextSlot);
      if (nextSlot !== 'none' && otherSelectEl && nextVal === otherSelectEl.value) {
        nextIdx += dir;
        continue;
      }
      setVal(nextVal);
      break;
    }
  }, { passive: false });

  selectEl.addEventListener('change', syncBtn);
  syncBtn();
}

document.addEventListener('click', () => {
  document.querySelectorAll('.era-dropdown-wrap.open').forEach(w => w.classList.remove('open'));
  document.querySelectorAll('.era-menu-item.sub-open').forEach(el => el.classList.remove('sub-open'));
});

initCascadingEraDropdown(eraSelect, compareSelect, 'era-dropdown-wrap', 'era-dropdown-btn', 'era-dropdown-menu', false, 'era');
initCascadingEraDropdown(compareSelect, eraSelect, 'compare-dropdown-wrap', 'compare-dropdown-btn', 'compare-dropdown-menu', true, 'comp');

let _layerGen = 0;
function updateLayers() {
  const era = eraSelect.value;
  const comp = compareSelect.value;
  let isCompare = (comp !== 'none' && era !== comp);

  let era1 = era;
  let era2 = comp;
  if (isCompare && getEraSortKey(era1) > getEraSortKey(era2)) [era1, era2] = [era2, era1];
  const lType = currentLayerType;
  const m = currentMonth;
  const gen = ++_layerGen;
  let tileUrl = "";
  if (isCompare) {
    if (lType === 'koppen' || lType === 'temp' || lType === 'precip' || lType === 'precip_max' || lType === 'precip_min') {
      tileUrl = `climate://compare/${lType}/${era1.replace('/', '~')}/${era2.replace('/', '~')}/${m}/{z}/{x}/{y}?g=${gen}`;
    }
  } else {
    if (lType === 'koppen') tileUrl = `${getBaseUrl()}${era}/tiles_koppen/{z}/{x}/{y}.png?v=3&g=${gen}`;
    else if (lType === 'temp' || lType === 'precip' || lType === 'precip_max' || lType === 'precip_min') {
      tileUrl = `climate://single/${lType}/${era}/${m}/{z}/{x}/{y}?g=${gen}`;
    }
  }

  const op = opacitySlider.value / 100;
  const mText = m == "12" ? "Annual" : ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][m];
  const statusEl = document.getElementById('status');
  const e1Lbl = formatEraLabel(era1, true), e2Lbl = formatEraLabel(era2, true), eLbl = formatEraLabel(era, true);

  if (lType === 'none') {
    statusEl.innerText = "Click map for data";
    updateLegend('none');
  } else if (lType === 'koppen') {
    statusEl.innerText = isCompare ? `Köppen Change [${e1Lbl} vs ${e2Lbl}]` : `Köppen DB Active [${eLbl}]`;
    updateLegend('koppen', isCompare);
  } else if (lType === 'precip') {
    statusEl.innerText = isCompare ? `Precipitation Change (${mText}) [${e1Lbl} vs ${e2Lbl}]` : `Precipitation Active (${mText}) [${eLbl}]`;
    updateLegend('precip', isCompare);
  } else if (lType === 'temp') {
    statusEl.innerText = isCompare ? `Temperature Change (${mText}) [${e1Lbl} vs ${e2Lbl}]` : `Temperature Active (${mText}) [${eLbl}]`;
    updateLegend('temp', isCompare);
  } else if (lType === 'precip_max') {
    statusEl.innerText = isCompare ? `Wettest Month Shift [${e1Lbl} vs ${e2Lbl}]` : `Month of Greatest Precipitation [${eLbl}]`;
    updateLegend('precip_max', isCompare);
  } else if (lType === 'precip_min') {
    statusEl.innerText = isCompare ? `Driest Month Shift [${e1Lbl} vs ${e2Lbl}]` : `Month of Least Precipitation [${eLbl}]`;
    updateLegend('precip_min', isCompare);
  }

  const source = map.getSource('data-source');
  if (source && tileUrl) {
    source.setTiles([tileUrl]);
    if (typeof source.reload === 'function') source.reload();
    map.setLayoutProperty('data-layer', 'visibility', 'visible');
    map.setPaintProperty('data-layer', 'raster-opacity', op);
    if (map.getLayer('hillshade-layer')) map.moveLayer('hillshade-layer'); // ENFORCE OVER DATA
    if (map.getLayer('state-borders-layer')) map.moveLayer('state-borders-layer');
    if (map.getLayer('borders-layer')) map.moveLayer('borders-layer'); // ENFORCE TOP
    if (map.getLayer('coordinate-line-border-layer')) map.moveLayer('coordinate-line-border-layer');
    if (map.getLayer('coordinate-line-layer')) map.moveLayer('coordinate-line-layer');
    map.triggerRepaint();
  } else if (source) {
    map.setLayoutProperty('data-layer', 'visibility', 'none');
  }
  syncUrl();
}

function updateLegend(type, isCompare) {
  const titleEl = document.getElementById('layer-title');
  const contentEl = document.getElementById('legend-content');
  const isMetric = unitsSelect.value === 'metric';
  const mText = currentMonth === "12" ? "Annual" : ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'][currentMonth];

  if (type === 'none') { titleEl.innerText = ""; contentEl.innerHTML = ""; return; }

  if (type === 'koppen') {
    titleEl.innerText = isCompare ? "Köppen Category Shift" : "Köppen-Geiger Class";
    if (isCompare) {
      const shiftColors = ['#8000ff', '#0000ff', '#00ffff', '#00ff00', '#ffff00', '#ff8000', '#ff0000'];
      contentEl.innerHTML = `
        <div class="gradient-bar" style="display:flex; overflow:hidden;">${shiftColors.map(c => `<div style="flex:1; background:${c};"></div>`).join('')}</div>
        <div class="legend-labels"><span>Cooler/Wetter</span><span>Same</span><span>Warmer/Drier</span></div>
      `;
    } else contentEl.innerHTML = `<div style="font-size:10px; color:#888;">Color indicates climate zone classification</div>`;
  } else if (type === 'temp') {
    titleEl.innerText = isCompare ? `${mText} Temperature Change` : `${mText} Average Temperature`;
    const t1 = isMetric ? "-2.2°C" : "-4°F";
    const t2 = isMetric ? "+4.4°C" : "+8°F";
    const tMin = isMetric ? "-40°C" : "-40°F";
    const tMax = isMetric ? "40°C" : "104°F";
    const tempGradient = isCompare ?
      `linear-gradient(to right, hsl(240, 100%, 50%), hsl(180, 100%, 50%), hsl(120, 100%, 50%), hsl(60, 100%, 50%), hsl(0, 100%, 50%))` :
      `linear-gradient(to right,
      hsl(314, 22.1%, 73.3%) 0%,
      hsl(311.1, 39.7%, 45.5%) 6.25%,
      hsl(280.5, 31.7%, 50.6%) 18.6%,
      hsl(178.1, 46.3%, 73.7%) 31.1%,
      hsl(172.9, 39.9%, 58.2%) 39.8%,
      hsl(195.5, 40.3%, 56.7%) 44.8%,
      hsl(217.1, 47.9%, 57.1%) 50%,
      hsl(152.6, 29.5%, 37.8%) 51.1%,
      hsl(69.3, 71.9%, 33.5%) 62.3%,
      hsl(44.9, 96.8%, 48.4%) 76.1%,
      hsl(16.8, 81.8%, 50.4%) 87.3%,
      hsl(13.8, 92.7%, 28.6%) 100%)`;
    const tMid = isCompare ? "0" : (isMetric ? "0°" : "32°F");
    contentEl.innerHTML = `
      <div class="gradient-bar" style="background: ${tempGradient};"></div>
      <div class="legend-labels"><span>${isCompare ? t1 : tMin}</span><span>${tMid}</span><span>${isCompare ? t2 : tMax}</span></div>
    `;
  } else if (type === 'precip') {
    titleEl.innerText = isCompare ? `${mText} Precipitation Change` : `${mText} Average Precipitation`;
    if (isCompare) {
      contentEl.innerHTML = `
        <div class="gradient-bar" style="background: linear-gradient(to right, hsl(0, 100%, 50%), hsl(60, 100%, 50%), hsl(120, 100%, 50%), hsl(180, 100%, 50%), hsl(240, 100%, 50%));"></div>
        <div class="legend-labels"><span>Drier</span><span>Stable</span><span>Wetter</span></div>
      `;
    } else {
      const isAnnual = currentMonth === "12";
      const pMid = isMetric ? (isAnnual ? "2200mm" : "185mm") : (isAnnual ? "86in" : "7.3in");
      const pMax = isMetric ? (isAnnual ? "6000mm" : "500mm") : (isAnnual ? "240in" : "20in");
      contentEl.innerHTML = `
        <div class="gradient-bar" style="background: linear-gradient(to right, hsl(0, 100%, 40%) 0%, hsl(60, 100%, 40%) 11%, hsl(120, 100%, 40%) 31%, hsl(180, 100%, 40%) 56%, hsl(240, 100%, 40%) 83%, hsl(270, 100%, 40%) 100%);"></div>
        <div class="legend-labels"><span>0</span><span>${pMid}</span><span>${pMax}</span></div>
      `;
    }
  } else if (type === 'precip_max' || type === 'precip_min') {
    if (isCompare) {
      titleEl.innerText = type === 'precip_max' ? "Wettest Month Shift" : "Driest Month Shift";
      const shiftSteps = [-6, -5, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 6];
      const segs = shiftSteps.map(d => {
        const rgb = MONTH_EXTREME_RGB[(d + 6) % 12];
        const flex = (d === -6 || d === 6) ? '0.5' : '1';
        return `<div style="flex:${flex}; background:rgb(${rgb[0]}, ${rgb[1]}, ${rgb[2]});"></div>`;
      }).join('');
      contentEl.innerHTML = `
        <div class="gradient-bar" style="display:flex; overflow:hidden;">${segs}</div>
        <div class="legend-labels"><span>Earlier (-6m)</span><span>Same</span><span>Later (+6m)</span></div>
      `;
    } else {
      titleEl.innerText = type === 'precip_max' ? "Wettest Month" : "Driest Month";
      const monthColors = [
        'rgb(194, 9, 86)', 'rgb(204, 0, 199)', 'rgb(122, 0, 204)', 'rgb(0, 91, 204)',
        'rgb(6, 151, 197)', 'rgb(2, 201, 148)', 'rgb(2, 201, 33)', 'rgb(146, 204, 0)',
        'rgb(204, 162, 0)', 'rgb(204, 118, 0)', 'rgb(204, 61, 0)', 'rgb(204, 0, 0)'
      ];
      const monthAbbr = ['J', 'F', 'M', 'A', 'M', 'J', 'J', 'A', 'S', 'O', 'N', 'D'];
      contentEl.innerHTML = `
        <div class="gradient-bar" style="display:flex; overflow:hidden;">${monthColors.map(c => `<div style="flex:1; background:${c};"></div>`).join('')}</div>
        <div class="legend-labels" style="display:flex;">${monthAbbr.map(m => `<span style="flex:1; text-align:center;">${m}</span>`).join('')}</div>
      `;
    }
  }
}

updateLayers();

if (window.innerWidth >= 600) {
  let syncUrlTimeout;
  map.on('moveend', () => {
    clearTimeout(syncUrlTimeout);
    syncUrlTimeout = setTimeout(syncUrl, 150);
  });
  map.on('pitchend', () => {
    clearTimeout(syncUrlTimeout);
    syncUrlTimeout = setTimeout(syncUrl, 150);
  });
  map.on('rotateend', () => {
    clearTimeout(syncUrlTimeout);
    syncUrlTimeout = setTimeout(syncUrl, 150);
  });
}

map.on('popupopen', () => {
  isPopupOpen = activePopups.length > 0;
  syncUrl();
});
map.on('popupclose', () => {
  isPopupOpen = activePopups.length > 0;
  if (activePopups.length === 0) {
    document.querySelectorAll('.maplibregl-marker').forEach(m => m.remove());
  }
  syncUrl();
});

function maybeRefresh() {
  if (activePopups.length > 0) {
    const popupsToRefresh = [...activePopups];
    popupsToRefresh.forEach(item => {
      queryLocation(item.latLng.lat, item.latLng.lng, true, false, item);
    });
  }
}

unitsSelect.addEventListener('change', () => {
  localStorage.setItem('climate_units', unitsSelect.value);
  updateLayers();
  updateAllPopups();
  updateLegend(currentLayerType, isCompareMode());
});
opacitySlider.addEventListener('input', (e) => {
  const op = e.target.value / 100;
  localStorage.setItem('climate_opacity', e.target.value);
  if (map.getLayer('data-layer')) {
    map.setPaintProperty('data-layer', 'raster-opacity', op);
  }
});

document.getElementById('opacity-row').addEventListener('wheel', (e) => {
  e.preventDefault();
  const delta = e.deltaY > 0 ? -5 : 5;
  opacitySlider.value = Math.min(100, Math.max(0, parseInt(opacitySlider.value) + delta));
  opacitySlider.dispatchEvent(new Event('input'));
});

eraSelect.addEventListener('change', () => { updateLayers(); maybeRefresh(); });
compareSelect.addEventListener('change', () => { updateLayers(); maybeRefresh(); });

// Location Search Logic
const searchInput = document.getElementById('location-search');
const searchResults = document.getElementById('search-results');
let searchTimeout;

searchInput.addEventListener('input', (e) => {
  clearTimeout(searchTimeout);
  const q = e.target.value.trim();
  if (q.length < 3) {
    searchResults.style.display = 'none';
    return;
  }
  searchTimeout = setTimeout(() => {
    fetch(`https://nominatim.openstreetmap.org/search?format=json&q=${encodeURIComponent(q)}&limit=5`)
      .then(res => res.json())
      .then(data => {
        if (data.length === 0) {
          searchResults.innerHTML = '<div style="padding: 8px 10px; font-size: 12px;">No results found</div>';
        } else {
          searchResults.innerHTML = data.map(item => `
            <div class="search-result-item" data-lat="${item.lat}" data-lon="${item.lon}">
              ${item.display_name}
            </div>
          `).join('');
        }
        searchResults.style.display = 'block';
      })
      .catch(err => console.error('Search error:', err));
  }, 400);
});

function triggerLocationQuery(lat, lng, isClick = false) {
  const clampedLat = Math.max(-90, Math.min(90, lat));
  const wrappedLng = ((lng + 180) % 360 + 360) % 360 - 180;
  lockedTooltipCoords = buildCoordsHtml(lat, lng);
  lastLatLng = { lat: clampedLat, lng: wrappedLng };
  isPopupOpen = true;
  syncUrl();
  queryLocation(lat, lng, false, isClick);
}

searchInput.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') {
    e.preventDefault();
    const firstResult = searchResults.querySelector('.search-result-item');
    if (firstResult) {
      firstResult.click();
    }
  }
});

searchResults.addEventListener('click', (e) => {
  const item = e.target.closest('.search-result-item');
  if (item) {
    const lat = parseFloat(item.dataset.lat);
    const lon = parseFloat(item.dataset.lon);

    // Setup popup state and query IMMEDIATELY, exactly like a real click
    triggerLocationQuery(lat, lon);

    // Jump instantly to location without animation
    map.jumpTo({ center: [lon, lat], zoom: 8 });


    // Clean up
    searchResults.style.display = 'none';
    searchInput.value = '';
    searchInput.blur();
  }
});


// Close search results if clicked outside
document.addEventListener('click', (e) => {
  if (!searchInput.contains(e.target) && !searchResults.contains(e.target)) {
    searchResults.style.display = 'none';
  }
});

// Mobile Search Logic
window.openMobileSearch = () => {
  const modal = document.getElementById('mobile-search-modal');
  modal.style.display = 'flex';
  document.getElementById('mobile-search-input').focus();
};

window.closeMobileSearch = () => {
  const modal = document.getElementById('mobile-search-modal');
  modal.style.display = 'none';
  document.getElementById('mobile-search-input').value = '';
  document.getElementById('mobile-search-results').innerHTML = '';
};

const mobileSearchInput = document.getElementById('mobile-search-input');
const mobileSearchResults = document.getElementById('mobile-search-results');
let mobileSearchTimeout;

mobileSearchInput.addEventListener('input', (e) => {
  clearTimeout(mobileSearchTimeout);
  const q = e.target.value.trim();
  if (q.length < 3) {
    mobileSearchResults.innerHTML = '';
    return;
  }
  mobileSearchTimeout = setTimeout(() => {
    fetch(`https://nominatim.openstreetmap.org/search?format=json&q=${encodeURIComponent(q)}&limit=8`)
      .then(res => res.json())
      .then(data => {
        if (data.length === 0) {
          mobileSearchResults.innerHTML = '<div style="padding: 15px 20px; font-size: 14px; color: var(--text-dim);">No results found</div>';
        } else {
          mobileSearchResults.innerHTML = data.map(item => `
            <div class="mobile-result-item" data-lat="${item.lat}" data-lon="${item.lon}">
              ${item.display_name}
            </div>
          `).join('');
        }
      })
      .catch(err => console.error('Search error:', err));
  }, 400);
});

mobileSearchResults.addEventListener('click', (e) => {
  const item = e.target.closest('.mobile-result-item');
  if (item) {
    const lat = parseFloat(item.dataset.lat);
    const lon = parseFloat(item.dataset.lon);
    triggerLocationQuery(lat, lon);
    map.jumpTo({ center: [lon, lat], zoom: 8 });
    closeMobileSearch();
  }
});

mobileSearchInput.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') {
    e.preventDefault();
    const firstResult = mobileSearchResults.querySelector('.mobile-result-item');
    if (firstResult) {
      firstResult.click();
    }
  }
});

window.toggleSettings = (e) => {
  e.stopPropagation();
  document.getElementById('settings-menu').classList.toggle('show');
};

window.addEventListener('click', (e) => {
  if (!e.target.closest('#settings-menu') && !e.target.closest('#settings-btn')) {
    document.getElementById('settings-menu').classList.remove('show');
  }
});

map.on('dragstart', () => {
  document.getElementById('settings-menu').classList.remove('show');
});

const settingsMenuEl = document.getElementById('settings-menu');
settingsMenuEl.addEventListener('click', (e) => e.stopPropagation());
settingsMenuEl.addEventListener('touchstart', (e) => e.stopPropagation(), { passive: true });

function loadStoredSettings() {
  const storedTheme = localStorage.getItem('climate_theme');
  if (storedTheme) {
    document.getElementById('theme').value = storedTheme;
    if (storedTheme === 'light') document.body.classList.add('light-mode');
    else document.body.classList.remove('light-mode');
  }
  const storedBasemap = localStorage.getItem('climate_basemap') || 'topo';
  const storedUnits = localStorage.getItem('climate_units');
  const storedOpacity = localStorage.getItem('climate_opacity');
  const storedProjection = localStorage.getItem('climate_projection') || 'mercator';

  if (storedBasemap) {
    basemapSelect.value = storedBasemap;
    currentBasemapId = storedBasemap;
  }
  setupBasemap(currentBasemapId);

  if (storedUnits) unitsSelect.value = storedUnits;
  if (storedOpacity) opacitySlider.value = storedOpacity;
  if (storedProjection) {
    projectionSelect.value = storedProjection;
    if (storedProjection === 'globe') map.setProjection({ type: 'globe' });
    else { map.setProjection({ type: 'mercator' }); map.dragRotate.disable(); }
  }

  const terrainSelect = document.getElementById('terrain-select');
  const storedTerrain = localStorage.getItem('climate_terrain');
  if (storedTerrain) {
    terrainSelect.value = storedTerrain;
  } else {
    const storedHill = localStorage.getItem('climate_hillshade') === 'true';
    terrainSelect.value = storedHill ? '3d' : 'off';
  }

  const bordersMode = localStorage.getItem('climate_borders_mode');
  if (bordersMode) document.getElementById('borders-select').value = bordersMode;


  applyTerrainState();

  const storedExag = localStorage.getItem('climate_exaggeration');
  if (storedExag) document.getElementById('terrain-exaggeration').value = storedExag;
}

const themeSelect = document.getElementById('theme');
themeSelect.addEventListener('change', () => {
  const val = themeSelect.value;
  if (val === 'light') document.body.classList.add('light-mode');
  else document.body.classList.remove('light-mode');
  localStorage.setItem('climate_theme', val);
  updateAllPopups();
});


window.setLayer = (type, month) => {
  if (type) currentLayerType = type;
  if (month !== undefined) currentMonth = String(month);
  updateLayers();
  maybeRefresh();
};

function makeSelectScrollable(selectEl) {
  selectEl.addEventListener('wheel', (e) => {
    e.preventDefault();
    const delta = e.deltaY > 0 ? 1 : -1;
    let newIndex = selectEl.selectedIndex + delta;
    if (newIndex >= 0 && newIndex < selectEl.options.length) {
      selectEl.selectedIndex = newIndex;
      selectEl.dispatchEvent(new Event('change'));
    }
  }, { passive: false });
}

makeSelectScrollable(eraSelect);
makeSelectScrollable(compareSelect);
makeSelectScrollable(themeSelect);
makeSelectScrollable(basemapSelect);
makeSelectScrollable(unitsSelect);
makeSelectScrollable(projectionSelect);
makeSelectScrollable(document.getElementById('terrain-select'));
const bordersSelect = document.getElementById('borders-select');
if (bordersSelect) makeSelectScrollable(bordersSelect);

document.getElementById('status').innerText = "Click map to load high-res climate data";

function getTempColor(t) {
  const points = [
    { t: -70.15, h: 314.0, s: 0.0, l: 100.0 },
    { t: -60.0, h: 314.0, s: 0.0, l: 98.0 },
    { t: -50.0, h: 314.0, s: 8.0, l: 92.0 },
    { t: -40.0, h: 314.0, s: 22.1, l: 73.3 },
    { t: -35.0, h: 311.1, s: 39.7, l: 45.5 },
    { t: -25.15, h: 280.5, s: 31.7, l: 50.6 },
    { t: -15.15, h: 178.1, s: 46.3, l: 73.7 },
    { t: -8.15, h: 172.9, s: 39.9, l: 58.2 },
    { t: -4.15, h: 195.5, s: 40.3, l: 56.7 },
    { t: 0.0, h: 217.1, s: 47.9, l: 57.1 },
    { t: 0.85, h: 152.6, s: 29.5, l: 37.8 },
    { t: 9.85, h: 69.3, s: 71.9, l: 33.5 },
    { t: 20.85, h: 44.9, s: 96.8, l: 48.4 },
    { t: 29.85, h: 16.8, s: 81.8, l: 50.4 },
    { t: 46.85, h: 11.8, s: 100.0, l: 13.9 }
  ];
  let clamped = Math.max(-70.15, Math.min(46.85, t));
  let h = points[0].h, s = points[0].s, l = points[0].l;
  for (let i = 0; i < points.length - 1; i++) {
    if (clamped >= points[i].t && clamped <= points[i + 1].t) {
      let ratio = (clamped - points[i].t) / (points[i + 1].t - points[i].t);
      h = points[i].h + ratio * (points[i + 1].h - points[i].h);
      s = points[i].s + ratio * (points[i + 1].s - points[i].s);
      l = points[i].l + ratio * (points[i + 1].l - points[i].l);
      break;
    }
  }
  const isLight = document.body.classList.contains('light-mode');
  if (isLight) {
    s = Math.min(100, s * 1.6);
    if (l > 50) {
      l = 50 + (l - 50) * 0.45;
    }
  }
  return `hsl(${h}, ${s}%, ${l}%)`;
}

function getPrecipColor(p) {
  let clamped = Math.max(0, Math.min(500, p));
  let curve = Math.pow(clamped / 500, 0.7);
  let hue = 270 * curve;
  const isLight = document.body.classList.contains('light-mode');
  const l = isLight ? 45 : 40;
  return `hsl(${hue}, 100%, ${l}%)`;
}

function getTrewartha(t, p, lat) {
  if (!t || !p) return { code: "N/A" };
  const annT = t.reduce((a, b) => a + b, 0) / 12;
  const annP = p.reduce((a, b) => a + b, 0);
  const isNorth = lat >= 0;
  const summerIdx = isNorth ? [3, 4, 5, 6, 7, 8] : [0, 1, 2, 9, 10, 11];
  const winterIdx = isNorth ? [0, 1, 2, 9, 10, 11] : [3, 4, 5, 6, 7, 8];
  const pSum = summerIdx.reduce((a, i) => a + p[i], 0);
  const pWin = winterIdx.reduce((a, i) => a + p[i], 0);
  const pw = (pWin / Math.max(1, annP)) * 100;
  const maxT = Math.max(...t);
  const minT = Math.min(...t);
  const maxIdx = t.indexOf(maxT);
  const minIdx = t.indexOf(minT);
  const monthNames = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const warmMonth = monthNames[maxIdx];
  const coldMonth = monthNames[minIdx];

  function getThermalInfo(temp) {
    if (temp >= 35) return { l: 'i', w: 'Severely Hot' };
    if (temp >= 28) return { l: 'h', w: 'Very Hot' };
    if (temp >= 22.2) return { l: 'a', w: 'Hot' };
    if (temp >= 18) return { l: 'b', w: 'Warm' };
    if (temp >= 10) return { l: 'l', w: 'Mild' };
    if (temp >= 0.1) return { l: 'k', w: 'Cool' };
    if (temp > -10) return { l: 'o', w: 'Cold' };
    if (temp >= -24.9) return { l: 'c', w: 'Very Cold' };
    if (temp >= -39.9) return { l: 'd', w: 'Severely Cold' };
    return { l: 'e', w: 'Extremely Cold' };
  }
  const warmInfo = getThermalInfo(maxT);
  const coldInfo = getThermalInfo(minT);
  const thermalSub = warmInfo.l + coldInfo.l;
  const coldDesc = coldInfo.w;
  const warmDesc = warmInfo.w;
  const R_cm = 2.3 * annT - 0.64 * pw + 41;
  const R_mm = R_cm * 10;

  if (annP < R_mm) {
    const type = annP < R_mm / 2 ? "Bw" : "Bs";
    return { code: type + thermalSub, coldDesc, warmDesc, coldMonth, warmMonth, minT, maxT };
  }
  const m10 = t.filter(v => v >= 10).length;
  let group = "";
  if (t.every(v => v >= 18)) group = "A";
  else if (m10 >= 8) group = "C";
  else if (m10 >= 4) group = "D";
  else if (m10 >= 1) group = "E";
  else return { code: (maxT > 0 ? "Ft" : "Fi") + thermalSub, coldDesc, warmDesc, coldMonth, warmMonth, minT, maxT };

  let sub = "";
  const pMin = Math.min(...p);
  const sMin = Math.min(...summerIdx.map(i => p[i]));
  const wMin = Math.min(...winterIdx.map(i => p[i]));
  const sMax = Math.max(...summerIdx.map(i => p[i]));
  const wMax = Math.max(...winterIdx.map(i => p[i]));

  if (group === "A") {
    if (pMin >= 60) sub = "r";
    else if (sMax >= 10 * wMin) sub = "w";
    else if (wMax >= 10 * sMin) sub = "s";
    else sub = "m";
  } else if (group === "C") {
    if (wMax >= 3 * sMin && sMin < 40) sub = "s";
    else if (sMax >= 3 * wMin && wMin < 40) sub = "w";
    else sub = "f";
  } else if (group === "D") sub = minT > 0 ? "o" : "c";
  else if (group === "E") sub = minT > -10 ? "o" : "c";

  return { code: group + sub + thermalSub, coldDesc, warmDesc, coldMonth, warmMonth, minT, maxT };
}

function clearAllPopups() {
  const toClear = [...activePopups];
  activePopups = [];
  toClear.forEach(item => {
    if (item.popup) {
      item.popup.remove();
    }
    if (item.marker) {
      item.marker.remove();
      item.marker = null;
    }
    if (item.markerCleanup) {
      item.markerCleanup();
      item.markerCleanup = null;
    }
  });
  document.querySelectorAll('.maplibregl-popup').forEach(p => p.remove());
  document.querySelectorAll('.maplibregl-marker').forEach(m => m.remove());
  window.currentPopup = null;
  window.currentMarker = null;
  isPopupOpen = false;
  syncUrl();
}
window.clearAllPopups = clearAllPopups;

function setupMobilePullDown(popup, popupEl) {
  if (!popupEl) return;
  let startY = 0;
  let currentY = 0;
  let isDragging = false;

  const onTouchStart = (e) => {
    if (e.touches.length !== 1) return;
    startY = e.touches[0].clientY;
    currentY = startY;
    isDragging = false;
    popupEl.style.transition = 'none';
  };

  const onTouchMove = (e) => {
    if (e.touches.length !== 1) return;
    currentY = e.touches[0].clientY;
    const deltaY = currentY - startY;

    if (deltaY > 0) {
      const content = popupEl.querySelector('.maplibregl-popup-content');
      const scrollTop = content ? content.scrollTop : 0;
      if (scrollTop <= 0) {
        isDragging = true;
        if (e.cancelable) e.preventDefault();
        popupEl.style.setProperty('--sheet-y', `${deltaY}px`);
      }
    } else if (isDragging) {
      popupEl.style.setProperty('--sheet-y', '0px');
    }
  };

  const onTouchEnd = () => {
    if (!isDragging) return;
    isDragging = false;
    const deltaY = currentY - startY;
    popupEl.style.transition = 'transform 0.2s cubic-bezier(0.16, 1, 0.3, 1), opacity 0.2s ease';

    if (deltaY > 60) {
      popupEl.style.setProperty('--sheet-y', '100%');
      popupEl.style.opacity = '0';
      setTimeout(() => {
        popup.remove();
      }, 200);
    } else {
      popupEl.style.setProperty('--sheet-y', '0px');
    }
  };

  const onTouchCancel = () => {
    if (isDragging) {
      isDragging = false;
      popupEl.style.transition = 'transform 0.2s cubic-bezier(0.16, 1, 0.3, 1)';
      popupEl.style.setProperty('--sheet-y', '0px');
    }
  };

  popupEl.addEventListener('touchstart', onTouchStart, { passive: true });
  popupEl.addEventListener('touchmove', onTouchMove, { passive: false });
  popupEl.addEventListener('touchend', onTouchEnd, { passive: true });
  popupEl.addEventListener('touchcancel', onTouchCancel, { passive: true });
}

let _pinIdCounter = 0;
function buildPinButtonHtml(isPinned, pinId = 0) {
  const onclick = isPinned
    ? `event.stopPropagation(); window.unpinPopup(${pinId});`
    : `event.stopPropagation(); window.pinActivePopup();`;
  const title = isPinned ? 'Unpin & remove' : 'Pin popup to top-left';
  return `<button type="button" class="popup-pin-btn${isPinned ? ' pinned' : ''}" title="${title}" onclick="${onclick}">
    <svg width="14" height="14" viewBox="0 0 24 24" fill="${isPinned ? 'currentColor' : 'none'}" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
      <path d="M12 17v5"></path>
      <path d="M9 10.76a2 2 0 0 1-1.11 1.79l-1.78.9A2 2 0 0 0 5 15.24V16a1 1 0 0 0 1 1h12a1 1 0 0 0 1-1v-.76a2 2 0 0 0-1.11-1.79l-1.78-.9A2 2 0 0 1 15 10.76V7a1 1 0 0 1 1-1 2 2 0 0 0 0-4H8a2 2 0 0 0 0 4 1 1 0 0 1 1 1z"></path>
    </svg>
  </button>`;
}

window.unpinPopup = function(pinId) {
  const idx = pinnedPopups.findIndex(p => p.id === pinId);
  if (idx !== -1) {
    if (pinnedPopups[idx].card) pinnedPopups[idx].card.remove();
    pinnedPopups.splice(idx, 1);
    syncUrl();
  }
};

window.setLayerForPinned = function(era, comp, type, month) {
  if (era && eraSelect.value !== era) {
    eraSelect.value = era;
    eraSelect.dispatchEvent(new Event('change'));
  }
  const targetComp = comp || 'none';
  if (compareSelect.value !== targetComp) {
    compareSelect.value = targetComp;
    compareSelect.dispatchEvent(new Event('change'));
  }
  setLayer(type, month);
};

function appendPinnedCard(item) {
  const container = document.getElementById('pinned-popups-container');
  if (!item || !container) return;
  const pinId = ++_pinIdCounter;
  const card = document.createElement('div');
  card.className = 'pinned-popup-card';
  const era = item.queryData.era;
  const comp = item.queryData.compareEra || 'none';
  // Rewrite setLayer(...) clicks inside pinned cards to also switch to this card's era/compare set
  const rawHtml = buildPopupHtml(item, true, pinId);
  card.innerHTML = rawHtml.replace(/setLayer\(/g, `window.setLayerForPinned('${era}','${comp}',`);
  container.appendChild(card);
  pinnedPopups.push({
    id: pinId,
    lat: item.latLng.lat,
    lng: item.latLng.lng,
    era,
    comp,
    card
  });
}

window.pinActivePopup = function() {
  if (window.innerWidth < 600 || activePopups.length === 0) return;
  const item = activePopups[activePopups.length - 1];
  if (!item) return;
  appendPinnedCard(item);
  syncUrl();
};

async function restorePinnedPopup(pin) {
  if (window.innerWidth < 600) return;
  const prevEra = eraSelect.value, prevComp = compareSelect.value;
  const wrappedLng = ((pin.lng + 180) % 360 + 360) % 360 - 180;
  const clampedLat = Math.max(-89.9, Math.min(89.9, pin.lat));
  let era1 = pin.era, era2 = pin.comp || 'none';
  if (era2 !== 'none' && getEraSortKey(era1) > getEraSortKey(era2)) [era1, era2] = [era2, era1];
  const isComp = era2 !== 'none' && era1 !== era2;

  const map_size = 256 * Math.pow(2, 7);
  const x_norm = (wrappedLng + 180) / 360;
  const y_norm = 0.5 - (Math.log(Math.tan(Math.PI / 4 + (clampedLat * Math.PI / 180) / 2)) / (2 * Math.PI));
  const px = Math.floor(x_norm * map_size), py = Math.floor(y_norm * map_size);
  if (py < 0 || py >= map_size) return;
  const tileX = Math.floor(px / 256), tileY = Math.floor(py / 256);
  const pixelX = px % 256, pixelY = py % 256;
  const pixel_lon = 360 * ((px / map_size) - 0.5);
  const pixel_lat = 90 - 360 * Math.atan(Math.exp(-(0.5 - (py / map_size)) * 2 * Math.PI)) / Math.PI;
  const gridY = Math.min(1799, Math.max(0, Math.floor((90 - pixel_lat) / 180 * 1800)));
  const gridX = (Math.floor((pixel_lon + 180) / 360 * 3600) % 3600 + 3600) % 3600;
  const cy = Math.floor(gridY / 100), cx = Math.floor(gridX / 100);

  const [rle1, rle2, chunk1, chunk2, elevMeters] = await Promise.all([
    fetchJson(`${era1}/koppen_rle/7/${tileX}/${tileY}.json`),
    isComp ? fetchJson(`${era2}/koppen_rle/7/${tileX}/${tileY}.json`) : Promise.resolve(null),
    loadPopupChunk(era1, cy, cx),
    isComp ? loadPopupChunk(era2, cy, cx) : Promise.resolve(null),
    fetchElevationMeters(clampedLat, wrappedLng)
  ]);
  const kid1 = decodeRle(rle1, pixelX, pixelY);
  const kid2 = isComp ? decodeRle(rle2, pixelX, pixelY) : 0;
  const d1_raw = chunk1 ? samplePopupChunk(chunk1, gridY, gridX) : null;
  const d2_raw = (isComp && chunk2) ? samplePopupChunk(chunk2, gridY, gridX) : null;
  if (!kid1 || !d1_raw) return;

  const item = {
    latLng: { lat: clampedLat, lng: wrappedLng },
    lockedTooltipCoords: buildCoordsHtml(clampedLat, wrappedLng),
    queryData: {
      d1: { i: kid1, t: d1_raw.t, p: d1_raw.p },
      d2: (isComp && d2_raw) ? { i: kid2 || kid1, t: d2_raw.t, p: d2_raw.p } : null,
      isCompare: isComp && d2_raw,
      era: pin.era,
      compareEra: pin.comp || 'none',
      elevation: elevMeters !== null && !isNaN(elevMeters) ? elevMeters : null
    }
  };
  appendPinnedCard(item);
}

function buildPopupHtml(item, isPinned = false, pinId = 0) {
  const { d1, d2, isCompare, era, compareEra } = item.queryData;
  const latlng = item.latLng;
  const tre = getTrewartha(d1.t, d1.p, latlng.lat);
  const info1 = LEGENDS[d1.i] || ["Unk", "Unknown"];
  const info2 = isCompare ? (LEGENDS[d2.i] || ["Unk", "Unknown"]) : null;
  const unitType = document.getElementById('units').value;
  const isMetric = unitType === 'metric';
  const totalP1 = d1.p.reduce((acc, curr) => acc + curr, 0);
  const avgT1 = d1.t.reduce((acc, curr) => acc + curr, 0) / d1.t.length;
  const totalP2 = isCompare ? d2.p.reduce((acc, curr) => acc + curr, 0) : null;
  const avgT2 = isCompare ? d2.t.reduce((acc, curr) => acc + curr, 0) / d2.t.length : null;
  const isMobile = window.innerWidth < 600;

  let html = '';
  if (isMobile) {
    html += `<div class="mobile-pull-handle-bar"></div>`;
  }
  html += `<div style="min-width: 280px; font-family: inherit; color: var(--text);">`;
  const coordHtml = item.lockedTooltipCoords;

  if (isCompare) {
    const tre2 = getTrewartha(d2.t, d2.p, latlng.lat);
    html += `
      <div style="font-weight:700; border-bottom:1px solid var(--border); padding-bottom:4px; margin-bottom:4px; display: flex; align-items: center; min-height: 34px;">
        <div style="display: flex; flex-direction: column; align-items: flex-start; gap: 2px;">
          <div style="display: flex; align-items: center; cursor: pointer; gap: 4px;" onclick="event.stopPropagation(); setLayer('koppen')">
            <span style="background:${COLORS[d1.i]}; color:#000; padding:1.5px 8px; border-radius:3px; font-size: 14px; line-height: 1.2; text-decoration: underline;">${info1[0]}</span>
            <span style="display: inline-flex; align-items: center; margin: 0 3px; color: var(--text-dim); font-size: 18px; line-height: 1; transform: translateY(-1px);">&rarr;</span>
            <span style="background:${COLORS[d2.i]}; color:#000; padding:1.5px 8px; border-radius:3px; font-size: 14px; line-height: 1.2; text-decoration: underline;">${info2[0]}</span>
          </div>
          <div style="display: flex; align-items: center; gap: 4px; font-size: 10px; color: var(--text-dim); line-height: 1.2; margin-top: 3px;">
            ${!isMobile ? buildPinButtonHtml(isPinned, pinId) : ''}
            <span>${tre.code}</span>
            <span style="display: inline-flex; align-items: center; font-size: 13px; line-height: 1; transform: translateY(-2px);">&rarr;</span>
            <span>${tre2.code}</span>
          </div>
        </div>
        <div class="popup-header-right-wrap">
          <div class="popup-header-right">
            ${coordHtml}
            <div>Elev: ${formatElevation(item.queryData.elevation, isMetric)}</div>
          </div>
        </div>
      </div>`;
  } else {
    html += `
      <div style="font-weight:700; border-bottom:1px solid var(--border); padding-bottom:4px; margin-bottom:4px; display: flex; align-items: center;">
        <div style="display: flex; flex-direction: column; align-items: flex-start; gap: 2px;">
           <div style="display: flex; align-items: center; gap: 8px;">
             <span style="background:${COLORS[d1.i]}; color:#000; padding:1px 6px; border-radius:3px; text-decoration: underline; cursor: pointer;" onclick="event.stopPropagation(); setLayer('koppen')">${info1[0]}</span>
             <span style="margin-top: 1px; cursor: pointer;" onclick="event.stopPropagation(); setLayer('koppen')">${info1[1]}</span>
           </div>
           <div style="display: flex; align-items: center; gap: 4px; font-size: 10px; color: var(--text-dim);">
             ${!isMobile ? buildPinButtonHtml(isPinned, pinId) : ''}
             <span>${tre.code} - <span style="color:${getTempColor(tre.minT)}">${tre.coldDesc}</span> <span style="color:var(--text-dim);">(${tre.coldMonth})</span> to <span style="color:${getTempColor(tre.maxT)}">${tre.warmDesc}</span> <span style="color:var(--text-dim);">(${tre.warmMonth})</span></span>
           </div>
        </div>
        <div class="popup-header-right-wrap">
          <div class="popup-header-right">
            ${coordHtml}
            <div>Elev: ${formatElevation(item.queryData.elevation, isMetric)}</div>
          </div>
        </div>
      </div>`;
  }

  if (isCompare) {
    const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    const isDark = document.body.classList.contains('light-mode') === false;
    const lightness = isDark ? '65%' : '45%';
    const wetColor = !isDark ? '#1f4e9c' : '#8da0cf';
    const dryColor = !isDark ? '#b5382b' : '#f1948a';

    const maxIdx = d2.p.indexOf(Math.max(...d2.p));
    const minIdx = d2.p.indexOf(Math.min(...d2.p));

    const getCompareTempColor = (dT) => {
      const dTf = dT * 1.8;
      const tHue = dTf >= 0 ? 120 * (1 - Math.min(dTf / 8.0, 1)) : 120 + 120 * Math.min(Math.abs(dTf) / 4.0, 1);
      return `hsl(${tHue}, 100%, ${lightness})`;
    };
    const getComparePrecipColor = (dP) => {
      const pMag = Math.min(Math.abs(dP) / 50.0, 1);
      const pHue = dP >= 0 ? 120 + 120 * pMag : 120 * (1 - pMag);
      return `hsl(${pHue}, 100%, ${lightness})`;
    };

    const annDT = avgT2 - avgT1;
    const annDP = ((totalP2 - totalP1) / Math.max(totalP1, 50.0)) * 100;

    html += `
      <table style="width:100%; font-size:11px; border-collapse:collapse; text-align:center;">
        <tr style="color:var(--text-dim); border-bottom:1px solid var(--border);">
          <td style="text-align:left; font-weight:bold; padding:2px 0;"></td>
          ${months.map((m, i) => {
      let style = "", click = "", cursor = "cursor:default";
      if (i === maxIdx) { style = `color:${wetColor}; font-weight:bold; text-decoration:underline;`; click = `setLayer('precip_max')`; cursor = "cursor:pointer"; }
      else if (i === minIdx) { style = `color:${dryColor}; font-weight:bold; text-decoration:underline;`; click = `setLayer('precip_min')`; cursor = "cursor:pointer"; }
      return `<td style="padding: 0 2px; ${cursor}; ${style}" onclick="${click}">${m}</td>`;
    }).join('')}
          <td style="border-left: 1px solid var(--border); font-weight: bold; padding-left: 4px;">Year</td>
        </tr>
        <tr style="cursor: pointer;" onclick="setLayer('temp', 12)">
          <td style="text-align:left; color:var(--text-dim); font-weight:bold; padding:2px 0;">T°</td>
          ${d1.t.map((t1, i) => {
      const dT = d2.t[i] - t1;
      const val = isMetric ? dT : dT * 1.8;
      const txt = `${val > 0 ? '+' : ''}${val.toFixed(1)}`;
      return `<td style="color:${getCompareTempColor(dT)}; font-weight:bold; text-decoration:underline; cursor:pointer; padding:0 1.5px;" onclick="event.stopPropagation(); setLayer('temp', ${i})">${txt}</td>`;
    }).join('')}
          <td style="border-left: 1px solid var(--border); font-weight: bold; text-decoration: underline; cursor: pointer; padding-left: 4px; color:${getCompareTempColor(annDT)};" onclick="event.stopPropagation(); setLayer('temp', 12)">${annDT > 0 ? '+' : ''}${(isMetric ? annDT : annDT * 1.8).toFixed(1)}</td>
        </tr>
        <tr style="cursor: pointer;" onclick="setLayer('precip', 12)">
          <td style="text-align:left; color:var(--text-dim); font-weight:bold; padding:2px 0;">P</td>
          ${d1.p.map((p1, i) => {
      const dP = ((d2.p[i] - p1) / Math.max(p1, 15.0)) * 100;
      const txt = `${dP > 0 ? '+' : ''}${Math.round(dP)}%`;
      return `<td style="color:${getComparePrecipColor(dP)}; font-weight:bold; text-decoration:underline; cursor:pointer; padding:0 1.5px;" onclick="event.stopPropagation(); setLayer('precip', ${i})">${txt}</td>`;
    }).join('')}
          <td style="border-left: 1px solid var(--border); font-weight: bold; text-decoration: underline; cursor: pointer; padding-left: 4px; color:${getComparePrecipColor(annDP)};" onclick="event.stopPropagation(); setLayer('precip', 12)">${annDP > 0 ? '+' : ''}${Math.round(annDP)}%</td>
        </tr>
      </table>
    `;
  } else {
    const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    const maxP = Math.max(...d1.p), minP = Math.min(...d1.p);
    const maxIdx = d1.p.indexOf(maxP), minIdx = d1.p.indexOf(minP);
    const isLight = document.body.classList.contains('light-mode');
    const wetColor = isLight ? '#1f4e9c' : '#8da0cf';
    const dryColor = isLight ? '#b5382b' : '#f1948a';
    html += `
      <table style="width:100%; font-size:11px; border-collapse:collapse; text-align:center;">
        <tr style="color:var(--text-dim); border-bottom:1px solid var(--border);">
          <td style="text-align:left; font-weight:bold; padding:2px 0;"></td>
          ${months.map((m, i) => {
      let style = "", click = "", cursor = "cursor:default";
      if (i === maxIdx) { style = `color:${wetColor}; font-weight:bold; text-decoration:underline;`; click = `setLayer('precip_max')`; cursor = "cursor:pointer"; }
      else if (i === minIdx) { style = `color:${dryColor}; font-weight:bold; text-decoration:underline;`; click = `setLayer('precip_min')`; cursor = "cursor:pointer"; }
      return `<td style="padding: 0 2px; ${cursor}; ${style}" onclick="${click}">${m}</td>`;
    }).join('')}
          <td style="border-left: 1px solid var(--border); font-weight: bold; padding-left: 4px;">Year</td>
        </tr>
        <tr style="cursor: pointer;" onclick="setLayer('temp', 12)">
          <td style="text-align:left; color:var(--text-dim); font-weight:bold; padding:2px 0;">T°</td>
          ${d1.t.map((t, i) => {
      const decoration = "text-decoration: underline; cursor: pointer;";
      const click = `event.stopPropagation(); setLayer('temp', ${i})`;
      return `<td style="color:${getTempColor(t)}; font-weight:bold; ${decoration}" onclick="${click}">${isMetric ? Math.round(t) : Math.round(t * 1.8 + 32)}</td>`;
    }).join('')}
          <td style="border-left: 1px solid var(--border); font-weight: bold; text-decoration: underline; cursor: pointer; color:${getTempColor(avgT1)};" onclick="event.stopPropagation(); setLayer('temp', 12)">${isMetric ? Math.round(avgT1) : Math.round(avgT1 * 1.8 + 32)}</td>
        </tr>
        <tr style="cursor: pointer;" onclick="setLayer('precip', 12)">
          <td style="text-align:left; color:var(--text-dim); font-weight:bold; padding:2px 0;">P</td>
          ${d1.p.map((p, i) => {
      const decoration = "text-decoration: underline; cursor: pointer;";
      const click = `event.stopPropagation(); setLayer('precip', ${i})`;
      return `<td style="color:${getPrecipColor(p)}; font-weight:bold; ${decoration}" onclick="${click}">${isMetric ? Math.round(p) : (p / 25.4).toFixed(1)}</td>`;
    }).join('')}
          <td style="border-left: 1px solid var(--border); font-weight: bold; text-decoration: underline; cursor: pointer; color:${getPrecipColor(totalP1 / 12)};" onclick="event.stopPropagation(); setLayer('precip', 12)">${isMetric ? Math.round(totalP1) : (totalP1 / 25.4).toFixed(1)}</td>
        </tr>
      </table>
    `;
  }
  if (isPinned) {
    let e1 = era, e2 = compareEra || 'none';
    if (e2 !== 'none' && getEraSortKey(e1) > getEraSortKey(e2)) [e1, e2] = [e2, e1];
    const eraFooter = (isCompare && e2 !== 'none')
      ? `<span>${formatEraLabel(e1, true)}</span><span style="display:inline-flex; align-items:center; line-height:1; transform:translateY(-1px);">&rarr;</span><span>${formatEraLabel(e2, true)}</span>`
      : `<span>${formatEraLabel(e1, true)}</span>`;
    html += `<div style="display:flex; justify-content:flex-end; align-items:center; gap:3px; font-size:9.5px; line-height:1.1; color:var(--text-dim); margin-top:2px; opacity:0.8;">${eraFooter}</div>`;
  }
  html += `</div>`;
  return html;
}

function fitMobilePopupTable(popup) {
  if (window.innerWidth >= 600 || !popup) return;
  const popupEl = popup.getElement ? popup.getElement() : popup._container;
  if (!popupEl) return;
  const content = popupEl.querySelector('.maplibregl-popup-content');
  const table = popupEl.querySelector('table');
  if (!content || !table) return;
  let size = 11;
  table.style.fontSize = size + 'px';
  const maxW = content.clientWidth - 20;
  while (table.scrollWidth > maxW && size > 7) {
    size -= 0.5;
    table.style.fontSize = size + 'px';
  }
}

function showPopupForItem(item) {
  const isMobile = window.innerWidth < 600;
  const html = buildPopupHtml(item);

  if (item.popup && item.popup.isOpen()) {
    item.popup.setLngLat([item.latLng.lng, item.latLng.lat]).setHTML(html);
    if (isMobile) fitMobilePopupTable(item.popup);
  } else {
    clearAllPopups();

    const popup = new maplibregl.Popup({
      maxWidth: '580px',
      className: 'climate-popup',
      anchor: 'bottom',
      autoPan: false,
      closeOnClick: false,
      closeButton: !isMobile
    })
      .setLngLat([item.latLng.lng, item.latLng.lat])
      .setHTML(html)
      .addTo(map);

    item.popup = popup;

    popup.on('close', () => {
      if (item.marker) {
        item.marker.remove();
        item.marker = null;
      }
      if (item.markerCleanup) {
        item.markerCleanup();
        item.markerCleanup = null;
      }
      const idx = activePopups.indexOf(item);
      if (idx !== -1) {
        activePopups.splice(idx, 1);
      }
      isPopupOpen = activePopups.length > 0;
      window.currentPopup = activePopups[activePopups.length - 1]?.popup || null;
      window.currentMarker = activePopups[activePopups.length - 1]?.marker || null;
      syncUrl();
    });

    const popupEl = popup.getElement ? popup.getElement() : popup._container;
    if (isMobile && popupEl) {
      fitMobilePopupTable(popup);
      setupMobilePullDown(popup, popupEl);
    }

    activePopups.push(item);
  }

  window.currentPopup = item.popup;
  isPopupOpen = true;

  if (isMobile) {
    if (item.marker) {
      if (item.markerCleanup) { item.markerCleanup(); item.markerCleanup = null; }
      item.marker.remove();
    }
    const el = document.createElement('div');
    el.className = 'mobile-pin-crosshair';
    const markerLngLat = [item.latLng.lng, item.latLng.lat];
    item.marker = new maplibregl.Marker({ element: el, anchor: 'center' }).setLngLat(markerLngLat).addTo(map);
    window.currentMarker = item.marker;

    const onTerrainData = (e) => {
      if (!item.marker) { map.off('sourcedata', onTerrainData); return; }
      if (e.sourceId === 'terrain-source') item.marker.setLngLat(markerLngLat);
    };
    map.on('sourcedata', onTerrainData);
    map.once('idle', () => { if (item.marker) item.marker.setLngLat(markerLngLat); });
    item.markerCleanup = () => map.off('sourcedata', onTerrainData);
  }

  syncUrl();
  updatePopupMarkerVisibility();
}

function updateAllPopups() {
  activePopups.forEach(item => {
    if (item.popup && item.popup.isOpen()) {
      item.popup.setHTML(buildPopupHtml(item));
      fitMobilePopupTable(item.popup);
    }
  });
}
window.updateAllPopups = updateAllPopups;

const queryCache = {};

async function fetchJson(url, signal) {
  if (queryCache[url]) return queryCache[url];
  try {
    const res = await fetch(url, { signal });
    if (!res.ok) return null;
    queryCache[url] = await res.json();
    return queryCache[url];
  } catch (e) { return null; }
}

function decodeRle(rle, px, py) {
  if (!rle || !rle[py]) return 0;
  const row = rle[py];
  let cur = 0;
  for (let i = 0; i < row.length; i++) {
    let count = row[i][0];
    if (px < cur + count) return row[i][1];
    cur += count;
  }
  return 0;
}

function formatElevation(elevMeters, isMetric) {
  if (elevMeters === '---') return '---';
  if (elevMeters === null || elevMeters === undefined || isNaN(elevMeters)) return 'N/A';
  const val = Math.round(isMetric ? elevMeters : elevMeters * 3.28084);
  return `${val}${isMetric ? 'm' : 'ft'}`;
}

const terrariumTileCache = new Map();
const terrariumPending = new Map();
let terrariumCanvas = null, terrariumCtx = null;

async function fetchTerrariumTile(z, tx, ty) {
  const key = `${z}/${tx}/${ty}`;
  if (terrariumTileCache.has(key)) return terrariumTileCache.get(key);
  if (terrariumPending.has(key)) return terrariumPending.get(key);

  const p = fetch(`https://s3.amazonaws.com/elevation-tiles-prod/terrarium/${key}.png`)
    .then(r => { if (!r.ok) throw new Error(r.status); return r.blob(); })
    .then(blob => createImageBitmap(blob))
    .then(bmp => {
      if (!terrariumCanvas) {
        terrariumCanvas = document.createElement('canvas');
        terrariumCanvas.width = 256;
        terrariumCanvas.height = 256;
        terrariumCtx = terrariumCanvas.getContext('2d', { willReadFrequently: true });
      }
      terrariumCtx.drawImage(bmp, 0, 0, 256, 256);
      bmp.close();
      const data = terrariumCtx.getImageData(0, 0, 256, 256).data;
      if (terrariumTileCache.size >= 32) {
        terrariumTileCache.delete(terrariumTileCache.keys().next().value);
      }
      terrariumTileCache.set(key, data);
      terrariumPending.delete(key);
      return data;
    })
    .catch(() => {
      terrariumPending.delete(key);
      return null;
    });

  terrariumPending.set(key, p);
  return p;
}

async function fetchElevationMeters(lat, lng, signal) {
  // 1. Decode directly from AWS Terrarium DEM tiles (fast, cached per tile, no rate limits)
  if (lat > -85 && lat < 85) {
    const z = 10;
    const n = 1 << z;
    const xFloat = ((lng + 180) / 360) * n;
    const latRad = lat * Math.PI / 180;
    const yFloat = (1 - Math.log(Math.tan(latRad) + 1 / Math.cos(latRad)) / Math.PI) / 2 * n;
    const tx = ((Math.floor(xFloat) % n) + n) % n;
    const ty = Math.max(0, Math.min(n - 1, Math.floor(yFloat)));
    const px = Math.min(255, Math.floor((xFloat - Math.floor(xFloat)) * 256));
    const py = Math.min(255, Math.floor((yFloat - Math.floor(yFloat)) * 256));

    const data = await fetchTerrariumTile(z, tx, ty);
    if (signal && signal.aborted) return null;
    if (data) {
      // Use 3x3 median to reject any ±256m single-pixel noise from browser getImageData anti-fingerprinting
      const samples = [];
      for (let dy = -1; dy <= 1; dy++) {
        const sy = Math.max(0, Math.min(255, py + dy));
        for (let dx = -1; dx <= 1; dx++) {
          const sx = Math.max(0, Math.min(255, px + dx));
          const idx = (sy * 256 + sx) * 4;
          samples.push((data[idx] * 256 + data[idx + 1] + data[idx + 2] / 256) - 32768);
        }
      }
      samples.sort((a, b) => a - b);
      return samples[4];
    }
  }

  // 2. Fallback to Open-Meteo if Terrarium tile fails or is out of Mercator bounds
  try {
    const r = await fetch(`https://api.open-meteo.com/v1/elevation?latitude=${lat}&longitude=${lng}`, { signal });
    if (!r.ok) return null;
    const elevData = await r.json();
    if (elevData && elevData.elevation && elevData.elevation[0] !== undefined) {
      return elevData.elevation[0];
    }
  } catch (_) {}
  return null;
}

const popupChunkCache = new Map();
const popupChunkPending = new Map();

async function loadPopupChunk(era, cy, cx, signal) {
  const key = `${era}/${cy}_${cx}`;
  if (popupChunkCache.has(key)) return popupChunkCache.get(key);
  if (popupChunkPending.has(key)) return popupChunkPending.get(key);

  const p = (async () => {
    const resp = await fetch(`${getBaseUrl()}${era}/data/chunks/${cy}_${cx}.bin.gz`, { signal });
    if (!resp.ok) return null;
    const ds = new DecompressionStream('gzip');
    const ab = await new Response(resp.body.pipeThrough(ds)).arrayBuffer();
    const arr = new Int16Array(ab);
    if (popupChunkCache.size >= 64) {
      popupChunkCache.delete(popupChunkCache.keys().next().value);
    }
    popupChunkCache.set(key, arr);
    popupChunkPending.delete(key);
    return arr;
  })().catch(() => {
    popupChunkPending.delete(key);
    return null;
  });

  popupChunkPending.set(key, p);
  return p;
}

function samplePopupChunk(chunk, gy, gx) {
  const ly = gy % 100, lx = gx % 100;
  const base = (ly * 100 + lx) * 24;
  const t = new Array(12), p = new Array(12);
  for (let m = 0; m < 12; m++) {
    t[m] = chunk[base + m] * 0.1;
    p[m] = (chunk[base + 12 + m] & 0xffff) * 0.1;
  }
  return { t, p };
}

async function queryLocation(lat, lng, isRefresh = false, isClick = false, existingItem = null) {
  if (lat == null || lng == null || isNaN(lat) || isNaN(lng)) return;
  const wrappedLng = ((lng + 180) % 360 + 360) % 360 - 180;
  const clampedLat = Math.max(-89.9, Math.min(89.9, lat));
  if (!isRefresh && queryAbortController) queryAbortController.abort();
  if (!isRefresh) queryAbortController = new AbortController();
  const signal = isRefresh ? (new AbortController()).signal : queryAbortController.signal;

  lastQueryData = null;
  let era1 = eraSelect.value, era2 = compareSelect.value;
  if (era2 !== 'none' && getEraSortKey(era1) > getEraSortKey(era2)) [era1, era2] = [era2, era1];
  const isComp = era2 !== 'none' && era1 !== era2;

  const map_size = 256 * Math.pow(2, 7);
  let x_norm = (wrappedLng + 180) / 360;
  let y_norm = 0.5 - (Math.log(Math.tan(Math.PI / 4 + (clampedLat * Math.PI / 180) / 2)) / (2 * Math.PI));
  let px = Math.floor(x_norm * map_size), py = Math.floor(y_norm * map_size);
  if (py < 0 || py >= map_size) return;

  let tileX = Math.floor(px / 256), tileY = Math.floor(py / 256);
  const pixelX = px % 256, pixelY = py % 256;
  const pixel_x_norm = (px / map_size) - 0.5;
  const pixel_lon = 360 * pixel_x_norm;
  const pixel_y_norm = 0.5 - (py / map_size);
  const pixel_lat = 90 - 360 * Math.atan(Math.exp(-pixel_y_norm * 2 * Math.PI)) / Math.PI;

  const gridY = Math.min(1799, Math.max(0, Math.floor((90 - pixel_lat) / 180 * 1800)));
  const gridX = (Math.floor((pixel_lon + 180) / 360 * 3600) % 3600 + 3600) % 3600;
  const cy = Math.floor(gridY / 100), cx = Math.floor(gridX / 100);

  try {
    document.getElementById('status').innerText = `Loading...`;
    const [rle1, rle2, chunk1, chunk2] = await Promise.all([
      fetchJson(`${era1}/koppen_rle/7/${tileX}/${tileY}.json`, signal),
      isComp ? fetchJson(`${era2}/koppen_rle/7/${tileX}/${tileY}.json`, signal) : Promise.resolve(null),
      loadPopupChunk(era1, cy, cx, signal),
      isComp ? loadPopupChunk(era2, cy, cx, signal) : Promise.resolve(null)
    ]);
    if (signal.aborted) return;

    let kid1 = decodeRle(rle1, pixelX, pixelY);
    let kid2 = isComp ? decodeRle(rle2, pixelX, pixelY) : 0;
    let d1_raw = chunk1 ? samplePopupChunk(chunk1, gridY, gridX) : null;
    let d2_raw = (isComp && chunk2) ? samplePopupChunk(chunk2, gridY, gridX) : null;

    const isTransparent = !kid1;
    if (!(isClick && isTransparent) && (!kid1 || !d1_raw)) {
      let found = false;
      const radius = 3;
      for (let r = 1; r <= radius && !found; r++) {
        for (let dy = -r; dy <= r && !found; dy++) {
          for (let dx = -r; dx <= r && !found; dx++) {
            if (Math.abs(dx) !== r && Math.abs(dy) !== r) continue;
            const nk1 = decodeRle(rle1, pixelX + dx, pixelY + dy);
            if (nk1 && chunk1) {
              const ny = Math.min(1799, Math.max(0, gridY + dy));
              const nx = (gridX + dx + 3600) % 3600;
              if (Math.floor(ny / 100) === cy && Math.floor(nx / 100) === cx) {
                kid1 = nk1; d1_raw = samplePopupChunk(chunk1, ny, nx);
                if (isComp) {
                  kid2 = decodeRle(rle2, pixelX + dx, pixelY + dy);
                  d2_raw = chunk2 ? samplePopupChunk(chunk2, ny, nx) : null;
                }
                found = true;
              }
            }
          }
        }
      }
    }

    if (!kid1 || !d1_raw) {
      document.getElementById('status').innerText = "Ocean (No Data)";
      clearAllPopups();
      return;
    }

    const queryData = {
      d1: { i: kid1, t: d1_raw.t, p: d1_raw.p },
      d2: (isComp && d2_raw) ? { i: kid2 || kid1, t: d2_raw.t, p: d2_raw.p } : null,
      isCompare: isComp && d2_raw,
      era: eraSelect.value,
      compareEra: compareSelect.value,
      elevation: existingItem?.queryData?.elevation !== undefined ? existingItem.queryData.elevation : "---"
    };
    lastQueryData = queryData;
    document.getElementById('status').innerText = isComp ? "Comparison Data Ready" : "Data Ready";

    let item = existingItem;
    if (!item) {
      item = activePopups[0];
    }

    if (item) {
      item.queryData = queryData;
      item.latLng = { lat: clampedLat, lng: wrappedLng };
      item.lockedTooltipCoords = buildCoordsHtml(clampedLat, wrappedLng);
    } else {
      item = {
        popup: null,
        marker: null,
        markerCleanup: null,
        latLng: { lat: clampedLat, lng: wrappedLng },
        lockedTooltipCoords: buildCoordsHtml(clampedLat, wrappedLng),
        queryData: queryData
      };
    }

    const elevKey = `${clampedLat.toFixed(3)}_${wrappedLng.toFixed(3)}`;
    if (!window.elevCache) window.elevCache = {};
    if (window.elevCache[elevKey] !== undefined) {
      item.queryData.elevation = window.elevCache[elevKey];
      showPopupForItem(item);
    } else {
      showPopupForItem(item);
      fetchElevationMeters(clampedLat, wrappedLng, signal).then(elevMeters => {
        if (signal.aborted || !item.queryData) return;
        if (elevMeters !== null && !isNaN(elevMeters)) {
          item.queryData.elevation = elevMeters;
          window.elevCache[elevKey] = elevMeters;
        } else {
          item.queryData.elevation = null;
        }
        showPopupForItem(item);
      });
    }
  } catch (err) {
    if (err.name !== 'AbortError') {
      document.getElementById('status').innerText = "Ocean (No Data)";
      clearAllPopups();
    }
  }
}

map.on('click', (e) => {
  if (map.isMoving() || map.isRotating() || map.isZooming()) return;
  triggerLocationQuery(e.lngLat.lat, e.lngLat.lng, true);
});

let lastRightClickTime = 0;
function resetCompass() {
  if (map) {
    map.easeTo({ pitch: 0, bearing: 0, duration: 800 });
  }
}
window.resetCompass = resetCompass;

const compassNeedleEl = document.getElementById('compass-needle-svg');
let lastCompassBearing = null;
function updateCompassRotation() {
  if (!compassNeedleEl || !map) return;
  const bearing = map.getBearing();
  if (bearing === lastCompassBearing) return;
  lastCompassBearing = bearing;
  compassNeedleEl.style.transform = `rotate(${-bearing}deg)`;
}
map.on('rotate', updateCompassRotation);
map.on('move', updateCompassRotation);

map.on('contextmenu', (e) => {
  if (window.innerWidth < 600 || e.originalEvent?.pointerType === 'touch') return;
  const now = Date.now();
  if (now - lastRightClickTime < 500) { e.originalEvent.preventDefault(); resetCompass(); }
  lastRightClickTime = now;
});

let isNavActive = false, wasNavActiveOnDown = false, middleStartPos = { x: 0, y: 0 }, middleCurrentPos = { x: 0, y: 0 }, middleStartLlngLat = null, isDragging = false, smoothedProj = null, navSmoothX = 0, navSmoothY = 0, middleStartTime = 0, navCanvasRect = null;
const crosshair = document.getElementById('nav-crosshair');
const terrainSelectEl = document.getElementById('terrain-select');
window.addEventListener('resize', () => { navCanvasRect = null; }, { passive: true });

map.getCanvas().addEventListener('mousedown', (e) => {
  if (e.button === 1) e.preventDefault();
});

map.getCanvas().addEventListener('pointerdown', (e) => {
  if (window.innerWidth < 600) return;
  document.body.classList.add('grabbing');
  if (e.button === 1 && e.pointerType !== 'touch') {
    e.preventDefault();
    wasNavActiveOnDown = isNavActive;
    if (isNavActive) return;
    middleStartTime = Date.now(); middleStartPos = { x: e.clientX, y: e.clientY }; middleCurrentPos = { x: e.clientX, y: e.clientY };
    navSmoothX = 0; navSmoothY = 0; isDragging = false; isNavActive = true;
    navCanvasRect = map.getCanvas().getBoundingClientRect();
    const pivot = map.unproject([e.clientX - navCanvasRect.left, e.clientY - navCanvasRect.top]);
    middleStartLlngLat = (!isNaN(pivot.lng) && !isNaN(pivot.lat)) ? pivot : null;
    smoothedProj = null; crosshair.style.left = e.clientX + 'px'; crosshair.style.top = e.clientY + 'px'; crosshair.style.display = 'block';
    map.triggerRepaint();
  }
});

window.addEventListener('pointermove', (e) => {
  if (isNavActive) {
    middleCurrentPos = { x: e.clientX, y: e.clientY };
    if (!isDragging && Math.hypot(e.clientX - middleStartPos.x, e.clientY - middleStartPos.y) > 10) {
      isDragging = true;
    }
  }
}, { passive: true });

window.addEventListener('pointerup', (e) => {
  document.body.classList.remove('grabbing');
  ['n', 'ne', 'e', 'se', 's', 'sw', 'w', 'nw'].forEach(d => document.body.classList.remove('nav-' + d));
  if (e.button === 1 && isNavActive) {
    if (isDragging || Date.now() - middleStartTime > 300 || wasNavActiveOnDown) { isNavActive = false; crosshair.style.display = 'none'; }
  } else if (e.button === 0 && isNavActive) { isNavActive = false; crosshair.style.display = 'none'; }
  if (!isNavActive) { ['n', 'ne', 'e', 'se', 's', 'sw', 'w', 'nw'].forEach(d => document.body.classList.remove('nav-' + d)); currentNavDir = ''; navSmoothX = 0; navSmoothY = 0; }
});

let currentNavDir = '';
map.on('render', () => {
  if (!isNavActive) return;
  let dx = middleCurrentPos.x - middleStartPos.x, dy = middleCurrentPos.y - middleStartPos.y;
  if (Math.abs(dx) < 5 && Math.abs(dy) < 5) { dx = 0; dy = 0; }
  else { if (Math.abs(dy) > Math.abs(dx) * 10.0) dx = 0; else if (Math.abs(dx) > Math.abs(dy) * 10.0) dy = 0; }

  let nextDir = '';
  if (dx !== 0 || dy !== 0) {
    if (Math.abs(dy) >= Math.abs(dx)) nextDir = dy > 0 ? 's' : 'n';
    else nextDir = dx > 0 ? 'e' : 'w';
  }
  if (nextDir !== currentNavDir) {
    ['n', 'e', 's', 'w'].forEach(d => document.body.classList.remove('nav-' + d));
    if (nextDir) document.body.classList.add('nav-' + nextDir);
    currentNavDir = nextDir;
  }

  const is3D = terrainSelectEl && terrainSelectEl.value === '3d';
  if (is3D) {
    navSmoothX = navSmoothX * 0.8 + dx * 0.2;
    navSmoothY = navSmoothY * 0.8 + dy * 0.2;
  } else {
    navSmoothX = dx;
    navSmoothY = dy;
  }
  if (navSmoothX !== 0 || navSmoothY !== 0) {
    const currentZoom = map.getZoom();
    const minZoom = 1.5, maxZoom = 11, softMargin = 1.5;
    let zoomDelta = -navSmoothY * 0.0005;
    if (zoomDelta > 0) {
      const dist = maxZoom - currentZoom;
      if (dist <= 0) zoomDelta = 0;
      else if (dist < softMargin) zoomDelta = Math.min(zoomDelta * (dist / softMargin), dist * 0.5);
    } else if (zoomDelta < 0) {
      const dist = currentZoom - minZoom;
      if (dist <= 0) zoomDelta = 0;
      else if (dist < softMargin) zoomDelta = Math.max(zoomDelta * (dist / softMargin), -dist * 0.5);
    }
    map.jumpTo({ zoom: currentZoom + zoomDelta, bearing: map.getBearing() + (navSmoothX * 0.012) });
    if (middleStartLlngLat) {
      const rect = navCanvasRect || (navCanvasRect = map.getCanvas().getBoundingClientRect());
      const rawProj = map.project(middleStartLlngLat);
      if (!smoothedProj || !is3D) smoothedProj = { x: rawProj.x, y: rawProj.y };
      else {
        const rotStr = Math.min(0.3, Math.abs(navSmoothX) * 0.01);
        const k = 0.5 + rotStr;
        smoothedProj.x = smoothedProj.x * k + rawProj.x * (1 - k); smoothedProj.y = smoothedProj.y * k + rawProj.y * (1 - k);
      }
      const panFactor = is3D ? 0.8 : 1.0;
      const offX = (smoothedProj.x - (middleStartPos.x - rect.left)) * panFactor;
      const offY = (smoothedProj.y - (middleStartPos.y - rect.top)) * panFactor;
      if (!isNaN(offX) && (Math.abs(offX) > 0.05 || Math.abs(offY) > 0.05)) {
        if (Math.abs(offX) < 150 && Math.abs(offY) < 150) map.panBy([offX, offY], { duration: 0 });
      }
    }
  }
  map.triggerRepaint();
});
window.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') {
    clearAllPopups();
  }
});

function showCoordinateLine(type, val) {
  activeLineType = type;
  activeLineVal = val;
  syncUrl();
  
  let features = [];
  if (type === 'lat') {
    const chunkSize = 30;
    for (let startLon = -540; startLon < 540; startLon += chunkSize) {
      const endLon = startLon + chunkSize;
      const coords = [];
      for (let lon = startLon; lon <= endLon; lon += 1) {
        coords.push([lon, val]);
      }
      features.push({
        type: 'Feature',
        geometry: { type: 'LineString', coordinates: coords },
        properties: {}
      });
    }

    if (Math.abs(val) > 0.0001) {
      for (let startLon = -540; startLon < 540; startLon += chunkSize) {
        const endLon = startLon + chunkSize;
        const coords = [];
        for (let lon = startLon; lon <= endLon; lon += 1) {
          coords.push([lon, -val]);
        }
        features.push({
          type: 'Feature',
          geometry: { type: 'LineString', coordinates: coords },
          properties: {}
        });
      }
    }
  } else if (type === 'lng') {
    const chunkSize = 20;
    for (let startLat = -89; startLat < 89; startLat += chunkSize) {
      const endLat = Math.min(89, startLat + chunkSize);
      const coords = [];
      for (let lat = startLat; lat <= endLat; lat += 0.5) {
        coords.push([val, lat]);
      }
      features.push({
        type: 'Feature',
        geometry: { type: 'LineString', coordinates: coords },
        properties: {}
      });
    }
  }

  const geojson = {
    type: 'FeatureCollection',
    features: features
  };

  const source = map.getSource('coordinate-line-source');
  if (source) {
    source.setData(geojson);
  } else {
    map.addSource('coordinate-line-source', {
      type: 'geojson',
      data: geojson,
      tolerance: 0,
      buffer: 256
    });
  }

  // Hide border layer if it exists
  if (map.getLayer('coordinate-line-border-layer')) {
    map.setLayoutProperty('coordinate-line-border-layer', 'visibility', 'none');
  }

  if (!map.getLayer('coordinate-line-layer')) {
    map.addLayer({
      id: 'coordinate-line-layer',
      type: 'line',
      source: 'coordinate-line-source',
      paint: {
        'line-color': '#888888',
        'line-width': 2,
        'line-opacity': 0.8
      }
    });
  } else {
    map.setLayoutProperty('coordinate-line-layer', 'visibility', 'visible');
    map.setPaintProperty('coordinate-line-layer', 'line-color', '#888888');
    map.setPaintProperty('coordinate-line-layer', 'line-width', 2);
  }

  // Move coordinate-line-layer to the top of all layers
  if (map.getLayer('coordinate-line-layer')) {
    map.moveLayer('coordinate-line-layer');
  }
}

function hideCoordinateLine() {
  activeLineType = null;
  activeLineVal = null;
  syncUrl();
  const source = map.getSource('coordinate-line-source');
  if (source) {
    source.setData({
      type: 'FeatureCollection',
      features: []
    });
  }
  if (map.getLayer('coordinate-line-border-layer')) {
    map.setLayoutProperty('coordinate-line-border-layer', 'visibility', 'none');
  }
  if (map.getLayer('coordinate-line-layer')) {
    map.setLayoutProperty('coordinate-line-layer', 'visibility', 'none');
  }
}

function toggleCoordinateLine(type, val) {
  if (activeLineType === type && activeLineVal === val) {
    hideCoordinateLine();
  } else {
    showCoordinateLine(type, val);
  }
}

window.toggleCoordinateLine = toggleCoordinateLine;
window.hideCoordinateLine = hideCoordinateLine;


