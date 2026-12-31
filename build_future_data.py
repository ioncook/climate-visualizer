import os
import gc
import gzip
import json
import multiprocessing
import numpy as np
import netCDF4
from PIL import Image
from scipy import ndimage

OUT_DIR = 'docs'
Z_MAX = 7
MAX_WORKERS = 3
FUTURE_PERIODS = ['2041_2070', '2071_2099']
SSPS = ['ssp119', 'ssp126', 'ssp245', 'ssp370', 'ssp434', 'ssp460', 'ssp585']

COLORS = {
    1: [0, 0, 255], 2: [0, 120, 255], 3: [70, 170, 250], 4: [255, 0, 0],
    5: [255, 150, 150], 6: [245, 165, 0], 7: [255, 220, 100], 8: [255, 255, 0],
    9: [200, 200, 0], 10: [150, 150, 0], 11: [150, 255, 150], 12: [100, 200, 100],
    13: [50, 150, 50], 14: [200, 255, 80], 15: [100, 255, 80], 16: [50, 200, 0],
    17: [255, 0, 255], 18: [200, 0, 200], 19: [150, 50, 150], 20: [150, 100, 150],
    21: [170, 175, 255], 22: [90, 120, 220], 23: [75, 80, 180], 24: [50, 0, 135],
    25: [0, 255, 255], 26: [55, 200, 255], 27: [0, 125, 125], 28: [0, 70, 95],
    29: [178, 178, 178], 30: [102, 102, 102]
}

_color_lut = np.zeros((32, 4), dtype=np.uint8)
for k, v in COLORS.items():
    _color_lut[k] = [v[0], v[1], v[2], 255]
_master = None

def fill_missing(data):
    invalid = np.isnan(data)
    if not np.any(invalid):
        return data
    ind = ndimage.distance_transform_edt(invalid, return_distances=False, return_indices=True)
    return data[tuple(ind)]

def write_gz(path, arr):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, 'wb', compresslevel=6) as f:
        f.write(arr.tobytes())

def _gen_arrays(z, x, y):
    num_tiles = 2 ** z
    map_size = 256 * num_tiles
    px = x * 256 + np.arange(256)
    lons = 360 * ((px / map_size) - 0.5)
    py = y * 256 + np.arange(256)
    y_norm = 0.5 - (py / map_size)
    lats = 90 - 360 * np.arctan(np.exp(-y_norm * 2 * np.pi)) / np.pi
    return lons, lats

def process_koppen_tile(args):
    z, x, y, era_rel = args
    H, W = _master.shape
    era_dir = os.path.join(OUT_DIR, era_rel)
    k_path = os.path.join(era_dir, f'tiles_koppen/{z}/{x}/{y}.png')
    q_path = os.path.join(era_dir, f'koppen_rle/7/{x}/{y}.json') if z == 7 else None

    need_k = not os.path.exists(k_path)
    need_q = (q_path is not None) and (not os.path.exists(q_path))
    if not need_k and not need_q:
        return True

    lons, lats = _gen_arrays(z, x, y)
    lon_1km = np.floor((lons + 180) / 360 * W).astype(int) % W
    lat_1km_raw = np.floor((90 - lats) / 180 * H).astype(int)
    lat_1km = np.clip(lat_1km_raw, 0, H - 1)
    void_mask = ~((lat_1km_raw >= 0) & (lat_1km_raw < H))[:, None]

    tile_classes = _master[lat_1km[:, None], lon_1km[None, :]]
    if np.all((tile_classes == 0) | void_mask):
        if need_q:
            os.makedirs(os.path.dirname(q_path), exist_ok=True)
            with open(q_path, 'w') as f:
                json.dump([[[256, 0]]] * 256, f, separators=(',', ':'))
        return True

    if need_k:
        os.makedirs(os.path.dirname(k_path), exist_ok=True)
        img_k = _color_lut[tile_classes].copy()
        img_k[void_mask[:, 0]] = [0, 0, 0, 0]
        if np.any(img_k[:, :, 3] > 0):
            Image.fromarray(img_k, 'RGBA').save(k_path, compress_level=6)

    if need_q:
        os.makedirs(os.path.dirname(q_path), exist_ok=True)
        rle_rows = []
        for row in tile_classes:
            if np.all(row == row[0]):
                rle_rows.append([[256, int(row[0])]])
            else:
                packed = []
                curr_val = int(row[0])
                curr_count = 0
                for v in row:
                    iv = int(v)
                    if iv == curr_val:
                        curr_count += 1
                    else:
                        packed.append([curr_count, curr_val])
                        curr_val = iv
                        curr_count = 1
                packed.append([curr_count, curr_val])
                rle_rows.append(packed)
        with open(q_path, 'w') as f:
            json.dump(rle_rows, f, separators=(',', ':'))
    return True

def build_future_era(period, ssp):
    global _master
    era_rel = f'{period}/{ssp}'
    ens_path = f'All data/climate_data_0p1/{period}/{ssp}/ensemble_mean_0p1.nc'
    k_nc_path = f'All data/koppen_geiger_nc/{period}/{ssp}/koppen_geiger_0p00833333.nc'
    if not os.path.exists(ens_path) or not os.path.exists(k_nc_path):
        print(f"[{era_rel}] Missing source files, skipping.", flush=True)
        return

    # 1. Compact binary climate data
    data_dir = os.path.join(OUT_DIR, era_rel, 'data')
    if not os.path.exists(os.path.join(data_dir, 'p_min.bin.gz')):
        print(f"[{era_rel}] Building compact climate data...", flush=True)
        ds = netCDF4.Dataset(ens_path)
        t = np.ma.filled(ds.variables['air_temperature'][:], np.nan).astype(np.float32)
        p = np.ma.filled(ds.variables['precipitation'][:], np.nan).astype(np.float32)
        ds.close()
        for m in range(12):
            t[m] = fill_missing(t[m])
            p[m] = fill_missing(p[m])
        for m in range(12):
            write_gz(os.path.join(data_dir, f't_{m}.bin.gz'), np.clip(np.round(t[m] * 10.0), -32768, 32767).astype('<i2'))
            write_gz(os.path.join(data_dir, f'p_{m}.bin.gz'), np.clip(np.round(p[m] * 10.0), 0, 65535).astype('<u2'))
        write_gz(os.path.join(data_dir, 't_12.bin.gz'), np.clip(np.round(np.mean(t, axis=0) * 10.0), -32768, 32767).astype('<i2'))
        write_gz(os.path.join(data_dir, 'p_12.bin.gz'), np.clip(np.round(np.mean(p, axis=0) * 10.0), 0, 65535).astype('<u2'))
        write_gz(os.path.join(data_dir, 'p_max.bin.gz'), np.argmax(p, axis=0).astype(np.uint8))
        write_gz(os.path.join(data_dir, 'p_min.bin.gz'), np.argmin(p, axis=0).astype(np.uint8))
        del t, p
        gc.collect()

    # 2. Koppen tiles + RLE (shared via fork)
    tasks = []
    for z in range(Z_MAX + 1):
        for x in range(2 ** z):
            for y in range(2 ** z):
                k_path = os.path.join(OUT_DIR, era_rel, f'tiles_koppen/{z}/{x}/{y}.png')
                q_path = os.path.join(OUT_DIR, era_rel, f'koppen_rle/7/{x}/{y}.json') if z == 7 else None
                if not os.path.exists(k_path) or (q_path and not os.path.exists(q_path)):
                    tasks.append((z, x, y, era_rel))
    if tasks:
        print(f"[{era_rel}] Building {len(tasks)} Koppen tiles + RLE...", flush=True)
        ds_k = netCDF4.Dataset(k_nc_path)
        v_k_name = [v for v in ds_k.variables.keys() if 'kg_class' in v.lower()][0]
        _master = np.nan_to_num(ds_k.variables[v_k_name][:], 0).astype(np.uint8)
        ds_k.close()
        ctx = multiprocessing.get_context('fork')
        with ctx.Pool(processes=MAX_WORKERS) as pool:
            done = 0
            for _ in pool.imap_unordered(process_koppen_tile, tasks, chunksize=64):
                done += 1
                if done % 5000 == 0 or done == len(tasks):
                    print(f"  [{era_rel}] {done}/{len(tasks)}", flush=True)
        _master = None
        gc.collect()
    print(f"[{era_rel}] Complete!", flush=True)

if __name__ == '__main__':
    for period in FUTURE_PERIODS:
        for ssp in SSPS:
            build_future_era(period, ssp)
    print("ALL FUTURE DATASETS COMPLETE!")
