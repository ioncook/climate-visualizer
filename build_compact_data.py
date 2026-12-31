import os
import gzip
import numpy as np
import netCDF4
from scipy import ndimage

OUT_DIR = 'docs'
ERAS = ["1901_1930", "1931_1960", "1961_1990", "1991_2020"]

def fill_missing(data, invalid=None):
    if invalid is None:
        invalid = np.isnan(data)
    else:
        invalid = invalid | np.isnan(data)
    if not np.any(invalid):
        return data
    ind = ndimage.distance_transform_edt(invalid, return_distances=False, return_indices=True)
    return data[tuple(ind)]

def write_gz(path, arr):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, 'wb', compresslevel=6) as f:
        f.write(arr.tobytes())

def build_era(era):
    ens_path = f'All data/climate_data_0p1/{era}/ensemble_mean_0p1.nc'
    if not os.path.exists(ens_path):
        print(f"Skipping {era} (missing {ens_path})")
        return

    out_dir = os.path.join(OUT_DIR, era, 'data')
    os.makedirs(out_dir, exist_ok=True)

    print(f"[{era}] Loading {ens_path}...", flush=True)
    ds = netCDF4.Dataset(ens_path)
    v_t = ds.variables['air_temperature']
    v_p = ds.variables['precipitation']
    t_raw = v_t[:]
    p_raw = v_p[:]
    ds.close()

    t = np.ma.filled(t_raw, np.nan).astype(np.float32)
    p = np.ma.filled(p_raw, np.nan).astype(np.float32)

    for m in range(12):
        t[m] = fill_missing(t[m])
        p[m] = fill_missing(p[m])

    # Monthly arrays: int16 (tenths of °C) and uint16 (tenths of mm)
    for m in range(12):
        t_q = np.clip(np.round(t[m] * 10.0), -32768, 32767).astype('<i2')
        p_q = np.clip(np.round(p[m] * 10.0), 0, 65535).astype('<u2')
        write_gz(os.path.join(out_dir, f't_{m}.bin.gz'), t_q)
        write_gz(os.path.join(out_dir, f'p_{m}.bin.gz'), p_q)

    # Annual mean (m=12): temp mean, precip mean (matching build_static.py)
    t_ann = np.clip(np.round(np.mean(t, axis=0) * 10.0), -32768, 32767).astype('<i2')
    p_ann = np.clip(np.round(np.mean(p, axis=0) * 10.0), 0, 65535).astype('<u2')
    write_gz(os.path.join(out_dir, 't_12.bin.gz'), t_ann)
    write_gz(os.path.join(out_dir, 'p_12.bin.gz'), p_ann)

    # Wettest / driest month indices (uint8, 0..11)
    p_max = np.argmax(p, axis=0).astype(np.uint8)
    p_min = np.argmin(p, axis=0).astype(np.uint8)
    write_gz(os.path.join(out_dir, 'p_max.bin.gz'), p_max)
    write_gz(os.path.join(out_dir, 'p_min.bin.gz'), p_min)

    total_bytes = sum(os.path.getsize(os.path.join(out_dir, f)) for f in os.listdir(out_dir))
    print(f"[{era}] Done! {total_bytes / (1024*1024):.1f} MB total in {out_dir}", flush=True)

if __name__ == '__main__':
    for era in ERAS:
        build_era(era)
    print("All compact data built!")
