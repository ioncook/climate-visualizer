import os
import gzip
import numpy as np

OUT_DIR = 'docs'
ERAS = [
    "1901_1930", "1931_1960", "1961_1990", "1991_2020",
    *[f"{p}/{s}" for p in ("2041_2070", "2071_2099")
      for s in ("ssp119", "ssp126", "ssp245", "ssp370", "ssp434", "ssp460", "ssp585")]
]

def load_gz(path, dtype):
    with gzip.open(path, 'rb') as f:
        return np.frombuffer(f.read(), dtype=dtype).reshape(1800, 3600)

def build_era_chunks(era):
    data_dir = os.path.join(OUT_DIR, era, 'data')
    if not os.path.exists(os.path.join(data_dir, 't_0.bin.gz')):
        return
    chunk_dir = os.path.join(data_dir, 'chunks')
    if os.path.exists(os.path.join(chunk_dir, '_done')):
        return
    os.makedirs(chunk_dir, exist_ok=True)

    # Stack (1800, 3600, 24) int16: 12 temps + 12 precips
    cube = np.empty((1800, 3600, 24), dtype='<i2')
    for m in range(12):
        cube[:, :, m] = load_gz(os.path.join(data_dir, f't_{m}.bin.gz'), '<i2')
        cube[:, :, 12 + m] = load_gz(os.path.join(data_dir, f'p_{m}.bin.gz'), '<u2').astype('<i2')

    # 18 x 36 chunks of 100 x 100 pixels (10° x 10°)
    for cy in range(18):
        y0, y1 = cy * 100, (cy + 1) * 100
        for cx in range(36):
            x0, x1 = cx * 100, (cx + 1) * 100
            sub = np.ascontiguousarray(cube[y0:y1, x0:x1, :])
            with gzip.open(os.path.join(chunk_dir, f'{cy}_{cx}.bin.gz'), 'wb', compresslevel=5) as f:
                f.write(sub.tobytes())

    with open(os.path.join(chunk_dir, '_done'), 'w') as f:
        f.write('ok')
    print(f"[{era}] Popup chunks ready!", flush=True)

if __name__ == '__main__':
    for era in ERAS:
        build_era_chunks(era)
    print("ALL POPUP CHUNKS COMPLETE!")
