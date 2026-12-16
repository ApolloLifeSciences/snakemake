import argparse
import os
import time
from pathlib import Path


def simulate_acquisition(root, n_tiles, n_images, interval):
    start = time.perf_counter()
    n = 0

    for tile in range(n_tiles):
        for image in range(n_images):
            time.sleep(interval)

            directory = root / f"tile_{tile}"
            directory.mkdir(parents=True, exist_ok=True)

            path = directory / f"image_{image}.txt"
            temporary = directory / f"image_{image}.tmp"

            # Write first, then atomically publish the completed file.
            temporary.write_text(f"RAW tile={tile} image={image}")
            os.replace(temporary, path)

            n += 1

            if n % 1000 == 0:
                elapsed = time.perf_counter() - start
                print(
                    f"[ACQUISITION] {n:,} files, "
                    f"{elapsed:.1f}s, "
                    f"{n / elapsed:.2f} files/s",
                    flush=True,
                )

    elapsed = time.perf_counter() - start

    print(
        f"\nAcquisition finished: {n:,} files "
        f"in {elapsed:.2f}s "
        f"({n / elapsed:.2f} files/s)",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("raw"))
    parser.add_argument("--tiles", type=int, default=5)
    parser.add_argument("--images", type=int, default=1000)
    parser.add_argument("--interval", type=float, default=0.01)

    args = parser.parse_args()

    simulate_acquisition(
        root=args.root,
        n_tiles=args.tiles,
        n_images=args.images,
        interval=args.interval,
    )
