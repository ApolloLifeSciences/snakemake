import argparse
import os
import time
from pathlib import Path


def simulate(tiles, images, interval):
    total = tiles * images
    completed = 0

    start = time.perf_counter()

    for tile in range(tiles):
        directory = Path("raw") / f"tile_{tile}"
        directory.mkdir(parents=True, exist_ok=True)

        for image in range(images):
            timestamp = time.time_ns()

            filename = f"image_{image}_{timestamp}.txt"

            final_path = directory / filename
            temporary_path = directory / (filename + ".tmp")

            temporary_path.write_text(f"RAW tile={tile} image={image}\n")

            # Publish only when the file is complete.
            os.replace(temporary_path, final_path)

            completed += 1

            if completed % 1000 == 0:
                elapsed = time.perf_counter() - start
                print(
                    f"Acquired {completed}/{total} ({completed / elapsed:.1f} files/s)",
                    flush=True,
                )

            if interval > 0:
                time.sleep(interval)

    elapsed = time.perf_counter() - start
    print(
        f"Acquisition completed: {total} files in {elapsed:.2f} seconds",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("--tiles", type=int, default=2)
    parser.add_argument("--images", type=int, default=10)
    parser.add_argument("--interval", type=float, default=0.01)

    args = parser.parse_args()

    simulate(args.tiles, args.images, args.interval)
