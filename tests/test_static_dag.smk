from pathlib import Path
from snakemake.io import external

N_TILES = 2
N_IMAGES = 10

FINAL_TARGET = "results/final.txt"


def image_target(tile, image):
    return f"processed/tile_{tile}/image_{image}.txt"


def tile_target(tile):
    return f"tiles/tile_{tile}.txt"


rule all:
    input:
        FINAL_TARGET


rule preprocess:
    input:
        external(
            "normalized/tile_{tile}/image_{image}.txt",
            source_pattern="raw/tile_{tile}/image_{image}_{timestamp}.txt",
        )
    output:
        "processed/tile_{tile}/image_{image}.txt"
    run:
        from pathlib import Path
        import shutil

        Path(str(output[0])).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(str(input[0]), str(output[0]))


rule tile:
    input:
        lambda wc: [
            image_target(wc.tile, image)
            for image in range(N_IMAGES)
        ]
    output:
        "tiles/tile_{tile}.txt"
    run:
        path = Path(output[0])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("tile complete")


rule final:
    input:
        [tile_target(tile) for tile in range(N_TILES)]
    output:
        FINAL_TARGET
    run:
        path = Path(output[0])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("analysis complete")