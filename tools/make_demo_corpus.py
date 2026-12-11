#!/usr/bin/env python3
"""Generate deterministic PNG test fixtures using only the Python standard library."""
import argparse
import json
import pathlib
import struct
import zlib


def generate(destination, count=32):
    destination = pathlib.Path(destination)
    destination.mkdir(parents=True, exist_ok=True)

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    images = []
    for index in range(count):
        width, height = 256, 256
        rows = bytearray()
        for y in range(height):
            rows.append(0)
            for x in range(width):
                rows.extend(((x + index * 7) % 256, (y + index * 13) % 256, (x ^ y ^ index) % 256))
        png = b"\x89PNG\r\n\x1a\n"
        png += chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
        png += chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")
        filename = f"image-{index}.png"
        (destination / filename).write_bytes(png)
        images.append({"id": f"image-{index}", "version": "1", "file": filename})
    images.append({"id": "demo", "version": "1", "file": "image-0.png"})
    (destination / "manifest.json").write_text(json.dumps({"images": images}, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("destination", type=pathlib.Path)
    generate(parser.parse_args().destination)

