"""Bounded second reading of small URI-like lines on a grayscale PDF page.

The first pass supplies locations only. No text from different lines is joined
or used to complete an OCR token. Coordinates are half-open pixel rectangles.
"""
from __future__ import annotations

import io
import re

from .common import require

MAX_ROWS = 64
MAX_PIXELS = 8 * 1024**2
ROW_HEIGHT = 40
SCALE = 2
HINT = re.compile(r":/|ww|^h.{2,5}[?:]", re.I)


def _regions(lines, width, height):
    for words in lines:
        if not words or not HINT.search(" ".join(w[-1] for w in words)[:14]):
            continue
        # First word may be a speck or have an over-tall punctuation box.
        first = words[0]
        if not any(14 <= w[5] - w[3] <= 25 for w in words):
            continue
        x = max(0, first[2] - 2)
        end = min(width, max(w[4] for w in words) + 4)
        top = first[3] if first[5] - first[3] <= 25 else first[5] - 20
        if end > x and top < height:
            yield x, top - 9, end, [first[7], words[-1][7]]


def prepare(image, size, lines):
    """Pack at most one bounded strip per hint, preserving original TSV rows."""
    width, height = size
    header = re.match(rb"P5\s+(\d+)\s+(\d+)\s+255\s", image[:128])
    require(header and tuple(map(int, header.groups())) == (width, height)
            and 0 < width <= 4096 and 0 < height <= 4096
            and len(image) == header.end() + width * height, "invalid PGM for line OCR")
    rows = []
    for region in _regions(lines, width, height):
        require(len(rows) < MAX_ROWS, "line OCR row limit")
        rows.append(region)
    if not rows:
        return None
    w = max(r - x for x, _, r, _ in rows) + 20
    h = ROW_HEIGHT * len(rows)
    require(w * h * SCALE**2 <= MAX_PIXELS, "line OCR pixel limit")
    try:
        from PIL import Image, ImageFilter
    except ImportError as exc:
        raise ValueError("line OCR requires Pillow") from exc

    page = Image.frombuffer("L", (width, height), memoryview(image)[header.end():], "raw", "L", 0, 1)
    sheet = Image.new("L", (w, h), 255)
    mappings = []
    for i, (x, y, r, ids) in enumerate(rows):
        # Move both cuts to nearby bright valleys so adjacent text cannot
        # intrude even when the first-pass bounding box clips descenders.
        crop = page.crop((x, max(0, y), r, min(height, y + 39)))
        light = crop.resize((1, crop.height), Image.Resampling.BOX).tobytes()

        def cut(lo, hi, preferred):
            return max(range(lo, hi), key=lambda n: (
                light[y + n - max(0, y)] if 0 <= y + n < height else 255, -abs(n - preferred)))

        top = max(0, y + cut(3, 14, 8))
        bottom = min(height, y + cut(25, 35, 30) + 1)
        if bottom <= top:
            continue
        crop_box = [x, top, r, bottom]
        dst = i * ROW_HEIGHT + top - y
        sheet.paste(page.crop(crop_box), (10, dst))
        # Interpolation and smoothing extend ink slightly beyond each cut.
        # Keep the exact cut and a one-pixel vertical halo, clipped to the page.
        source = [x, max(0, top - 1), r, min(height, bottom + 1)]
        target = [10, dst + source[1] - top, 10 + r - x, dst + source[3] - top]
        mappings.append(dict(crop_box=crop_box, source_box=source,
                             target_box=[v * SCALE for v in target], tsv_lines=ids))
    if not mappings:
        return None
    out = sheet.resize((w * SCALE, h * SCALE), Image.Resampling.BICUBIC)
    out = out.filter(ImageFilter.GaussianBlur(1.2))
    stream = io.BytesIO()
    out.save(stream, format="PPM")  # Pillow emits binary P5 for grayscale.
    return stream.getvalue(), out.size, mappings


def remap(box, mappings):
    """Reject padding, ambiguous cross-row boxes and empty rectangles."""
    x, y, r, b = box
    if not (0 <= x < r and 0 <= y < b):
        return None
    for item in mappings:
        left, top, right, bottom = item["target_box"]
        if left <= x and top <= y and r <= right and b <= bottom:
            sx, sy, sr, sb = item["source_box"]
            if (sr - sx) * SCALE != right - left or (sb - sy) * SCALE != bottom - top:
                return None
            return [sx + (x - left) // SCALE, sy + (y - top) // SCALE,
                    sx + (r - left + SCALE - 1) // SCALE, sy + (b - top + SCALE - 1) // SCALE]
    return None
