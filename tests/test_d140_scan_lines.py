"""Synthetic, offline checks for the small-print URI strip reader."""
import json

import pytest

from creeperman.d140 import scan_lines as sl


def pgm(width=220, height=90):
    data = bytearray(b"\xff" * (width * height))
    for y in range(10, 29):
        data[width*y + 50:width*y + 53] = b"\x00" * 3
    return f"P5\n{width} {height}\n255\n".encode() + data


def line(word="hup://www.example.org/", *, x=10, y=10, w=180, h=20, n=2):
    return [(0, len(word), x, y, x+w, y+h, 40, n, word)]


def test_no_hints_or_wrong_print_size_need_no_raster_processing():
    assert sl.prepare(pgm(), (220, 90), [
        line("plain text"), line("user@example.org"), line(h=10), line(h=35),
    ]) is None


def test_crop_provenance_stays_with_each_original_line_and_outward_rounds():
    pytest.importorskip("PIL")
    lines = iter([line(), line("www.example.net", x=0, y=70, w=220, n=9)])
    raw, size, maps = sl.prepare(pgm(), (220, 90), lines)
    assert raw.startswith(b"P5\n480 160\n255\n")
    assert size == (480, 160)
    assert min(raw[-480*160:]) < 100
    one, two = json.loads(json.dumps(maps))
    assert one["tsv_lines"] == [2, 2] and two["tsv_lines"] == [9, 9]
    assert one["crop_box"] == [8, 9, 194, 32]
    assert one["source_box"] == [8, 8, 194, 33]
    assert two["source_box"][0] == 0 and two["source_box"][2:] == [220, 90]
    for item in maps:
        assert sl.remap(item["target_box"], maps) == item["source_box"]
    l, t, r, b = one["target_box"]
    assert sl.remap([l+1, t+1, l+9, t+7], maps) == [8, 8, 13, 12]
    for invalid in ([l-1, t, r, b], [l, t, r, two["target_box"][3]], [l, t, l, b],
                    [l, t, r, b+1], [l, b, r, t], [-1, t, r, b]):
        assert sl.remap(invalid, maps) is None
    one["source_box"][2] += 1
    assert sl.remap(one["target_box"], [one]) is None


def test_input_ends_at_page_edges_and_disjoint_columns_stay_separate():
    pytest.importorskip("PIL")
    rows = [line(x=0, y=0, w=90), line(x=130, y=0, w=90, n=3)]
    _, _, maps = sl.prepare(pgm(), (220, 90), rows)
    assert [item["source_box"][:2] for item in maps] == [[0, 0], [128, 0]]
    assert maps[0]["target_box"][3] < maps[1]["target_box"][1]


def test_malformed_pgm_and_budget_excess_cannot_be_partial_success():
    for data in (pgm()[:-1], pgm()+b"x", pgm(210, 90), b"P6\n220 90\n255\n"):
        with pytest.raises(ValueError, match="invalid PGM"):
            sl.prepare(data, (220, 90), [line()])
    with pytest.raises(ValueError, match="row limit"):
        sl.prepare(pgm(), (220, 90), (line() for _ in range(sl.MAX_ROWS + 1)))
    with pytest.raises(ValueError, match="pixel limit"):
        sl.prepare(pgm(4096), (4096, 90), [line(w=4000)] * sl.MAX_ROWS)
