import pytest

from creeperman.local_batches import inventory


def test_inventory_preserves_frozen_manifest_identity(tmp_path):
    for name in ("z.cdxj", ".private.cdxj", "B.CDXJ", "a.cdxj", "ignore.txt"):
        (tmp_path / name).write_bytes(name.encode("ascii"))
    nested = tmp_path / "subdirectory"
    nested.mkdir()
    (nested / "child.cdxj").touch()

    expected = []
    for path in sorted(tmp_path.glob("*.cdxj"), key=lambda part: part.name):
        stat = path.stat()
        expected.append([path.name, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_ino])
    assert inventory(tmp_path) == expected


def test_inventory_rejects_nonregular_entries(tmp_path):
    (tmp_path / "directory.cdxj").mkdir()
    with pytest.raises(ValueError, match="expected a regular CDXJ file: directory.cdxj"):
        inventory(tmp_path)


def test_inventory_does_not_follow_a_link_to_a_regular_file(tmp_path):
    target = tmp_path / "source"
    target.touch()
    link = tmp_path / "alias.cdxj"
    try:
        link.symlink_to(target)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable on this volume: {exc}")
    with pytest.raises(ValueError, match="expected a regular CDXJ file: alias.cdxj"):
        inventory(tmp_path)


@pytest.mark.parametrize(('sizes', 'ends'), [
    ([1] * 11, [8, 11]),
    ([1] * 1200, [512, 1024, 1200]),
    ([64 * 1024] * 520, [256, 512, 520]),
    ([16 * 1024 * 1024, 1] * 32, list(range(8, 65, 8))),
    ([1] * 80 + [16 * 1024 * 1024] * 9, [80, 88, 89]),
])
def test_directory_count_and_byte_budget(sizes, ends):
    from creeperman.local_batches import frozen_batch_ends, plan_batch_ends

    unique = [(None, size) for size in sizes]
    assert plan_batch_ends(unique) == ends
    layout = {"batch_layout": {"schema": "local-directory-batches-v1", "ends": ends}}
    assert frozen_batch_ends(layout, unique) == ends


@pytest.mark.parametrize(('size', 'ends'), [(1, [513]), (65536, [257]), (65537, [64]), (1, [4, 3, 64])])
def test_frozen_microbatch_budgets_and_boundaries_are_validated(size, ends):
    from creeperman.local_batches import frozen_batch_ends

    unique = [(None, size)] * ends[-1]
    layout = {"batch_layout": {"schema": "local-directory-batches-v1", "ends": ends}}
    with pytest.raises(ValueError, match="frozen"):
        frozen_batch_ends(layout, unique)
