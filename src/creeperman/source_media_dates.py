"""Decode retained ISO calendar fields without assigning website years.

ECMA-119 (2nd ed.) 9.1.5 describes an extent's recording time; 8.4.26--29
describe volume creation/modification/expiration/effective times. Neither is a
target website capture date. Keep the original bytes and the stated UTC offset.
https://ecma-international.org/wp-content/uploads/ECMA-119_2nd_edition_december_1987.pdf
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone


def _calendar(year, month, day, hour, minute, second, hundredths, offset):
    if not -48 <= offset <= 52:
        raise ValueError("UTC offset is outside ECMA-119's -48..52 quarter-hour range")
    if not 0 <= hundredths <= 99:
        raise ValueError("hundredths are outside 0..99")
    value = datetime(year, month, day, hour, minute, second, hundredths * 10000,
                     tzinfo=timezone(timedelta(minutes=15 * offset)))
    return {"status": "valid", "recorded_time": value.isoformat(),
            "recorded_year": value.year, "utc_time": value.astimezone(timezone.utc).isoformat(),
            "utc_offset_minutes": offset * 15}


def recording_date(raw):
    """Decode a seven-byte Directory Record date, including explicit unknowns."""
    result = {"raw_hex": raw.hex(), "semantics": "iso9660_extent_recording_time"}
    if len(raw) != 7:
        return {**result, "status": "invalid", "reason": "expected_seven_bytes"}
    if raw == bytes(7):
        return {**result, "status": "unspecified"}
    try:
        return {**result, **_calendar(1900 + raw[0], *raw[1:6], 0,
                                      int.from_bytes(raw[6:], "big", signed=True))}
    except (ValueError, OverflowError) as exc:
        return {**result, "status": "invalid", "reason": str(exc)}


def recording_date_hex(value):
    """Read old parser fields without trusting a newer derived-date sidecar."""
    if value is None:
        return {"status": "not_recorded", "semantics": "iso9660_extent_recording_time"}
    if not isinstance(value, str):
        return {"status": "invalid", "reason": "recording_date_hex_is_not_a_string"}
    try:
        raw = bytes.fromhex(value)
    except ValueError:
        return {"status": "invalid", "reason": "invalid_recording_date_hex"}
    return recording_date(raw)


def volume_date(raw, name):
    result = {"raw_hex": raw.hex(), "semantics": "iso9660_volume_" + name + "_time"}
    if len(raw) != 17:
        return {**result, "status": "invalid", "reason": "expected_seventeen_bytes"}
    if raw == b"0" * 16 + b"\x00":
        return {**result, "status": "unspecified"}
    try:
        # Do not normalize a malformed field through the host's locale or TZ.
        if not raw[:16].isdigit():
            raise ValueError("volume calendar fields are not ASCII digits")
        fields = [int(raw[a:b]) for a, b in ((0, 4), (4, 6), (6, 8), (8, 10),
                                           (10, 12), (12, 14), (14, 16))]
        return {**result, **_calendar(*fields, int.from_bytes(raw[16:], "big", signed=True))}
    except (ValueError, OverflowError) as exc:
        return {**result, "status": "invalid", "reason": str(exc)}


def volume_metadata(image, original, namespace):
    """Read one primary descriptor and retain its byte locations once per ISO."""
    descriptor = image.pvd
    start = descriptor.extent_location() * descriptor.logical_block_size()
    old = original.tell()
    try:
        original.seek(start)
        raw = original.read(2048)
    finally:
        original.seek(old)
    if len(raw) != 2048 or raw[:7] != b"\x01CD001\x01":
        raise ValueError("primary ISO volume descriptor locator does not match retained bytes")
    identifiers = {}
    for name, begin, end in (("system", 8, 40), ("volume", 40, 72), ("volume_set", 190, 318),
                             ("publisher", 318, 446), ("preparer", 446, 574), ("application", 574, 702)):
        value = raw[begin:end]
        identifiers[name] = {"text": value.decode("ascii", "replace").rstrip(" \x00"),
                             "raw_hex": value.hex(), "byte_range": [start + begin, end - begin]}
    dates = {}
    for name, begin in (("creation", 813), ("modification", 830), ("expiration", 847), ("effective", 864)):
        dates[name] = {**volume_date(raw[begin:begin + 17], name), "byte_range": [start + begin, 17]}
    return {"schema": "iso-media-metadata-v1", "iso_namespace": namespace,
            "primary_volume_descriptor": {"byte_range": [start, 2048], "identifiers": identifiers, "dates": dates},
            "date_scope": "container_and_member_recording_metadata_not_target_website_years"}
