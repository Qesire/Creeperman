"""Recover unused Windows transfer slots without changing HTTP permit times."""


def extra_slots(*, limit, target, previous, successes, since_cut, since_probe,
                losses, pending, live, metadata, ocr, metadata_due, normal):
    """Return a replacement for the ordinary growth step, or leave it unchanged.

    The dispatcher starts new work at metadata. It cannot fill an empty OCR
    queue directly. Do not expand if a metadata request is already waiting.
    """
    if (limit < 1 or target <= limit or successes < 2 or since_cut < 3
            or since_probe < 1.4 or pending < limit or live < 1
            or metadata is None or ocr is None or metadata or not metadata_due):
        return normal, ''
    # Only consecutive successes earned since the last cut/probe count.
    # A queue left behind by a cut must drain before a recovery probe.
    if (previous > limit and pending <= limit and ocr <= 1
            and (losses <= 1 or successes >= 3)):
        step = min(target - limit, previous - limit, max(1, limit // 2))
        if step > normal:
            return step, 'recover'
    # A moderate one-sided queue can coexist with an idle permit. Never
    # grow through general congestion or when there was a recent failure.
    if (not normal and not losses and 0 < ocr <= max(1, limit // 4)
            and live + ocr >= limit - 1 and pending == limit):
        return 1, 'metadata_gap'
    return normal, ''
