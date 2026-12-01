import re
from datetime import datetime

import pytest

from creeperman.core import timestamp_year


def legacy(timestamp):
    if not re.fullmatch(r"[0-9]{14}", timestamp):
        raise ValueError("expected full capture timestamp")
    return datetime.strptime(timestamp, "%Y%m%d%H%M%S").year


@pytest.mark.parametrize("timestamp", [
    "00010101000000", "19961231235959", "19970101000000", "20000229010203",
    "19990229010203", "19000229000000", "19960001235959", "19961231240000",
    "19961231236000", "19961231235960", "19961232000000", "00000000000000",
    "1996120123595", "199612012359591", "１９９６１２０１２３５９５９", "1996-01-01", None, b"19961231235959",
])
def test_compact_timestamp_preserves_year_or_quarantine_reason(timestamp):
    try:
        expected = legacy(timestamp)
    except (ValueError, TypeError) as exc:
        with pytest.raises(type(exc)) as result:
            timestamp_year(timestamp)
        assert str(result.value) == str(exc)
    else:
        assert timestamp_year(timestamp) == expected
