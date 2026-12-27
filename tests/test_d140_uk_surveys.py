"""The UKOLN index records the survey period, never a linked site's age."""
import pytest
from creeperman.d140 import directory_feed as feed, uk_surveys

INDEX = b"""<title>UKOLN - UK Web Focus - Survey of Search Engines on UK University Web Sites</title>
<dt>Survey data (January 2000)</dt>
<dd><a href="survey-jan2000.html">[Survey]</a></dd>"""


def test_match_only_same_survey_and_label():
    row, = feed.candidates("uksearch", INDEX)
    assert row["year"] == 2000 and uk_surveys.issue(row["url"]) == "January 2000"
    assert not feed.candidates("uksearch", INDEX.replace(b"jan2000", b"jan2001"))
    assert not feed.candidates("uksearch", INDEX.replace(b"survey-", b"https://other.example/survey-"))
    assert not feed.candidates("uksearch", INDEX.replace(b"[Survey]", b"[Article]"))
    with pytest.raises(ValueError):
        feed.candidates("uksearch", INDEX.replace(b"UKOLN", b"Other"))
