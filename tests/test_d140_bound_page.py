"""No unsupported host or insecure page can starve a configured HTTPS discovery route."""
from creeperman.d140.catalog import RoutedPages
from creeperman import source_pages


class Rows:
    def __iter__(self):
        for url in ("https://pending.net/", "http://active.org/", "https://redirect.org/", "https://active.org/"):
            yield {"url": url}

    def close(self):
        self.closed = True


def test_only_approved_candidate_and_robots_hosts_can_start(monkeypatch):
    rows = Rows()
    monkeypatch.setattr(source_pages.PageFrontier, "network_candidates", lambda *_: rows)
    pages = RoutedPages.__new__(RoutedPages)
    pages.permitted_hosts = ["active.org", "redirect.org"]
    pages._robots_fetch_state = lambda origin, agent: (
        "https://pending.net/rules" if "redirect" in origin else origin + "/robots.txt", [])
    assert list(pages.network_candidates(4)) == [{"url": "https://active.org/"}]
    assert rows.closed
    pages.permitted_hosts.append("pending.net")
    assert len(list(pages.network_candidates(4))) == 3
