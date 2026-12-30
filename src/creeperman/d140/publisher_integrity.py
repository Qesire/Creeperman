"""Apply the frozen review policy before scheduling a retained publisher entry."""

from __future__ import annotations

from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from .. import source_review
from .common import digest, fingerprint, require


@contextmanager
def frozen(options, root, policy):
    """Share the actual historical-label logic with settlement. No index is opened."""
    with TemporaryDirectory() as tmp, closing(source_review.ReviewContext(
            {"source_review": options}, Path(root), Path(tmp))) as ctx:
        require(ctx.policy_sha256 == digest(policy) and ctx.tlds and not ctx.diagnostics,
                "publisher hostname policy unavailable or changed")
        yield ctx
        require(ctx.unchanged(), "publisher hostname table changed")


def classify(ctx, year, name):
    require(type(year) is int and year in range(1996, 2002) and ctx.tlds,
            "invalid publisher date or unavailable hostname policy")
    return source_review._integrity(name, year, ctx)


def partition(plans, ctx):
    """Separate whole invalid historical intents. Never relabel a mixed or valid hold."""
    eligible, excluded = [], []
    for plan in plans:
        require(plan["policy"] == ctx.policy_sha256 and plan["entries"], "different publisher policy")
        year = plan["spec"]["edition_year"]
        bad = []
        for e in plan["entries"]:
            name = e["selector"]["hostname"]
            why = classify(ctx, year, name)
            if why is not None:
                require(why in {"unrecognized_terminal_tld", "predates_tld_delegation"},
                        "publisher host syntax needs attention")
                bad.append([year, name, why])
        if bad:
            require(len(bad) == len(plan["entries"]), "mixed publisher intent requires a new selection")
            excluded.append(dict(id=fingerprint(plan), policy=ctx.policy_sha256, batch=plan["batch"], rows=bad))
        else:
            eligible.append(plan)
    return eligible, excluded
