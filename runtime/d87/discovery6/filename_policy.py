"""Bind the local consumers to the same context-aware rule as the Azure index."""
from pathlib import Path
from creeperman import recall_file_filter as rules
from creeperman.core import sha
from creeperman.recall_clean_ledger import weak

REQUIRED = 'filename-exclusion-2'


def binding():
    if rules.VERSION != REQUIRED:
        raise ValueError('unexpected filename filter version: ' + rules.VERSION)
    return dict(file_rule=rules.VERSION, file_filter_sha256=sha(Path(rules.__file__)))
