"""Worker-side dispatch accounting. No network calls or mutations to job ledgers."""
import shutil
from pathlib import Path

DISK_MIN_67 = 4096 * 1024**2
MEMORY_MIN_67 = 166 * 1024**2


def capacity_sample67(root):
    """Match fleet resource checks, including space available to the service user."""
    available = next(line for line in Path('/proc/meminfo').read_text().splitlines()
                     if line.startswith('MemAvailable:'))
    return shutil.disk_usage(root).free, int(available.split()[1]) * 1024


def blocked67(sample):
    disk, memory = sample
    if disk < DISK_MIN_67:
        return 'disk'
    if memory < MEMORY_MIN_67:
        return 'memory'
    return ''


def preclaim67(sample, unsent, deferred, stopped):
    """Avoid idle leases. Allow existing acknowledgements and stop notices to drain."""
    if unsent or deferred or stopped:
        return ''
    return blocked67(sample)


def dispatch_result67(report, observations):
    """Distinguish a returned lease from real attempts. Never infer a cause from a small margin."""
    out = dict(report)
    if not observations:
        raise ValueError('missing resource samples')
    minimum = tuple(min(a) for a in zip(*observations))
    evidence = dict(samples=len(observations), disk_min_mib=minimum[0] // 2**20,
                    memory_min_mib=minimum[1] // 2**20,
                    disk_margin_mib=(minimum[0] - DISK_MIN_67) // 2**20,
                    low=blocked67(minimum))
    result = report.get('result') or {}
    requests = (report.get('transport') or {}).get('requests')
    attempted = result.get('attempted')
    if report.get('state') == 'complete' and report.get('claimed', 0) > 0:
        if attempted == 0 and requests == 0:
            out['state'] = 'no_attempt'
            evidence['reason'] = result.get('hold') or 'unconfirmed'
        elif not isinstance(attempted, int) or not isinstance(requests, int):
            out['state'] = 'incomplete_telemetry'
        elif requests == 0:
            out['state'] = 'no_request'
        elif attempted == 0:
            out['state'] = 'no_commit_attempt'
    out['health67'] = evidence
    return out
