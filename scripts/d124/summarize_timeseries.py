"""Summarize supplied node telemetry; never connect to a production node."""
import argparse
from collections import defaultdict
import csv
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import statistics


def percentile(values, fraction=.95):
    """Nearest-rank quantile; make small-sample P95 reproducible."""
    ordered = sorted(values)
    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


def summarize(path, *, window_seconds=None, inspection_slots=None, occupied_slot_seconds=None,
              available_slot_seconds=None):
    path = Path(path)
    raw = path.read_bytes()
    groups = defaultdict(list)
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        if not {'节点', '北京时间', 'CPU忙%'}.issubset(reader.fieldnames or []):
            raise ValueError('expected D123 node timeseries CSV columns')
        columns = reader.fieldnames
        for row in reader:
            groups[row['节点']].append(row)
    if not groups:
        raise ValueError('empty telemetry window')
    if window_seconds is not None and window_seconds <= 0:
        raise ValueError('window_seconds must be positive')
    result = {'schema': 'creeperman-node-window-v1', 'input_sha256': hashlib.sha256(raw).hexdigest(),
              'percentile_method': 'nearest_rank', 'reported_window_seconds': window_seconds, 'nodes': {}}
    spans = []
    for node, rows in groups.items():
        times = [datetime.strptime(row['北京时间'], '%H:%M:%S') for row in rows]
        if times != sorted(times):
            raise ValueError('timestamps must increase within a single local date')
        first, last = times[0], times[-1]
        spans.append((first, last))
        item = {'samples': len(rows), 'first_sample': rows[0]['北京时间'],
                'last_sample': rows[-1]['北京时间'], 'point_span_seconds': (last - first).total_seconds(),
                'duplicate_timestamps': len(times) - len(set(times)), 'metrics': {}}
        for name in columns:
            if name in ('节点', '北京时间'):
                continue
            values = [float(row[name]) for row in rows if row.get(name) not in ('', None, '—')]
            if not values:
                continue
            if not all(math.isfinite(value) for value in values):
                raise ValueError('non-finite telemetry in ' + name)
            stats = dict(n=len(values), mean=statistics.mean(values), p95=percentile(values),
                         minimum=min(values), maximum=max(values))
            if name in ('区间换入MiB', '区间换出MiB'):
                stats['total'] = sum(values)
                if window_seconds is not None:
                    stats['per_reported_window_second'] = sum(values) / window_seconds
            item['metrics'][name] = stats
        paired = [float(row['CPU忙%']) + float(row['IO等待%']) for row in rows
                  if row.get('IO等待%') not in ('', None, '—')]
        if paired:
            item['paired_busy_plus_iowait_mean'] = statistics.mean(paired)
        result['nodes'][node] = item
    overlap_start, overlap_end = max(x[0] for x in spans), min(x[1] for x in spans)
    result['common_sample_point_span_seconds'] = max(0, (overlap_end - overlap_start).total_seconds())
    slot_values = (inspection_slots, occupied_slot_seconds, available_slot_seconds)
    if any(value is not None for value in slot_values):
        if (any(value is None or value <= 0 for value in (inspection_slots, available_slot_seconds))
                or occupied_slot_seconds is None or not 0 <= occupied_slot_seconds <= available_slot_seconds):
            raise ValueError('slot analysis needs positive capacity and a valid occupied duration')
        result['inspection_capacity'] = {
            'nominal_slots': inspection_slots, 'occupied_slot_seconds': occupied_slot_seconds,
            'available_slot_seconds': available_slot_seconds,
            'occupancy_fraction': occupied_slot_seconds / available_slot_seconds,
            'equivalent_window_at_constant_slots_seconds': available_slot_seconds / inspection_slots,
            'assumption': 'constant slot limit; validate against actual slot-window timestamps',
        }
    result['interpretation'] = [
        'CPU busy and I/O wait are separate supplied counters, not a process attribution.',
        'Point timestamp spans exclude the unrecorded start of each first sampling interval.',
        'Percentiles of unrelated request populations must not be subtracted as per-request attribution.',
        'No task throughput, baseline membership, qualification or net EED is inferred from utilization.',
    ]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--window-seconds', type=float)
    parser.add_argument('--inspection-slots', type=int)
    parser.add_argument('--occupied-slot-seconds', type=float)
    parser.add_argument('--available-slot-seconds', type=float)
    parser.add_argument('--out', type=Path)
    args = parser.parse_args()
    result = summarize(args.csv, window_seconds=args.window_seconds, inspection_slots=args.inspection_slots,
        occupied_slot_seconds=args.occupied_slot_seconds, available_slot_seconds=args.available_slot_seconds)
    text = json.dumps(result, ensure_ascii=False, indent=2) + '\n'
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding='utf-8')
    else:
        print(text, end='')


if __name__ == '__main__':
    main()
