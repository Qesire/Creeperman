"""Compare fixed and measured targets under the same unfinished-work limit."""
import argparse
from concurrent.futures import ProcessPoolExecutor
import json
from unittest.mock import patch

import check_stock_replay_20261227 as replay
from creeperman.d140 import directory_stock


def control(high, pause):
    replay.PAUSE = pause
    target = directory_stock.target

    def fixed(*args, **kwargs):
        v = target(*args, **kwargs)
        return dict(v, low=2, target=high)

    with patch.object(directory_stock, "target", fixed if high else target):
        return replay.run(10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=35, choices=(35, 60))
    pause = (46, 46 + parser.parse_args().seconds)
    with ProcessPoolExecutor(3) as pool:
        trials = dict(zip(("fixed_3", "fixed_6", "adaptive"), pool.map(control, (3, 6, None), [pause] * 3)))
    print(json.dumps(dict(offline=True, trace=replay.TRACE, feed_pause_s=pause, max_pending=10,
                          delay="median_time_total_per_url", trials=trials), indent=2, sort_keys=True))
