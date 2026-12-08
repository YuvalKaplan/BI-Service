"""
The SEC share counts alone (step 5 of scripts/current_sec_active_etfs.py, the monthly SEC run):
reads the screened US companies' latest 10-Q / 10-K cover pages not stored yet (sec_share_count)
and lets them settle the stored histories they are far off (modules/sec/share_counts.py).
--apply-only skips EDGAR and only settles from the stored counts.

Needs SECRET_SEC_USER_AGENT (e.g. "BI-Service admin@example.com") in the environment.

Usage:
    python scripts/current_sec_share_counts.py --dev
    python scripts/current_sec_share_counts.py --prod [--apply-only]
"""
import atexit
import sys
from modules.object.exit import cleanup
from modules.sec import share_counts

atexit.register(cleanup)

if __name__ == '__main__':
    stats = share_counts.apply() if '--apply-only' in sys.argv else share_counts.run()
    print(share_counts.summary(stats))
