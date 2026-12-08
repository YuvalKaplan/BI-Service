"""
The share check alone, as the cron runs it on the generation day before the company builder
(modules/ticker/share_check.py): each company of the latest stored screen, its quote cap against
its stored cap; a gap of config.ShareCheck.UNCONFIRMED_FACTOR or more is settled by the SEC count or
FMP's financials, or left unconfirmed - out of best ideas until settled. A re-run replaces the
screen's rows.

Usage:
    python scripts/current_share_check.py --dev
    python scripts/current_share_check.py --prod
"""
import atexit
from modules.object.exit import cleanup
from modules.ticker import share_check

atexit.register(cleanup)

if __name__ == '__main__':
    print(share_check.summary(share_check.run()))
