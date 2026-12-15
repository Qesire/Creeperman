"""Select the exact Beijing-day cohort using immutable first receipts."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib

CST=timezone(timedelta(hours=8))


def day_index(db,pace):
    """Export small batch identifiers, not all the hostnames, for cross-day reconstruction."""
    start,stop=pace['today_start'],pace['generated_at']
    midnight=datetime.fromtimestamp(stop,CST).replace(hour=0,minute=0,second=0,microsecond=0)
    if start!=int(midnight.timestamp()):
        raise ValueError('not Beijing midnight')
    digests=set()
    count=0
    sig=hashlib.sha256()
    for y,h,d in db.execute(
        'SELECT f.y,f.h,f.digest FROM pace_first f JOIN names n ON f.h=n.h '
        'WHERE f.at>=? AND f.at<=? AND f.y BETWEEN 1996 AND 2001 '
        'AND ((n.bmask | n.amask) & (1 << (f.y-1996)))=0 ORDER BY f.y,f.h',(start,stop)):
        digests.add(d)
        count+=1
        sig.update(f'{y} {h}\n'.encode())
    if count!=pace['today']['unreviewed']:
        raise ValueError('different population during read')
    return dict(day=midnight.date().isoformat(),count=count,digests=sorted(digests),signature=sig.hexdigest())


class FirstReceipts:
    """Verify selected ledger rows against the source even when another day has equal weight."""
    def __init__(self,summary):
        self.proof=summary.get('day_index')
        self.digests=set(self.proof['digests']) if self.proof else set()
        self.expected=Decimal(summary['first_seen_today'])
        self.count=0
        self.total=Decimal(0)
        self.digest=hashlib.sha256()
        self.last=None

    def select(self,row):
        if self.proof and row[11].split('/',1)[0] not in self.digests:
            return False
        k=(int(row[0]),row[1])
        if self.last is not None and self.last>=k:
            raise ValueError('unsorted or duplicate receipts')
        self.last=k
        self.count+=1
        self.total+=Decimal(row[2])
        self.digest.update(f'{k[0]} {k[1]}\n'.encode())
        return True

    def verify(self):
        if self.total!=self.expected:
            raise ValueError('day weight mismatch')
        if self.proof and (self.count!=self.proof['count'] or self.digest.hexdigest()!=self.proof['signature']):
            raise ValueError('day keys differ')
        return self.count

