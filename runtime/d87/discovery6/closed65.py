"""An incremental view of the append-only source ledger owned by this collector."""
class LedgerIds:
    def __init__(self,db):
        self.db=db
        self.loaded=False
        self.names=set()
        self.high=0
    def snapshot(self):
        db=self.db
        version=db.execute('pragma data_version').fetchone()[0]
        last=db.execute('select rowid,id from issues order by rowid desc limit 1').fetchone()
        high=last[0] if last else 0
        if self.loaded and self.version==version and high>=self.high:
            if high==self.high and last==self.last:return self.names
            if high>self.high:
                fresh={k for k, in db.execute('select id from issues where rowid>? and rowid<=?',(self.high,high))}
                if len(fresh)==high-self.high and fresh.isdisjoint(self.names):
                    self.names.update(fresh)
                    self.last,self.high=last,high
                    return self.names
        self.names={k for k, in db.execute('select id from issues')}
        self.version,self.last,self.high,self.loaded=version,last,high,True
        return self.names
