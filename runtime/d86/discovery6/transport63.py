"""Feedback on *finished* transfers, separate from RAM and IA permit clocks.
One writer (the ledger thread). Control locks observations and exposes capacity.
"""
from collections import deque

STOP=frozenset(('HTTP 401','HTTP 403','HTTP 429','HTTP 503'))
class Transport:
    def __init__(self):
        self.limit=3
        self.completed=0
        self.recent=[]
        self.health=deque(maxlen=8)
        self.good=self.bad=0
        self.cuts=self.probes=0
        self.stopped_by=''
        self.change='startup'

    def observe(self,failure):
        if self.limit==0:return
        if failure in STOP:
            self.stopped_by=failure
            self.limit=0
            self.change='provider_stop'
            return
        self.completed+=1
        loss=bool(failure)
        self.health.append(loss)
        self.recent=(self.recent+[loss])[-10:]
        if loss:
            self.good=0
            self.bad+=1
            # Consecutive losses or sustained pressure go straight to the
            # original minimum. No credit from an earlier clean window.
            if self.bad>=3 or sum(self.health)>=4:
                new=2
                self.change='burst'
            elif sum(self.recent[-5:])>=2:
                new=max(2,self.limit-max(1,self.limit//4))
                self.change='backoff'
            elif self.limit>8:
                # Extra ordinary slots require healthy traffic. One loss
                # disarms them but still counts toward a possible second loss.
                self.limit=8
                self.change='withdraw'
                self.cuts+=1
                return
            else:return
            self.cuts+=int(new<self.limit)
            self.limit=new
            self.recent.clear()
            return
        self.bad=0
        if self.limit>=10:return
        self.good+=1
        # Probe one more lane only after five consecutive good transfers
        # and at most one loss in the last eight. The clock gate in Control
        # additionally limits actual expansion to one slot every four seconds.
        if self.good>=(8 if self.limit>=8 else 5) and sum(self.health)<=(0 if self.limit>=8 else 1):
            self.limit+=1
            self.probes+=1
            self.good=0
            self.change='probe'
            self.recent.clear()

    def feedback(self):
        return dict(version=63,transport_cuts=self.cuts,transport_probes=self.probes,
                    last_change=self.change,losses8=sum(self.health),stopped_by=self.stopped_by)
