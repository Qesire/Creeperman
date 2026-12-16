class Pacing87:
    """One independent feedback loop per request class, plus shared provider backoff."""
    def __init__(self):
        self.latency=None
        self.streak=0
        self.errors=0
        self.slow=0
        self.penalty=0.
    def observe(self,elapsed,ok,code):
        elapsed=max(.001,elapsed)
        base=self.latency or elapsed
        overloaded=code in (0,408,425,429) or code>=500 or (not ok and 200<=code<400)
        if not ok and overloaded:
            self.streak=self.slow=0
            self.errors+=1
            self.penalty=min(60.,max(.5,base,elapsed)*2**min(self.errors-1,5))
            return self.penalty,True
        if not ok:
            return self.penalty,False
        self.slow=self.slow+1 if elapsed>base*1.7 else 0
        self.latency=base*.85+elapsed*.15
        if self.slow>=2:
            self.streak=0
            self.penalty=min(45.,max(elapsed,2*self.penalty))
            return self.penalty,True
        self.streak+=1
        if self.streak>=2:self.errors=max(0,self.errors-1)
        # Never impose a provider-independent lower bound on idle time.
        self.penalty=max(self.penalty*.5, self.latency*.18/(1+self.streak)**2)
        return self.penalty,False
