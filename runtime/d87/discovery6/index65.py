"""Optional exact read-only index for trusted, byte-sorted frozen host files."""
from array import array
from bisect import bisect_right, insort
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import ctypes
import heapq
import os
import threading
import time

MiB = 1 << 20
_BLOCK = MiB
_MARGIN = 512 * MiB
_DELAY = .05
_MAX = max(1, (os.cpu_count() or 1) // 2)


def _times():
    if os.name != 'nt':
        return None
    idle, kernel, user = (ctypes.c_uint64() for _ in range(3))
    if ctypes.windll.kernel32.GetSystemTimes(
            ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user)):
        return idle.value, kernel.value + user.value


def _snapshot(handle):
    st = os.fstat(handle.fileno())
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns


class _Block:
    """Seek by sparse boundary, then compare complete lines using bytes.find."""
    def __init__(self, source, start):
        end = min(source.size, start + _BLOCK)
        base = max(0, start - 1)
        stop = min(source.size, end + 641)
        # Independent read cursor. Never seek the collector's handle.
        with open(source.handle.name, 'rb', buffering=0) as f:
            sig = _snapshot(source.handle)
            if sig != _snapshot(f) or sig[2] != source.size:
                raise ValueError('different baseline')
            f.seek(base)
            buf = f.read(stop - base)
            if len(buf) != stop - base or _snapshot(f) != sig:
                raise ValueError('short or changed baseline')

        def boundary(cut):
            if cut == 0:
                return 0
            pos = buf.find(b'\n', cut - base - 1)
            if pos < 0:
                if stop != source.size:
                    raise ValueError('missing line break')
                return len(buf)
            return pos + 1

        left, right = boundary(start), boundary(end)
        data = buf[left:right]
        if not data:
            raise ValueError('empty block')
        if not data.endswith(b'\n'):
            data += b'\n'
        if b'\r' in data:
            data = data.replace(b'\r\n', b'\n')
            if b'\r' in data:
                raise ValueError('unexpected CR')
        self.low = data[:data.index(b'\n')] if start else b''
        self.high = None
        if right + base < source.size:
            e = buf.find(b'\n', right)
            if e < 0 and stop != source.size:
                raise ValueError('short boundary')
            self.high = buf[right:e if e >= 0 else None].rstrip(b'\r')
        # Each boundary is a complete line start. data has a sentinel newline,
        # so search for newline + exact key + newline without prefix/suffix false matches.
        positions = array("I", [0])
        first = [self.low]
        for cut in range(2048,len(data),2048):
            pos=data.index(b'\n',cut)+1
            if pos>=len(data) or pos<=positions[-1]:continue
            first.append(data[pos:data.index(b'\n',pos)])
            positions.append(pos)
        self.first,self.starts=first,positions
        self.data=b'\n'+data
        self.lookups89=0
        self.size=len(self.data)+sum(len(k)+56 for k in first)+1024

    fast=None

    def has(self,key):
        if self.fast is not None:return key in self.fast
        j=bisect_right(self.first,key)-1
        if j<0:return False
        right=self.starts[j+1]+1 if j+1<len(self.starts) else len(self.data)
        return self.data.find(b'\n'+key+b'\n',self.starts[j],right)>=0


class Index:
    def __init__(self, maps, spare):
        self.maps, self.spare = maps, spare
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.thread = None
        self.ranges = {year: [] for year in maps}
        self.queue = [(-y, pos) for y in sorted(maps, reverse=True)
                      for pos in range(0, maps[y].size, _BLOCK)]
        self.total = len(self.queue)
        self.cache = OrderedDict()
        self.room = self.workers = self.building = self.size = 0
        self.hits = self.fallback = self.evicted = self.errors = 0
        self.epoch = 0
        self.cooldown = 0.
        self.to_warm=OrderedDict()
        self.fast_count=self.fast_hits=self.fast_rows=0
        self.promotion=None
        self.warming=False
        self.idle=False
        self.trim_lock=threading.Lock()

    def start(self):
        with self.lock:
            if not self.thread and not self.stop.is_set():
                t = threading.Thread(target=self._run, name='index65', daemon=True)
                t.start()
                self.thread = t
                h=threading.Thread(target=self._promote,name='member65',daemon=True)
                h.start()
                self.promotion=h
        return self

    def status(self):
        with self.lock:
            return dict(bytes=self.size, blocks=len(self.cache), total_blocks=self.total,
                        fast_blocks=self.fast_count,fast_rows=self.fast_rows,fast_hits=self.fast_hits,
                        warming=self.warming,hot_queue=len(self.to_warm),hot_threshold=5120,
                        workers=self.workers, building=self.building, hits=self.hits,
                        fallback=self.fallback, evicted=self.evicted, errors=self.errors,
                        by_year={y:len(v) for y,v in self.ranges.items()}, spare=self.room)

    def contains(self, year, host):
        key = host.encode('ascii')
        try:
            with self.lock:
                ranges = self.ranges[year]
                i = bisect_right(ranges, (key, (0, 0))) - 1
                if i >= 0 and b'\n' not in key and b'\r' not in key:
                    job = ranges[i][1]
                    block = self.cache[job]
                    if block.high is None or key < block.high:
                        result = block.has(key)
                        self.cache.move_to_end(job)
                        self.hits += 1
                        if block.fast is not None:self.fast_hits+=1
                        else:
                            # A compact block must earn its own hash-table construction.
                            # The measured break-even on this host is ~5100 lookups.
                            block.lookups89+=1
                            if block.lookups89==5120:self.to_warm[job]=None
                        return result
        except Exception:
            with self.lock:
                self.errors += 1
        with self.lock:
            self.fallback += 1
        return self.maps[year].lookup(host)[1]

    def _build(self, job, epoch):
        try:
            year, pos = job
            block = _Block(self.maps[-year], pos)
            with self.lock:
                if self.stop.is_set():
                    return
                if epoch != self.epoch:
                    heapq.heappush(self.queue, job)
                    return
                self.cache[job] = block
                insort(self.ranges[-year], (block.low, job))
                self.size += block.size
        except Exception:
            with self.lock:
                self.errors += 1
        finally:
            with self.lock:
                self.building -= 1

    def _promote(self):
        # Only one Python builder is useful for the GIL-bound set construction.
        # The index stays fully queryable while the next block is being converted.
        delay=.05
        while not self.stop.wait(delay):
            delay=.10
            with self.lock:
                if (self.queue or self.building or not self.to_warm or not self.idle or
                    self.room<_MARGIN+256*MiB or time.monotonic()<self.cooldown):
                    continue
                job,_=self.to_warm.popitem(last=False)
                block=self.cache.get(job)
                if block is None or block.fast is not None:continue
                epoch=self.epoch
                self.warming=True
            fast=None
            try:
                if self.spare()>=_MARGIN+256*MiB:
                    # Atomic byte keys and None keep the hash table outside cyclic
                    # GC on CPython. Never mutate the dictionary after publication.
                    # Both operations use native loops. Exact full bytes are
                    # retained only once; remove the compact representation on swap.
                    data=block.data
                    count=data.count(b'\n')-1
                    if count>_BLOCK//3:raise ValueError('unexpected block density')
                    fast=dict.fromkeys(data[1:-1].split(b'\n'))
                    if len(fast)>count:raise ValueError('unexpected line break')
                    size=fast.__sizeof__()+len(data)+40*len(fast)+1024
                    del data
                room=self.spare()
                with self.lock:
                    if self.cache.get(job) is not block:continue
                    if epoch!=self.epoch or self.stop.is_set() or fast is None or room<_MARGIN:
                        self.to_warm[job]=None
                        continue
                    self.size+=size-block.size
                    block.size=size
                    block.fast=fast
                    block.data=block.first=block.starts=None
                    self.fast_count+=1
                    self.fast_rows+=len(fast)
                    delay=.016
            except (MemoryError,ValueError,OSError):
                with self.lock:
                    self.errors+=1
                    self.cooldown=time.monotonic()+5
            finally:
                fast=block=None
                with self.lock:self.warming=False

    def _trim(self, amount):
        with self.trim_lock:
            self._trim_exclusive(amount)

    def _trim_exclusive(self, amount):
        # The fallback keeps up to 128 seek results per year. Clear its LRU first
        # on real pressure. A live node can pin a whole Python allocation arena.
        if amount>0 and self.cache:
            for src in self.maps.values():
                clear=getattr(getattr(src,'chunk',None),'cache_clear',None)
                if clear:clear()
            # A full purge should also drain Python's tuple/float free lists.
            # Run once per large purge, never on each smaller eviction.
        purge=amount>=self.size and self.fast_count>0
        while amount > 0:
            if purge and len(self.cache)==1:
                import gc
                gc.collect(2)
                purge=False
            with self.lock:
                if not self.cache:
                    return
                job, block = self.cache.popitem(last=False)
                self.ranges[-job[0]].remove((block.low, job))
                self.to_warm.pop(job,None)
                if block.fast is not None:
                    self.fast_count-=1
                    self.fast_rows-=len(block.fast)
                self.size -= block.size
                amount -= block.size
                self.evicted += 1
                heapq.heappush(self.queue, job)
            del block

    def release_for(self,amount):
        if amount<=0:return False
        with self.lock:
            if not self.cache:return False
            self.epoch+=1
            self.cooldown=time.monotonic()+2
        self._trim(amount)
        return True

    def _run(self):
        previous, cpu = None, 1
        with ThreadPoolExecutor(max_workers=_MAX, thread_name_prefix='lookup65') as pool:
            while not self.stop.is_set():
                try:
                    room = int(self.spare())
                    now = _times()
                    if previous and now and now[1] > previous[1]:
                        idle = (now[0] - previous[0]) / (now[1] - previous[1])
                        cpu = 0 if idle < .06 else min(cpu+1,max(1,int(idle*_MAX)))
                    previous = now
                except Exception:
                    room = -1
                    with self.lock:
                        self.errors += 1
                with self.lock:
                    self.room = room
                    self.idle=cpu>0
                    self.workers = 0
                    if room < _MARGIN:
                        self.epoch += 1
                        self.cooldown = time.monotonic() + 2
                    elif room > _MARGIN + 256*MiB and time.monotonic() >= self.cooldown:
                        cap = max(1, int((room - _MARGIN)//(96*MiB)))
                        self.workers = min(cap, cpu, _MAX, self.building + len(self.queue))
                        while self.building < self.workers and self.queue:
                            job = heapq.heappop(self.queue)
                            self.building += 1
                            pool.submit(self._build, job, self.epoch)
                if room < _MARGIN:
                    self._trim(_MARGIN + 128*MiB - room)
                self.stop.wait(_DELAY)

    def close(self):
        self.stop.set()
        with self.lock:
            t = self.thread
        if t:
            t.join()
        if self.promotion:self.promotion.join()
        with self.lock:
            self.workers = self.size = 0
            self.cache.clear()
            self.to_warm.clear()
            self.fast_count=self.fast_rows=0
            for rows in self.ranges.values():
                rows.clear()
