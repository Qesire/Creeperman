"""Native views for the signed global report, acquisition queues and operator controls."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
import time,threading,tkinter as tk
import telemetry as data

INK='#183e38'; MUTE='#526d66'; DARK='#103f39'; MINT='#bbf3d1'; WHITE='#ffffff'
GREEN='#0a755b'; LIGHT='#e1efe9'; AMBER='#99520f'; BG='#f2f5f2'
FONT='Microsoft YaHei UI';NUM='Segoe UI'
TZ=timezone(timedelta(hours=8))

def clock(t,fmt='%H:%M:%S'):
    return datetime.fromtimestamp(t,TZ).strftime(fmt) if t else '—'

def num(x,digits=0):
    return '—' if x is None else f'{D(x):,.{digits}f}'

def percent(x,total):
    return f'{x/total:.1%}' if total and x is not None else '—'

def duration(t):
    return '—' if t is None else f'{t:.1f} 天'

def topic(name):
    family,_,term=name.partition('-')
    family={'yield75':'收益续查','guide74':'指南','refill69':'补充','wide71':'扩展','explore69':'探索','adjacent71':'相邻年份'}.get(family)
    if not family:return name
    term={'guide74-guide':'指南','regional':'地区刊物','directories':'名录','technology':'技术出版物'}.get(term,term)
    return family+'  ·  '+term.removeprefix('refill69-').replace('_',' ')

def cloud_state(fleet,key,now,*,syncing=False,failed=False):
    node=fleet.get('nodes',{}).get(key)
    sampled=fleet.get('at',0)
    if not sampled or not -60 <= now-sampled < data.SAMPLE_AGE:
        if syncing:return '正在同步'
        if failed:return '同步失败'
        return '快照已过期' if sampled else '等待读取'
    if not node or not node[3]:return '未获取'
    if not -60 <= sampled-node[3]:return '时间异常'
    return '近期活跃' if sampled-node[3]<900 else '队列活动较早'

class Dashboard:
    def setup_views(self,enabled):
        self.cloud_enabled=enabled
        self.page=0 if enabled else 2
        self.report=data.cached() if enabled else {}
        self.syncing=False;self.failed=False;self.due=0;self.sync_error=''
        self.hour=None;self.by_keys=False
        def button(x,width,text,command):
            b=tk.Button(self.w,text=text,command=command,font=(FONT,-self.s(13),'bold'),
                bg=BG,fg=MUTE,bd=0,relief='flat',activebackground='#d8eae1',activeforeground=DARK,
                cursor='hand2',highlightthickness=1,takefocus=True)
            b.place(x=self.s(x),y=self.s(18),width=self.s(width),height=self.s(34))
            return b
        self.tabs=[]
        for j,name in enumerate(('采集总览','节点与来源','本机控制')):
            self.tabs.append(button(222+106*j,102,name,lambda i=j:self.switch(i)))
            self.w.bind('<Control-Key-'+str(j+1)+'>',lambda e,i=j:self.switch(i))
        self.sync=button(643,104,'刷新  F5',self.refresh)
        self.unit=button(0,0,'切换为主机年',self.toggle_unit)
        self.unit.place_forget()
        self.c.bind('<Leave>',lambda e:self.inspect_hour(None))
        self.c.bind('<Key-space>',lambda e:self.toggle_unit() if self.page==0 else None)
        self.show_controls()

    def switch(self,j):
        self.preview=None;self.hour=None;self.page=j
        self.show_controls();self.paint()

    def show_controls(self):
        for j,b in enumerate(self.tabs):
            b.configure(bg=LIGHT if j==self.page else BG,fg=GREEN if j==self.page else MUTE,
                        relief='solid' if j==self.page else 'flat',bd=0)
        if self.page==2:
            self.btn.place(x=self.s(663),y=self.s(106),width=self.s(174),height=self.s(46))
            self.reset.place(x=self.s(752),y=self.s(371),width=self.s(90),height=self.s(31))
        else:
            self.btn.place_forget();self.reset.place_forget()
        if self.page==0:self.unit.place(x=self.s(412),y=self.s(371),width=self.s(104),height=self.s(29))
        else:self.unit.place_forget()

    def toggle_unit(self):
        self.by_keys=not self.by_keys
        self.paint()

    def inspect_hour(self,i):
        if self.page==0 and self.hour!=i:
            self.hour=i;self.paint()

    def cloud_tick(self):
        if self.cloud_enabled and not self.syncing and time.monotonic()>=self.due:
            self.syncing=True;self.sync.configure(state='disabled',text='同步中…')
            def read():
                try:self.q.put(('cloud',data.refresh()))
                except Exception as exc:self.q.put(('cloud',data.error_message(exc)))
            threading.Thread(target=read,daemon=True).start()
            self.paint()

    def accept_cloud(self,obj):
        self.syncing=False;self.failed=not isinstance(obj,dict) or not obj
        self.sync_error=obj if isinstance(obj,str) else '云端读取失败'
        if not self.failed:self.report=obj
        self.due=time.monotonic()+(60 if self.failed else data.INTERVAL)
        self.sync.configure(state='normal',text='重试  F5' if self.failed else '刷新  F5')

    def foot(self,through):
        old=through and time.time()-through>data.MAX_AGE
        stamp=clock(through,'%m-%d %H:%M:%S')
        sampled=self.report.get('fleet',{}).get('at')
        if self.syncing:note='正在核对云端快照…'
        elif self.failed:note=self.sync_error+('  ·  保留缓存' if through else '')+'  ·  60 秒后重试'
        elif old:note='快照超过 20 分钟  ·  请检查同步'
        else:note='每 3 分钟刷新  ·  北京时间'+('  ·  节点采样 '+clock(sampled) if self.page==0 else '')
        self.label(33,738,note,12,AMBER if self.failed or old else MUTE)
        self.label(864,738,('全局账本截至  ' if self.page==0 else '节点采样于  ')+stamp,12,MUTE,anchor='e')

    def progress(self,x,y,width,height,frac,color,bg):
        self.rect(x,y,width,height,bg,height/2)
        w=max(0,min(width,float(frac)*width))
        if w>=1:self.rect(x,y,w,height,color,min(w,height)/2)

    def overview(self,states):
        r=self.report.get('report',{}); fleet=self.report.get('fleet',{})
        a=r.get('active',{})
        through=data.stamp(r) if r else None
        def weight(k):return D(a[k]['weight']) if k in a else None
        total=weight('all');day=weight('rolling24h')
        gap=max(D(0),data.TARGET-total) if total is not None else None
        self.rect(32,69,832,157,DARK,18)
        self.label(55,96,'累计采集 EED',15,MINT,True)
        self.label(182,96,'已排除文件名污染   /   未经竞赛核定',12,'#c0dcd2')
        self.label(54,136,num(total,2),38,WHITE,True,family=NUM)
        self.label(535,138,percent(total,data.TARGET),25,MINT,True,'e',NUM)
        self.progress(56,171,478,9,(total or 0)/data.TARGET,MINT,'#38675d')
        self.label(55,201,'门槛  '+num(data.TARGET,6)+' EED',13,'#d1e7e0')
        self.label(535,201,'还差  '+num(gap,2)+' EED' if gap!=0 else '采集权重已达门槛',13,WHITE,True,'e')
        self.line(566,92,566,202,'#3c6d62')
        self.label(594,98,'按近 24 小时速度推算',14,'#d1e7e0')
        eta=duration(gap/day) if day else '暂无估算'
        self.label(593,139,('约 '+eta if day else eta) if gap!=0 else '已达采集目标',26,WHITE,True)
        self.label(594,178,'日目标   300,000 EED',13,'#d1e7e0')
        self.label(840,178,percent(day,data.DAILY),14,MINT,True,'e')
        self.progress(594,199,246,6,(day or 0)/data.DAILY,'#f4c675','#38675d')
        for j,(title,key) in enumerate([('累计主机年','all'),('近 1 小时 EED','hour'),('今日 EED','today'),('近 24 小时 EED','rolling24h')]):
            v=a.get(key,{})
            x=32+211*j
            self.rect(x,240,199,104,WHITE)
            self.label(x+17,263,title,13,MUTE)
            self.label(x+16,294,num(v.get('keys')) if not j else num(weight(key),2),25,INK,True,family=NUM)
            note='全局去重  ·  1996–2001' if not j else num(v.get('keys'))+' 个主机年'
            self.label(x+17,323,note,12,MUTE)
        self.plot(r,fleet,through)
        self.rect(32,625,832,87,WHITE)
        live=states.get(self.info.get('state'),'正在读取')
        for j,key in enumerate(('Windows','AWS','Azure')):
            x=53+j*277
            if j:self.line(x-20,644,x-20,694)
            self.label(x,651,key,16,INK,True,family=NUM)
            if j==0:
                st=live;good=self.info.get('state')=='collecting'
                bottom='近 1 小时完成  '+num(self.perf.get('saved'))+' 份'
            else:
                node=fleet.get('nodes',{}).get(key)
                st=cloud_state(fleet,key,time.time(),syncing=self.syncing,failed=self.failed)
                good=st=='近期活跃'
                bottom='近 1 小时完成  '+num(node[1] if node else None)+' 份'
            self.label(x+232,651,st,12,GREEN if good else AMBER,True,'e')
            self.label(x,683,bottom,13,MUTE)
        self.foot(through)

    def plot(self,r,fleet,through):
        self.rect(32,359,496,252,WHITE)
        self.rect(542,359,322,252,WHITE)
        self.unit.configure(text='切换为 EED' if self.by_keys else '切换为主机年',bg=LIGHT,fg=GREEN)
        unit='主机年' if self.by_keys else 'EED'
        self.label(51,386,'近 24 小时新增  ·  '+unit,15,INK,True)
        self.label(560,386,'年度分布',15,INK,True)
        self.label(842,386,unit,13,MUTE,anchor='e')
        bars=fleet.get('bars')
        if bars:
            values=[b[0] if self.by_keys else b[1]/10000 for b in bars]
            peak=max(1,max(values))
            step=10**max(0,len(str(int(peak)))-2)
            top=max(2,((int(peak)+step-1)//step)*step)
            if top<peak:top+=step
            focus=self.hour
            note='每柱 1 小时   ·   移入查看明细' if focus is None else (
                clock(through-(24-focus)*3600,'%m-%d  %H:%M')+' – '+clock(through-(23-focus)*3600,'%H:%M')
                +'     '+num(values[focus],0 if self.by_keys else 2)+' '+unit)
            self.label(51,419,note,12,GREEN if focus is not None else MUTE,focus is not None)
            for y,v in ((449,top),(506,top/2),(563,0)):
                self.line(99,y,507,y)
                self.label(90,y,f'{v:,.0f}',11,MUTE,anchor='e',family=NUM)
            for j,v in enumerate(values):
                h=114*v/top
                if h>0:self.rect(101+j*17,563-h,12,h,'#c37a1f' if focus==j else GREEN if j>=18 else '#63ab96',min(2,h/2))
            for i in range(5):
                self.label(99+102*i,585,clock(through-(24-6*i)*3600,'%H:%M'),11,MUTE,
                    anchor='w' if i==0 else 'e' if i==4 else 'center',family=NUM)
        else:
            self.label(280,490,'正在同步小时数据…' if self.syncing else '暂无同一快照的小时明细',14,MUTE,anchor='center')
        vals=[]
        for y in range(1996,2002):
            pair=r.get('yearly',{}).get(str(y))
            vals.append(D(pair[0 if self.by_keys else 1]) if pair else None)
        maximum=max([1]+[v for v in vals if v is not None])
        for j,v in enumerate(vals):
            y=426+32*j
            self.label(561,y,str(1996+j),13,INK,True,family=NUM)
            self.progress(609,y-4,139,8,(v or 0)/maximum,'#26866d',LIGHT)
            self.label(842,y,num(v,0 if self.by_keys else 2),13,INK,True,'e',NUM)

    def nodes(self,states):
        f=self.report.get('fleet',{})
        self.rect(32,69,832,206,WHITE)
        self.label(54,95,'节点处理量',16,INK,True)
        self.label(842,95,'近 1 小时  ·  本机按尝试次数，双云按共享队列回执',12,MUTE,anchor='e')
        for x,txt in [(54,'运行节点'),(320,'已完成 / 总数'),(470,'成功率'),(662,'最近活动'),(842,'状态')]:
            self.label(x,132,txt,12,MUTE,anchor='w' if x==54 else 'e')
        for j,k in enumerate(('Windows','AWS','Azure')):
            y=164+j*39;self.line(54,y-19,842,y-19)
            self.label(54,y,k,15,INK,True,family=NUM)
            node=f.get('nodes',{}).get(k)
            if not j:
                ok=self.perf.get('saved');total=self.perf.get('trials')
                at=self.info.get('stream',{}).get('at')
                state=states.get(self.info.get('state'),'正在读取')
            else:
                _,ok,total,at=node or (None,None,None,None)
                state=cloud_state(f,k,time.time(),syncing=self.syncing,failed=self.failed)
            self.label(320,y,num(ok)+' / '+num(total),14,INK,True,'e',NUM)
            self.label(470,y,percent(ok,total),14,INK,True,'e',NUM)
            self.label(662,y,clock(at,'%m-%d  %H:%M:%S'),13,MUTE,anchor='e')
            self.label(842,y,state,13,GREEN if state in ('正在采集','近期活跃') else AMBER,True,'e')
        ingress=f.get('ingress') or [None,None,None]
        for j,(title,val) in enumerate([('双云可领取',num(f.get('available'))+' 份'),('待派发资料',num(f.get('deferred'))+' 份'),
            ('汇总最近耗时',num(ingress[2],1)+' 秒'),('汇总待处理错误',num(ingress[1]))]):
            x=32+211*j;self.rect(x,289,199,82,WHITE)
            self.label(x+17,311,title,13,MUTE)
            self.label(x+16,345,val,21,AMBER if j==3 and ingress[1] else INK,True)
        self.rect(32,385,832,273,WHITE)
        self.label(54,413,'最近来源检索',16,INK,True)
        self.label(842,413,'新增率按目录资料份数计算，EED 以全局去重为准',12,MUTE,anchor='e')
        for x,txt in [(54,'检索方向'),(505,'检索时间'),(622,'返回'),(723,'新增'),(842,'新增率')]:
            self.label(x,448,txt,12,MUTE,anchor='w' if x==54 else 'e')
        for j,(idx,name,at,state,received,added) in enumerate(f.get('searches',[])[:6]):
            y=477+30*j;self.line(54,y-15,842,y-15)
            label=topic(name)
            self.label(54,y,'#'+str(idx),12,MUTE,family=NUM)
            self.label(103,y,label if len(label)<33 else label[:30]+'…',13,INK)
            self.label(505,y,clock(at,'%m-%d  %H:%M'),12,MUTE,anchor='e')
            self.label(622,y,num(received),13,INK,anchor='e')
            self.label(723,y,num(added),13,INK,True,'e')
            self.label(842,y,percent(added,received) if state=='ok' else '检索中' if state=='started' else '未完成',
                       13,GREEN if state=='ok' else AMBER,True,'e')
        if not f.get('searches'):self.label(447,535,'暂无检索回执',14,MUTE,anchor='center')
        errors=self.perf.get('errors') or []
        names={'ReadTimeout':'读取超时','ocr_size_or_checksum':'文本大小或校验异常','date_unclear':'日期不明'}
        text='   ·   '.join(f'{names.get(reason,reason[:16])}  {num(count)}' for reason,count in errors[:3])
        self.label(34,686,'本机近 1 小时未完成原因',13,INK,True)
        self.label(34,709,text or ('无记录' if self.perf else '—'),12,MUTE)
        self.label(862,686,'最近一次本机回执  ·  完整网址 EED',13,INK,True,'e')
        self.label(862,709,num(self.perf.get('last',{}).get('totals',{}).get('literal_weight'),4),14,GREEN,True,'e')
        self.foot(f.get('at'))

