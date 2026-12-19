"""Creeperman native local console. Read-only until the operator presses the action button."""
import os,sys,ctypes,time,threading,queue,subprocess,traceback
from ctypes import wintypes
from pathlib import Path
import tkinter as tk
from tkinter import messagebox
import controller as api
from dashboard import Dashboard

def transfer_note(pol,info):
    raw=pol.get('ram_raw',pol.get('ram_limit',0))
    cap=pol.get('transport_limit',0)
    wait=pol.get('waiting',0)
    hold=pol.get('provider_wait_s',0)
    if pol.get('stopped_by'):why='来源暂停'
    elif hold>0:why=f'退避 {hold:.1f}s'
    elif pol.get('memory_paused') or raw<cap:why='内存保护'
    elif pol.get('memory_recovery'):why='内存恢复'
    elif wait>2:why='等待放行'
    elif cap>=raw:why='预算已满'
    else:why='传输调节'
    return (f"内存预算 {raw}   窗口 {cap}   在传 {pol.get('live',0)}   排队 {wait}"
            f"   索引 {info.get('bytes',0)/1024**3:.1f} GiB  ·  {why}")

NAME='Creeperman  ·  采集仪表盘'
BG='#f2f5f2';DARK='#103f39';INK='#183e38';MUTE='#617873';MINT='#bbf3d1';WHITE='#ffffff'
FONT='Microsoft YaHei UI'
STATES={'offline':'已停止','collecting':'正在采集','draining':'正在收尾','starting':'启动核对中',
        'waiting_for_memory':'等待内存恢复','waiting_for_audited_ledger':'等待账本核对','stabilizing':'检测内存中',
        'error':'采集异常','finished_or_provider_stop':'任务已结束或来源暂停','external_stop':'外部暂停'}
def n(v):return '—' if v is None else f'{v:,}'
def stamp(t,fmt='%H:%M:%S'):return time.strftime(fmt,time.localtime(t))if t else '—'
def memory109(m,g,c,now):
    """A matching number alone is insufficient after a rapid A-B-A edit."""
    rev=m.get('revision')
    if not m.get('valid'):return '设置无效，请重新调整'
    if not g:return '已保存，启动后应用'
    if not 0<=now-g.get('at',0)<=6:return '守护进程回报已过期'
    if not rev or g.get('revision109')!=rev or not g.get('budget_valid') or g.get('requested_gib')!=m['value']:
        return '已保存，等待守护进程确认'
    if not g.get('child'):
        return '守护已应用 · 等待可用内存' if g.get('state')=='waiting_for_memory' else '守护已应用 · 采集器待启动'
    p=c.get('policy61',{})
    if not c or not 0<=now-c.get('at',0)<=6:return '守护已应用 · 等待采集器回报'
    if p.get('revision109')!=rev or not p.get('budget_valid') or p.get('reserve_gib')!=m['value']:
        return '守护已应用 · 等待采集器确认'
    if p.get('memory_paused') or not c.get('capacity'):return '已应用 · 暂停新任务'
    if g.get('reserve_gib',0)>m['value']:return f"系统保护优先 · 下限 {g['reserve_gib']:g} GiB"
    if p.get('ram_raw',0)<p.get('transport_limit',0):return '已应用 · 内存限流'
    return '已应用'

class App(Dashboard):
    def __init__(self,w,dashboard=False):
        self.w=w;w.title(NAME);w.configure(bg=BG);w.resizable(False,False)
        self.scale=min(w.winfo_fpixels('1i')/96,(w.winfo_screenwidth()-40)/896,(w.winfo_screenheight()-100)/766)
        self.c=tk.Canvas(w,width=self.s(896),height=self.s(766),bg=BG,highlightthickness=0)
        self.c.pack()
        icon=api.P/'leaf.ico'
        if icon.exists():w.iconbitmap(str(icon))
        self.q=queue.SimpleQueue();self.reading=False;self.action=None;self.info={};self.perf={}
        self.next=self.graph=0;self.msg='';self.until=0
        self.btn=tk.Button(w,command=self.click,font=(FONT,-self.s(15),'bold'),bd=0,relief='flat',overrelief='flat',highlightthickness=0,activebackground='#94dbba',activeforeground=DARK,cursor='hand2')
        self.btn.place(x=self.s(663),y=self.s(106),width=self.s(174),height=self.s(46))
        self.log=tk.Button(w,text='查看日志  ↗',font=(FONT,-self.s(13)),bg=BG,fg=INK,activebackground='#dcebe3',bd=0,relief='flat',cursor='hand2',command=self.logs)
        self.log.place(x=self.s(761),y=self.s(19),width=self.s(103),height=self.s(32))
        self.preview=None
        self.setting=None;self.generation109=0
        self.reset=tk.Button(w,text='恢复默认',command=lambda:self.save_memory(3),font=(FONT,-self.s(13),'bold'),
                             fg='#126554',bg='#e3f4e9',activebackground='#c9ecd9',bd=0,relief='flat',cursor='hand2')
        self.reset.place(x=self.s(752),y=self.s(371),width=self.s(90),height=self.s(31))
        self.c.configure(takefocus=True)
        self.c.bind('<Button-1>',self.press)
        self.c.bind('<B1-Motion>',self.drag)
        self.c.bind('<ButtonRelease-1>',self.release)
        self.c.bind('<Motion>',self.hover)
        self.c.bind('<Escape>',self.cancel_drag)
        self.c.bind('<Left>',lambda e:self.nudge(-1))
        self.c.bind('<Right>',lambda e:self.nudge(1))
        self.c.bind('<FocusIn>',lambda e:self.paint())
        self.c.bind('<FocusOut>',self.cancel_drag)
        self.setup_views(dashboard)
        w.bind('<F5>',self.refresh);self.paint();self.poll()
    def s(self,v):return round(v*self.scale)
    def rect(self,x,y,w,h,color,r=12):
        a,b,c,d=[self.s(k)for k in (x,y,x+w,y+h)];r=self.s(r)
        self.c.create_polygon(a+r,b,c-r,b,c,b,c,b+r,c,d-r,c,d,c-r,d,a+r,d,a,d,a,d-r,a,b+r,a,b,fill=color,smooth=True,splinesteps=28)
    def label(self,x,y,text,size=14,color=INK,bold=False,anchor='w',family=FONT):
        self.c.create_text(self.s(x),self.s(y),text=text,anchor=anchor,fill=color,font=(family,-self.s(size),'bold' if bold else 'normal'))
    def line(self,x,y,x1,y1,fill='#e4eee9'):
        self.c.create_line(*map(self.s,(x,y,x1,y1)),fill=fill,width=max(1,self.s(1)))
    def over_track(self,e):
        return self.page==2 and self.s(42)<=e.x<=self.s(855) and self.s(405)<=e.y<=self.s(444)
    def hover(self,e):
        if self.page==0:
            i=int((e.x/self.scale-99)//17)
            self.inspect_hour(i if 0<=i<24 and self.s(439)<=e.y<=self.s(569) else None)
        self.c.configure(cursor='hand2' if self.over_track(e) else '')
    def press(self,e):
        if self.page==0:
            self.c.focus_set();self.hover(e);return
        if not self.over_track(e) or not self.info.get('memory') or self.setting is not None:return
        self.c.focus_set()
        self.preview=3
        self.drag(e)
    def drag(self,e):
        mem=self.info.get('memory')
        if self.preview is None or not mem:return
        pct=max(0,min(1,(e.x-self.s(60))/(self.s(836)-self.s(60))))
        self.preview=3+round(pct*(mem['maximum']-3))
        self.paint()
    def release(self,e):
        if self.preview is None:return
        self.drag(e)
        v=self.preview
        self.preview=None
        self.save_memory(v)
    def cancel_drag(self,e):
        self.preview=None
        self.paint()
    def nudge(self,delta):
        if self.page==0:
            self.inspect_hour(min(23,max(0,self.hour+delta)) if self.hour is not None else 23 if delta<0 else 0)
            return
        if self.page!=2:return
        mem=self.info.get('memory')
        if mem and self.preview is None and self.setting is None:
            self.save_memory(min(mem['maximum'],max(3,mem['value']+delta)))
    def save_memory(self,v):
        if self.setting is not None or not self.info.get('memory'):return
        self.setting=v;self.generation109+=1
        self.paint()
        def persist():
            try:
                msg=api.set_reserve(v)
                memory=api.budget62.describe(api.S)
                if not memory['valid'] or memory['value']!=v:raise ValueError('预留值已变化，请刷新')
                self.q.put(('setting',(memory,msg)))
            except Exception as e:self.q.put(('settingerror',str(e)))
        threading.Thread(target=persist,daemon=True).start()
    def memory_panel(self,m,g,c):
        self.rect(32,359,832,132,WHITE)
        self.label(54,386,'给其他程序预留',16,INK,True)
        self.reset.configure(state='normal' if m and self.setting is None else 'disabled')
        if not m:
            self.label(54,439,'正在获取内存数据…',14,MUTE)
            return
        gib=api.budget62.GiB
        high=m['maximum']
        value=self.preview if self.preview is not None else self.setting if self.setting is not None else m['value']
        value=min(value,high)
        self.label(191,386,f'{value} GiB',21,'#117359',True,family='Segoe UI')
        active=0<=time.time()-g.get('at',0)<=6
        pol=c.get('policy61',{}) if 0<=time.time()-c.get('at',0)<=6 else {}
        floor=max(value,g.get('reserve_gib',0) if active and not self.preview and self.setting is None else 0)
        commit=g.get('reserve_commit_gib',3) if active else 3
        margin=min(m['free']/gib-floor,m['headroom']/gib-commit)
        if self.preview is not None:note='松开应用 · 预计余量'
        elif self.setting is not None:note='正在保存'
        else:note=memory109(m,g,c,time.time())
        gap=m['free']/gib-floor
        if self.preview is not None:note='松开应用'
        self.label(731,387,f'{note}    物理 {gap:+.2f}    提交 {m["headroom"]/gib-commit:+.2f} GiB',13,MUTE if margin>=0 else '#99601a',anchor='e')
        self.rect(60,421,776,7,'#e1ece6',4)
        x=60+776*(value-3)/max(1,high-3)
        if x>60:self.rect(60,421,x-60,7,'#249472',4)
        for n in range(3,high+1):
            xx=60+776*(n-3)/max(1,high-3)
            self.line(xx,430,xx,434,'#d6e3dc')
        if self.c.focus_get()==self.c:self.rect(x-15,409.5,30,30,'#c5edda',15)
        self.rect(x-10,414.5,20,20,'#11785b',10)
        self.rect(x-4,420.5,8,8,WHITE,4)
        self.label(54,463,'3 GiB  ·  优先采集',13,MUTE)
        detail='向右增加预留，优先释放查重索引'
        if active and g.get('revision109')==m.get('revision') and 'low_margin_gib' in g:
            rss=pol.get('working_mib')
            usage=f"采集占用 {rss/1024:.2f} GiB" if rss is not None else '等待采集采样'
            detail=f"{usage}    近 {g['span_s']} 秒最低余量 {g['low_margin_gib']:+.2f} GiB"
        self.label(448,463,detail,13,MUTE,anchor='center')
        self.label(841,463,f'优先其他程序  ·  {high} GiB',13,MUTE,anchor='e')
    def paint(self):
        self.c.delete('all')
        h=self.info;p=self.perf;g=h.get('guard',{});c=h.get('capacity',{});a=h.get('stream',{})
        state=h.get('state');running=h.get('running')
        self.rect(32,18,34,34,DARK,10)
        for i,t in enumerate((9,15,22)):self.rect(40+i*7,46-t,4,t,MINT,2)
        self.label(77,33,'Creeperman',21,INK,True,family='Segoe UI')
        self.line(205,24,205,46,'#ccdad5')
        self.line(234+self.page*106,54,312+self.page*106,54,'#158064')
        if self.page==0:return self.overview(STATES)
        if self.page==1:return self.nodes(STATES)
        self.label(632,35,stamp(h.get('at')),12,MUTE,anchor='e')
        self.rect(32,69,832,135,DARK,19)
        self.rect(60,98,12,12,MINT if state=='collecting' else '#f1c97b' if state and state!='offline' else '#bad0cb',6)
        self.label(84,104,STATES.get(state,'正在读取状态'),24,WHITE,True)
        live=h.get('child_priority') or h.get('priority')
        priority='空闲优先级' if live==64 else '优先级待核对' if running else '启动后以空闲优先级运行'
        tip=priority+'    /    内存自适应'
        if g.get('pid'):tip+='    /    PID  '+str(c.get('worker')or g['pid'])
        self.label(60,144,tip,14,'#d5eae3')
        detail='关闭窗口后采集继续运行' if running else '启动后可关闭窗口，采集将在后台运行'
        if h.get('blocked'):detail='已保留外部暂停标记，请查看日志'
        stopping=state=='draining' and h.get('stop_requested')
        if state=='draining':
            detail='等待在途任务完成写入，期间可以关闭窗口' if stopping else '正在释放内存，条件恢复后将自动继续'
        if state in ('error','finished_or_provider_stop'):detail='请先检查日志与来源状态'
        if self.msg and time.time()<self.until:detail=self.msg
        self.label(60,174,detail,13,'#bad4cd')
        disabled=not h or bool(self.action) or stopping or (h.get('blocked')and not running)
        action='请稍候…' if self.action else '正在收尾' if stopping else '停止采集' if running else '启动 Worker'
        self.btn.configure(text=action,fg=DARK,bg=('#dfece6' if running else MINT) if not disabled else '#36645d',disabledforeground='#dcebe4',
                           state='disabled' if disabled else 'normal',cursor='arrow' if disabled else 'hand2')
        self.label(750,173,'仅控制这台 Windows 主机',12,'#bad4cd',anchor='center')
        mem=h.get('memory',{})
        gib=api.budget62.GiB
        cards=[('近 1 小时完成',n(p.get('saved')),'份',f"尝试 {n(p.get('trials'))} 次"),
               ('本机累计归档',n(a.get('issues')),'份','最近写入  '+stamp(a.get('at'))),
               ('可用物理内存',f"{mem['free']/gib:.2f}" if mem else '—','GiB',
                f"共 {mem['total']/gib:.1f}  ·  提交余量 {mem['headroom']/gib:.1f} GiB" if mem else '等待读取内存')]
        for j,(title,v,unit,sub)in enumerate(cards):
            x=32+j*282;self.rect(x,220,268,123,WHITE)
            self.label(x+22,247,title,14,MUTE)
            self.label(x+22,282,v,32,INK,True,family='Segoe UI')
            self.label(x+245,288,unit,14,MUTE,anchor='e')
            self.label(x+22,324 if j==2 else 320,sub,13,MUTE)
        if mem:
            self.rect(618,302,223,6,'#dfe9e4',3)
            level=self.preview if self.preview is not None else max(mem['value'],g.get('reserve_gib',0) if 0<=time.time()-g.get('at',0)<=6 else 0)
            self.rect(618,302,max(5,223*mem['free']/mem['total']),6,
                      '#20936e' if mem['free']>=level*gib and mem['headroom']>=g.get('reserve_commit_gib',3)*gib else '#d28a34',3)
            mark=618+min(223,223*level*gib/mem['total'])
            self.line(mark,299,mark,311,INK)
            self.label(841,247,f"{mem['free']/mem['total']:.0%} 可用",12,MUTE,anchor='e')
        self.memory_panel(mem,g,c)
        last_top_item=self.c.find_all()[-1]
        self.rect(32,359,523,205,WHITE);self.rect(569,359,295,205,WHITE)
        self.label(54,387,'完成量趋势',16,INK,True);self.label(531,387,'最近 60 分钟   ·   每栏 2 分钟',12,MUTE,anchor='e')
        dots=p.get('dots',[0]*30);peak=max(max(dots),1)
        for y,t in ((421,peak),(512,0)):
            self.label(79,y,str(t),11,MUTE,anchor='e');self.line(90,y,532,y)
        self.line(90,467,532,467,'#f1f5f3')
        for j,v in enumerate(dots):
            ht=round(91*v/peak)
            self.rect(92+14.75*j,512-max(ht,2),10,max(ht,2),'#dfeae5' if not v else '#138669' if j>=25 else '#6ab99c',2)
        self.label(91,538,'60 分钟前',12,MUTE);self.label(309,538,'30 分钟前',12,MUTE,anchor='center');self.label(531,538,'现在',12,MUTE,anchor='e')
        self.label(590,387,'调度与同步',16,INK,True)
        last=p.get('last',{});v=last.get('verified')
        rows=[('在途任务 / 当前上限',f"{c['policy61'].get('pending',0)} / {c['capacity']}" if c and c.get('policy61') else '—'),('本轮尝试',n(c.get('attempts'))+' 次'),
              ('云端已核对至',n(v)+' 份'),('未核对',n(max(0,a.get('issues',v)-v) if v else None)+' 份')]
        for i,(k,r)in enumerate(rows):
            y=424+i*36;self.label(590,y,k,13,MUTE);self.label(841,y,r,14,INK,True,'e')
            if i<3:self.line(590,y+18,841,y+18)
        detail=transfer_note(c['policy61'],c.get('index65',{})) if c.get('policy61') and 0<=time.time()-c.get('at',0)<=6 else '本机内存每秒刷新 · 余量取物理和提交空间扣除各自下限后的较小值'
        self.label(34,589,detail,12,MUTE)
        self.label(861,589,'最近云端核对  '+stamp(last.get('at'),'%m-%d  %H:%M:%S'),12,MUTE,anchor='e')
        for item in self.c.find_all():
            if item>last_top_item:self.c.move(item,0,self.s(148))
    def refresh(self,event=None):
        self.next=self.graph=0
        if not self.syncing:self.due=0
    def load(self,graph,generation=0):
        try:self.q.put(('data',(generation,api.snapshot(),api.performance()if graph else None)))
        except Exception as e:self.q.put(('readerror',str(e)))
    def run(self,cmd):
        try:self.q.put(('message',cmd()))
        except Exception as e:self.q.put(('error',str(e)))
    def click(self):
        if self.action or not self.info:return
        if self.info['running']:
            if not messagebox.askokcancel('停止本机采集','当前批次写入后停止本机 Worker。云端将继续运行。',parent=self.w):return
            self.action=api.stop
        else:self.action=api.start
        self.paint();threading.Thread(target=self.run,args=(self.action,),daemon=True).start()
    def poll(self):
        while not self.q.empty():
            kind,value=self.q.get()
            if kind=='cloud':
                self.accept_cloud(value)
            elif kind=='data':
                self.reading=False
                generation,data,p=value
                if generation==self.generation109 and self.setting is None:self.info=data
                else:self.next=0
                if p:self.perf=p
            elif kind in ('setting','settingerror'):
                self.setting=None;self.next=0;self.generation109+=1
                if kind=='settingerror':messagebox.showerror('预留内存未保存',value,parent=self.w)
                else:
                    value,self.msg=value;self.until=time.time()+6
                    self.info['memory']=value
            elif kind=='readerror':
                self.reading=False;self.info={};self.msg='暂时无法读取本机状态，请按 F5 重试';self.until=time.time()+8
            else:
                self.action=None;self.refresh()
                if kind=='error':messagebox.showerror('操作未完成',value,parent=self.w)
                else:self.msg=value;self.until=time.time()+7
            self.paint()
        now=time.time()
        self.cloud_tick()
        if not self.reading and not self.action and now>=self.next:
            self.reading=True;self.next=now+(1 if self.page==2 else 4);graph=now>=self.graph
            if graph:self.graph=now+12
            threading.Thread(target=self.load,args=(graph,self.generation109),daemon=True).start()
        self.w.after(220,self.poll)
    def logs(self):
        win=tk.Toplevel(self.w);win.title('本机运行日志');win.configure(bg=BG)
        box=tk.Text(win,width=90,height=25,font=('Consolas',-self.s(13)),bg=WHITE,fg=INK,bd=0,padx=15,pady=12,wrap='word')
        def show(name):
            box.configure(state='normal');box.delete('1.0','end')
            data=api.tail(api.S/name,48000)[-160:]
            box.insert('end','\n'.join(v.decode('utf-8','replace')[:450]for v in data) or '暂无记录')
            box.see('end');box.configure(state='disabled')
        tabs=tk.Frame(win,bg=BG);tabs.pack(fill='x')
        for title,name in [('采集','worker-v14.log'),('启动','portal-guard.log'),('同步','relay61.log')]:
            tk.Button(tabs,text=title,command=lambda f=name:show(f),bd=0,bg=BG,fg=INK,width=10,font=(FONT,-self.s(14))).pack(side='left',pady=6)
        box.pack(expand=True,fill='both');show('worker-v14.log')
def main():
    k=api.K;u=ctypes.windll.user32
    try:u.SetProcessDpiAwarenessContext(ctypes.c_void_p(-4))
    except AttributeError:u.SetProcessDPIAware()
    k.CreateMutexW.restype=wintypes.HANDLE
    lock=k.CreateMutexW(None,0,'Local\\CreepermanPortal61')
    if ctypes.get_last_error()==183:
        u.FindWindowW.restype=wintypes.HWND
        window=u.FindWindowW(None,NAME)
        if window:
            u.ShowWindow(wintypes.HWND(window),9);u.SetForegroundWindow(wintypes.HWND(window))
        return
    w=tk.Tk();app=App(w,dashboard=True);w.mainloop()
if __name__=='__main__':
    try:main()
    except Exception:
        (api.P/'portal-error.log').write_text(traceback.format_exc(),encoding='utf8')
        ctypes.windll.user32.MessageBoxW(None,'无法打开门户，请查看 portal-error.log。',NAME,16)
