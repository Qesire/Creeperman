def next_search87(past,urgent):
    if not past:return 0
    import statistics
    at,state,elapsed=past[0]
    latency=[min(60,max(.1,float(t))) for _,s,t in past if s=='ok' and t]
    base=statistics.median(latency) if latency else 1.
    streak=0
    for _,s,_ in past:
        if (s=='ok')!=(state=='ok'):break
        streak+=1
    if state!='ok':
        # Errors on the catalogue endpoint apply to the entire endpoint.
        return at+(elapsed or 0)+min(3600,max(30,base*4)*2**min(streak,7))
    slow=len(latency)>=5 and min(latency[:2])>2*statistics.median(latency[2:])
    if slow:return at+(elapsed or 0)+max(latency[:2])*4
    # Re-evaluate from the demand heartbeat on every timer tick.
    return at+(elapsed or 0)+base*(1 if urgent else 4)/(1+streak)
