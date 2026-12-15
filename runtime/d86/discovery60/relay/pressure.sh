set -eu
test "$(id -un)" = azureuser
cd /home/azureuser/Creeperman/work/azure-edge
ionice -c3 nice -n 18 venv/bin/python -IB - <<'PY'
import json,shutil,subprocess,time
from pathlib import Path
props=subprocess.check_output(['systemctl','show','creeperman-recall.service','-p','ActiveState,Result,MemoryCurrent,MemoryMax,MemoryPeak,ExecMainExitTimestamp'],text=True)
s=dict(x.split('=',1) for x in props.splitlines())
stamp=json.loads(Path('recall/ingress.json').read_bytes())
mem=next(int(x.split()[1]) for x in Path('/proc/meminfo').read_text().splitlines() if x.startswith('MemAvailable:'))
print('RELAY60',json.dumps(dict(at=int(time.time()),mem_mib=mem//1024,disk_mib=shutil.disk_usage('.').free//2**20,errors=stamp['pending_errors'],payloads=stamp['payloads'],mode=stamp['mode'],**s)))
PY
