"""Attach receipt-only periodical review to the existing edition timer.

Leave the current HTML release and rule pin intact. Run the issue reader in
the exact validated environment of the writer, without invoking its service.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check(condition):
    if not condition:
        raise ValueError("changed edition or writer deployment")


def install(auto, expected, launcher, writer_sha, home):
    auto, launcher, home = (Path(p) for p in (auto,launcher,home))
    for path, pin, role in ((auto,expected,"edition-flow"),(launcher,writer_sha,"writer")):
        check(path.is_file() and not path.is_symlink() and sha(path)==pin)
        unit="creeperman-d140-"+role+".service"
        check(str(path.resolve()) in subprocess.check_output(["systemctl","show","-p","ExecStart",unit],text=True))
    check(home.is_dir() and (home/"flow.sqlite").is_file() and not home.is_symlink())
    check(subprocess.check_output(["systemctl","is-active","creeperman-d140-writer.service"],text=True).strip()=="active")
    old=auto.read_bytes()
    note=home/"printed-activation.json"
    previous=None
    if note.exists():
        # Rotate the existing child rather than appending a second timer hook.
        check(note.is_file() and not note.is_symlink())
        previous=note.read_bytes()
        pin=json.loads(previous)
        check(pin["launcher"]==expected and pin["writer"]!=writer_sha)
        old=pin["previous"].encode()
        check(hashlib.sha256(old).hexdigest()==pin["expected"] and auto.read_bytes().startswith(old))
    check(b"directory_edition_flow import main" in old and b"printed_sites" not in old)
    wheel=launcher.parent
    activation,=[x for x in wheel.glob("writer-*/activation.json") if json.loads(
        x.read_bytes()).get("launcher")==writer_sha]
    record=json.loads(activation.read_bytes())
    check(record.get("active") and record["audit"]["hashes"]==record["modules"])
    runtime=activation.parent/"runtime"
    artifact,=activation.parent.glob("*.whl")
    check(sha(artifact)==record["wheel"])
    modules=sum(1 for _ in (runtime/"creeperman").rglob("*.py"))
    init=f'''import sys
from pathlib import Path
sys.path.insert(0,{str(runtime.resolve())!r})
from creeperman.d140.deployment import check_wheel
if check_wheel({str(artifact.resolve())!r},{record["wheel"]!r}) != {modules}:
    raise ValueError("changed periodical package")
from creeperman.d140.printed_sites import run
'''
    reader=init+f'print(run(Path({str(home)!r})),flush=True)\n'
    subprocess.run([sys.executable,"-IB", "-c",init],check=True,timeout=75)
    addition=f'''
if __name__=="__main__" and "--commit" in sys.argv and not any(Path(p).exists() for p in
        ("PAUSE-edition-flow","STOP-directory","PAUSE-directory")):
    import subprocess
    subprocess.run([sys.executable,"-IBu","-c",{reader!r}],check=True,timeout=145)
'''
    body=old+addition.encode()
    compile(body,str(auto),"exec")
    info=json.dumps(dict(previous=old.decode(),expected=hashlib.sha256(old).hexdigest(),
                         writer=writer_sha,wheel=record["wheel"],launcher=hashlib.sha256(body).hexdigest()),
                    sort_keys=True).encode()
    def replace(path,content):
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
            out.write(content)
            out.flush()
            os.fsync(out.fileno())
        os.replace(out.name,path)
    check(sha(auto)==expected and sha(launcher)==writer_sha)
    check(note.read_bytes()==previous if previous is not None else not note.exists())
    replace(note,info)
    try:
        replace(auto,body)
    except BaseException:
        if sha(auto)==expected:
            if previous is not None:
                replace(note,previous)
            else:
                note.unlink()
        raise
    print("edition timer",sha(auto),record["wheel"])


if __name__=="__main__":
    install(**json.load(sys.stdin))
