"""Roll a pinned role forward in place. No parallel service or ledger owner."""
from pathlib import Path
import base64, csv, io, re, zipfile
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time


def verify(condition, why):
    if not condition:
        raise ValueError(why)


def sha(content):
    return hashlib.sha256(content).hexdigest()


def replace(path, content):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as fd:
        fd.write(content)
        fd.flush()
        os.fsync(fd.fileno())
    os.replace(fd.name,path)


def unit(action, role):
    return subprocess.check_output(["sudo","-n","systemctl",action,f"creeperman-d140-{role}.service"],
                                   timeout=72,text=True).strip()


def periodical_reader(installed, source):
    # Use only the tested reader function, never replace other role-specific
    # parser logic or change a producer or its advertised version.
    verify(sha(installed)=="c5cc79fe5720bdba2ab6e0dcc387c180315f691b6437b1b0e75de09f6c364fdb",
           "unknown settlement package")
    def split(text):
        prefix, fn = text.split("def edition_v3(task):")
        fn, rest = fn.split("def compatible(task):")
        return prefix, fn, rest
    before, _, after = split(installed.decode())
    return before+"def edition_v3(task):"+split(source)[1]+"def compatible(task):"+after


PROOF_MODULES = {"discovery_policy", "source_review", "source_settlement"}


PROOF_BUILDS = (PROOF_MODULES, PROOF_MODULES | {"d140/edition_awards"})


def proof_deployment(files, audit):
    """Only permit the three-module migration after an isolated historical projection."""
    verify(set(files) in PROOF_BUILDS and audit and
           audit["schema"] == "d141.offline-evidence-precheck.v1" and
           audit["duplicate_publish"] is False and audit["new_income"] == 0 and
           audit["membership"] > 0 and audit["controller_revision"] >= audit["audit_revision"] and
           audit["still_held"] + audit["no_longer_held"] == audit["quarantine_keys"] and
           audit["simulated_revision"] == audit["controller_revision"] + int(audit["simulated_replacements"] > 0)
           and re.fullmatch("[0-9a-f]{64}", audit["first_credit_sha256"]),
           "missing evidence projection")
    pins = {k:sha(v.encode()) for k,v in files.items()}
    verify(all(audit["modules"][k] == v for k,v in pins.items()), "different projection build")
    return dict(audit, hashes=pins, checked=audit["membership"], entries=audit["membership"])


def activate(launcher, expected, files, *, audit=None):
    if set(files)=={"annual_fair","annual_service"}:
        role="annual"
    elif set(files) in ({"annual_queue","corroboration"},{"annual_fair"},
                         {"annual_fair","annual_queue","corroboration"}):
        role="annualplan"
    elif set(files) in PROOF_BUILDS:
        role="writer"
        audit=proof_deployment(files,audit)
    elif set(files) in ({"d140/native"}, {"source_review","source_directory_rules","d140/printed_sites",
                      "d140/directory_pattern","d140/publisher_directories","d140/edition_awards"}):
        role="writer"
        verify(audit and audit["checked"] > 0 and audit["entries"] > 0
               and audit["hashes"]=={k:sha(v.encode()) for k,v in files.items()}, "missing packet replay")
    else:
        raise ValueError("unexpected service modules")
    def control(action):
        return unit(action,role)
    launcher=Path(launcher)
    base=launcher.read_bytes()
    verify(sha(base)==expected and not launcher.is_symlink(), "launcher changed")
    verify(str(launcher.resolve()) in subprocess.check_output(
        ["systemctl","show","-p","ExecStart",f"creeperman-d140-{role}.service"],text=True), "wrong role")
    hashes={k:sha(v.encode()) for k,v in files.items()}
    tag=sha(json.dumps(hashes,sort_keys=True).encode())
    folder=launcher.parent/(role+"-"+tag[:16])
    folder.mkdir(mode=0o700,exist_ok=True)
    verify(folder.resolve().parent==launcher.resolve().parent and not folder.is_symlink(),"invalid path")
    original, pin, count = re.search(rb"if check_wheel\('([^']+)','([0-9a-f]{64})'\)!=(\d+)",base).groups()
    wheel = Path(original.decode())
    verify(sha(wheel.read_bytes()) == pin.decode() and not wheel.is_symlink(),"base wheel changed")
    with zipfile.ZipFile(wheel) as z:
        members={k:z.read(k) for k in z.namelist() if not k.endswith("/")}
    if set(files) in PROOF_BUILDS:
        for key in ("competition_export","d140.directory_pattern"):
            verify(sha(members["creeperman/"+key.replace(".","/")+".py"])==audit["modules"][key],
                   "wrong projection runtime")
    for module, source in files.items():
        key=("creeperman/" if role=="writer" else "creeperman/d140/")+module+".py"
        verify(key in members or module in {"d140/directory_pattern","d140/printed_sites"}, "unexpected addition")
        members[key]=source.encode()
    index, = [k for k in members if k.endswith(".dist-info/RECORD")]
    rows = io.StringIO()
    writer = csv.writer(rows)
    for key,raw in sorted(members.items()):
        if key != index:
            checksum = base64.urlsafe_b64encode(hashlib.sha256(raw).digest()).decode().rstrip("=")
            writer.writerow([key,"sha256="+checksum,len(raw)])
    writer.writerow([index,"",""])
    members[index]=rows.getvalue().encode()
    runtime=folder/"runtime"
    archive=io.BytesIO()
    with zipfile.ZipFile(archive,"w") as z:
        for key,raw in sorted(members.items()):
            rel=key.split(".data/data/",1)[-1]
            path=runtime/rel
            verify(path.resolve().is_relative_to(runtime.resolve()) and not runtime.is_symlink(),"unsafe wheel")
            z.writestr(zipfile.ZipInfo(key),raw,compress_type=zipfile.ZIP_DEFLATED,compresslevel=3)
            if key == index:
                raw = re.sub(rb"(?m)^[^/\r\n]+\.data/data/share/", b"share/", raw)
            path.parent.mkdir(exist_ok=True,parents=True)
            verify(not path.exists() or path.read_bytes()==raw, "immutable runtime")
            if not path.exists():
                replace(path,raw)
    artifact=folder/wheel.name
    content=archive.getvalue()
    verify(not artifact.exists() or artifact.read_bytes()==content, "immutable wheel")
    replace(artifact,content)
    runtime_old=str(wheel.parent/"runtime").encode()
    verify(base.count(runtime_old)==1, "unknown entry")
    body=base.replace(original,str(artifact).encode()).replace(pin,sha(content).encode()).replace(
        runtime_old,str(runtime).encode())
    if role=="writer":
        total=sum(k.startswith("creeperman/") and k.endswith(".py") for k in members)
        verify(body.count(b"!= "+count)==0 and body.count(b"!="+count+b":raise")==1, "launcher count")
        body=body.replace(b"!="+count+b":raise", b"!="+str(total).encode()+b":raise")
    candidate=folder/"check.py"
    replace(candidate,body)
    subprocess.run([sys.executable,"-IB",str(candidate),"--help"],check=True,capture_output=True,timeout=75)
    candidate.unlink()
    state=subprocess.check_output(["systemctl","show","-p","ActiveState","--value",
                                  f"creeperman-d140-{role}.service"],text=True).strip()
    verify(state=="active" or set(files)=={"d140/native"} and state=="activating", "service not active")
    receipt=folder/"activation.json"
    record=dict(original=expected,wheel=sha(content),previous=base.decode(),modules=hashes,verified=time.time(),launcher=sha(body))
    if role=="writer":
        record["audit"]=audit
    replace(receipt,json.dumps(record,sort_keys=True).encode())
    try:
        control("stop")
        verify(subprocess.check_output(["systemctl","show","-p","MainPID","--value",
               f"creeperman-d140-{role}.service"],text=True).strip()=="0", "prior owner still running")
        verify(launcher.read_bytes()==base, "changed before activation")
        replace(launcher,body)
        control("start")
        time.sleep(5)
        verify(control("is-active")=="active", "service start failed")
        record["active"]=time.time()
        replace(receipt,json.dumps(record,sort_keys=True).encode())
    except BaseException:
        if launcher.read_bytes()==body:
            control("stop")
            replace(launcher,base)
        control("start")
        raise
    print(role,tag,sha(body),record["wheel"],record["active"])


if __name__=="__main__":
    activate(**json.load(sys.stdin))
