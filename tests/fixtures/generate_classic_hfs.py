"""Recreate a synthetic HFS fixture with the independent machfs==1.3 writer.

Only this optional fixture-generation script needs machfs. Runtime and tests
consume the compressed bytes and expected contents in classic_hfs.json.
"""
import base64
import hashlib
import json
from pathlib import Path
import zlib

import machfs


volume = machfs.Volume()
volume.name = "Synthetic Evidence"
volume["Directory"] = machfs.Folder()
text = machfs.File()
text.type, text.creator = b"TEXT", b"ttxt"
text.data = "Répertoire 1998\rhttps://hfs.example.org/page\rwww.literal.example.org\r".encode("mac_roman")
text.rsrc = b"synthetic-resource-bytes"
volume["Directory"]["Répertoire"] = text
html = machfs.File()
html.type, html.creator = b"TEXT", b"MOSS"
html.data = b'<html><a href="https://html.hfs.example.org/">Web</a></html>'
volume["INDEX.HTM"] = html
raw = volume.write(size=800 * 1024, desktopdb=False, bootable=False)
fixture = {"schema": "synthetic-classic-hfs-v1", "generator": "machfs==1.3",
           "provenance": "Invented fixture generated for Creeperman; contains no collected source data.",
           "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw),
           "zlib_base64": base64.b64encode(zlib.compress(raw, 9)).decode("ascii"),
           "members": [{"path": "Directory:Répertoire", "cnid": 17,
                        "data_base64": base64.b64encode(text.data).decode("ascii"),
                        "resource_base64": base64.b64encode(text.rsrc).decode("ascii")},
                       {"path": "INDEX.HTM", "cnid": 18,
                        "data_base64": base64.b64encode(html.data).decode("ascii"),
                        "resource_base64": ""}]}
Path(__file__).with_name("classic_hfs.json").write_text(json.dumps(fixture, indent=2) + "\n", encoding="utf-8")
