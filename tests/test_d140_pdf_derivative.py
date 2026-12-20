import pytest

from creeperman.d140.pdf_ocr import select


@pytest.mark.parametrize("case", ["valid", "missing", "private", "large", "ambiguous", "sha1", "cycle", "other"])
def test_pdf_ocr_graph(case):
    root = {"name": "A.pdf"}
    mid = {"name": "A.xml", "original": "A.pdf"}
    text = {"name": "A_djvu.txt", "size": "482", "original": "A.xml", "sha1": "a"*40}
    data = dict(metadata={"identifier": "test"}, files=[root, mid, text])
    if case == "valid":
        assert select(data, "test", "A.pdf") == ("A_djvu.txt", 482, "a"*40)
        return
    if case == "missing":
        del mid["original"]
    if case == "private":
        mid["private"] = "true"
    if case == "large":
        text["size"] = str(8*1024*1024 + 1)
    if case == "ambiguous":
        data["files"].append(dict(text, name="B_djvu.txt"))
    if case == "sha1":
        text.pop("sha1")
    if case == "cycle":
        mid["original"] = text["name"]
    if case == "other":
        data["metadata"]["identifier"] = "other"
    with pytest.raises(ValueError):
        select(data, "test", "A.pdf")
