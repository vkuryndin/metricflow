"""Convert go test -json stream into a JUnit report, including subtests."""
import json
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict


def convert(src, dst):
    tests = {}
    logs = defaultdict(list)
    packages = {}
    with open(src, encoding="utf-8-sig") as f:
        for line in f:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            package = event.get("Package", "unknown")
            name = event.get("Test")
            action = event.get("Action")
            if action == "output":
                logs[(package, name)].append(event.get("Output", ""))
            if action in ("pass", "fail", "skip"):
                target = tests if name else packages
                key = (package, name) if name else package
                target[key] = (action, event.get("Elapsed", 0))
    root = ET.Element("testsuites")
    for pkg in sorted(set(packages) | {p for p, _ in tests}):
        suite = ET.SubElement(root, "testsuite", name=pkg)
        rows = [(n, a, s) for (p, n), (a, s) in tests.items() if p == pkg]
        if packages.get(pkg, (None, 0))[0] == "fail" and not any(a == "fail" for _, a, _ in rows):
            rows.append(("package build or execution", "fail", packages[pkg][1]))
        for n, a, s in rows:
            case = ET.SubElement(suite, "testcase", name=n, classname=pkg, time=str(s))
            output = "".join(logs.get((pkg, n), logs.get((pkg, None), [])))
            if a == "fail":
                ET.SubElement(case, "failure", message="Go test failed").text = output
            elif a == "skip":
                ET.SubElement(case, "skipped").text = output
            elif output:
                ET.SubElement(case, "system-out").text = output
        suite.set("tests", str(len(rows)))
        suite.set("failures", str(sum(a == "fail" for _, a, _ in rows)))
        suite.set("skipped", str(sum(a == "skip" for _, a, _ in rows)))
    ET.indent(root)
    ET.ElementTree(root).write(dst, encoding="utf-8", xml_declaration=True)


if __name__ == "__main__":
    convert(sys.argv[1], sys.argv[2])
