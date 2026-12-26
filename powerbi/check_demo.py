"""Compare the persisted PBIX cache and bindings with the source project."""
import json
from pathlib import Path
from zipfile import ZipFile

import pandas as pd
from pbixray import PBIXRay


def check(root):
    project, = root.glob("*.pbip")
    path = root / "demo" / f"{project.stem}.pbix"
    model = root / f"{project.stem}.SemanticModel/model.bim"
    table, = json.loads(model.read_text(encoding="utf-8"))["model"]["tables"]
    keys = [c["name"] for c in table["columns"]]
    lines = table["partitions"][0]["source"]["expression"]
    rows = []
    for line in lines[3:]:
        if "else PostgreSQL.Database" in line:
            break
        row = json.loads("[" + line.strip().rstrip(",")[1:-1] + "]")
        rows.append([*row, "DEMO   /   Synthetic data"])
    reference = pd.DataFrame(rows, columns=keys)
    saved = PBIXRay(str(path))
    cache = saved.get_table("Insights")
    pd.testing.assert_frame_equal(
        cache.sort_values(keys).reset_index(drop=True),
        reference.sort_values(keys).reset_index(drop=True),
        check_dtype=False, check_exact=True,
    )
    measures = {m["name"]: m["expression"] for m in table["measures"]}
    if saved.dax_measures.set_index("Name")["Expression"].to_dict() != measures:
        raise ValueError("The PBIX measures differ from the source project")
    with ZipFile(path) as archive:
        layout = json.loads(archive.read("Report/Layout").decode("utf-16-le"))
    page, = layout["sections"]
    visuals = page["visualContainers"]
    sources = {p.parent.name for p in root.glob("*.Report/definition/pages/*/visuals/*/visual.json")}
    if not rows or {json.loads(v["config"])["name"] for v in visuals} != sources:
        raise ValueError("Empty demo or mismatched visuals")
    for visual in visuals:
        obj = json.loads(visual["config"])["singleVisual"]
        if obj["visualType"] == "textbox":
            continue
        if not visual.get("query") or not visual.get("dataTransforms"):
            raise ValueError("Missing visual binding")
        for field in obj["prototypeQuery"]["Select"]:
            if field["Name"] not in {"Insights." + k for k in [*keys, *measures]}:
                raise ValueError(f"Unknown report field: {field}")
    print(f"{path.name}: {len(cache)} demo rows, {len(measures)} measures, {len(visuals)} visuals")


if __name__ == "__main__":
    check(Path(__file__).resolve().parent)
