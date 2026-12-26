"""Generate an offline PBIX copy from this project's embedded demo and native visuals."""
import json
from pathlib import Path

from pbix_mcp.builder import PBIXBuilder


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def binding(field):
    if "Measure" in field:
        return {"measure": field["Measure"]["Property"]}
    return {"table": "Insights", "column": field["Column"]["Property"]}


def convert(spec):
    visual = spec["visual"]
    query = visual.get("query", {})
    roles = {
        role: [binding(p["field"]) for p in state["projections"]]
        for role, state in query.get("queryState", {}).items()
    }
    config = {"roles": roles} if roles else {}
    if visual["visualType"] == "slicer":
        config = {"column": roles["Values"][0]}
    if "sortDefinition" in query:
        order = query["sortDefinition"]["sort"][0]
        config["sort"] = {
            "by": next(iter(order["field"].values()))["Property"],
            "direction": "asc" if order["direction"] == "Ascending" else "desc",
        }
    return {
        "type": visual["visualType"], "name": spec["name"], "config": config,
        "objects": visual["objects"],
        **{k: spec["position"][k] for k in ("x", "y", "width", "height")},
    }


class DemoReport(PBIXBuilder):
    # Preserve the sort order and visual container styling from the PBIR page.
    def __init__(self, name, page, visuals):
        super().__init__(name)
        self.page = page
        self.specs = visuals
        self.add_page(page["displayName"], [convert(v) for v in visuals])

    def _build_layout(self):
        layout = json.loads(super()._build_layout().decode("utf-16-le"))
        page = layout["sections"][0]
        page.update(width=self.page["width"], height=self.page["height"],
                    config=json.dumps({"objects": self.page["objects"]}))
        for container, spec in zip(page["visualContainers"], self.specs, strict=True):
            config = json.loads(container["config"])
            config["singleVisual"]["vcObjects"] = spec["visual"]["visualContainerObjects"]
            config["singleVisual"]["drillFilterOtherVisuals"] = True
            container["config"] = json.dumps(config)
        return json.dumps(layout).encode("utf-16-le")


def build(root):
    project, = root.glob("*.pbip")
    name = project.stem
    model = read(root / f"{name}.SemanticModel/model.bim")["model"]
    table, = model["tables"]
    lines = table["partitions"][0]["source"]["expression"]
    # Read only the literal rows in the synthetic #table. Never open a database.
    start = lines.index("    Data = if UseDemo then #table(") + 2
    end = next(i for i, s in enumerate(lines) if s.startswith("    }) else PostgreSQL.Database("))
    types = {"string": "String", "int64": "Int64", "double": "Double"}
    columns = [{"name": c["name"], "data_type": types[c["dataType"]]} for c in table["columns"]]
    keys = [c["name"] for c in columns]
    rows = []
    for line in lines[start:end]:
        values = json.loads("[" + line.strip().rstrip(",")[1:-1] + "]")
        rows.append(dict(zip(keys, [*values, "DEMO   /   Synthetic data"], strict=True)))
    page, = root.glob(f"{name}.Report/definition/pages/*/page.json")
    visuals = sorted(map(read, page.parent.glob("visuals/*/visual.json")),
                     key=lambda v: v["position"]["tabOrder"])
    report = DemoReport(name, read(page), visuals)
    report.add_table("Insights", columns, rows)
    for measure in table["measures"]:
        report.add_measure("Insights", measure["name"], measure["expression"],
                           format_string=measure.get("formatString"))
    path = root / "demo" / f"{name}.pbix"
    report.save(str(path))
    if report.build_warnings:
        raise RuntimeError(report.build_warnings)
    print(path, len(rows), "synthetic rows")
    return path, rows


if __name__ == "__main__":
    build(Path(__file__).resolve().parent)
