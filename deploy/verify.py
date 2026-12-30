"""Exercise public Dash endpoints without changing shared application records."""
import json
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

SITE = "https://cs411-ningyuanxie.pythonanywhere.com"
UNIVERSITY = "Carnegie Mellon University"
KEYWORD = "artificial intelligence"


def request(path, revision, body=None):
    data = json.dumps(body).encode() if body else None
    req = Request(SITE + path, data, headers={"Content-Type": "application/json",
                                             "Cache-Control": "no-cache"})
    with urlopen(req, timeout=35) as response:
        if revision and response.headers.get("X-GradXplorer-Revision") != revision:
            raise RuntimeError("Unexpected release on " + path)
        return response.read()


def wait_for_release(revision):
    deadline = time.monotonic() + 155
    while True:
        try:
            if b"react-entry-point" in request("/", revision):
                return
        except (URLError, TimeoutError, ConnectionError, RuntimeError):
            pass  # Old workers and transient gateway errors are normal during reload.
        if time.monotonic() >= deadline:
            raise TimeoutError("New revision did not become ready")
        time.sleep(4)


def verify(revision):
    wait_for_release(revision)
    layout = request("/_dash-layout", revision)
    assert len(layout) < 100_000, "Unexpectedly large initial layout"
    json.loads(layout)
    dependencies = json.loads(request("/_dash-dependencies", revision))
    print("Layout and revision OK", flush=True)

    def call(outputs, *values):
        spec = [{"id": key, "property": prop} for key, prop in
                (item.split(".") for item in outputs.split())]
        key = outputs if len(spec) == 1 else ".." + outputs.replace(" ", "...") + ".."
        dep = next(item for item in dependencies if item["output"] == key)
        fields = dep["inputs"] + dep["state"]
        assert len(fields) == len(values), key
        args = [dict(field, value=value) for field, value in zip(fields, values)]
        n = len(dep["inputs"])
        body = {"output": key, "outputs": spec[0] if len(spec) == 1 else spec,
                "inputs": args[:n], "state": args[n:],
                "changedPropIds": [args[0]["id"] + "." + args[0]["property"]]}
        result = json.loads(request("/_dash-update-component", revision, body))["response"]
        return [result[item["id"]][item["property"]] for item in spec]

    for db in ("MySQL", "MongoDB"):
        trends, = call("widget-one.figure", 2016, db, 0)
        assert trends["data"][0]["x"], db
        ranking, = call("widget-four.figure", db, KEYWORD, UNIVERSITY, 0)
        assert ranking["data"][0]["y"], db
        print("Widgets 1 and 4 OK:", db, flush=True)

    matches, = call("widget-two-keyword-add-dropdown.options", "machine lear", None)
    assert "machine learning" in matches and len(matches) <= 30
    favorites, = call("widget-two-keyword-options-store.data", 1, "machine learning", [KEYWORD])
    pie, = call("widget-two-keyword-pie.figure", favorites)
    assert "machine learning" in pie["data"][0]["labels"]
    print("Widget 2 search and favorites OK", flush=True)

    universities = call("widget-five-dropdown.options widget-six-dropdown.options",
                        "widget-five-dropdown")
    assert all(UNIVERSITY in options for options in universities)
    for widget, counter, selection in [
        ("three", "faculty", KEYWORD), ("five", "keyword", UNIVERSITY)
    ]:
        table, count = call(f"widget-{widget}.children widget-{widget}-{counter}-count-display.children",
                            selection, 0)
        assert table["props"]["data"] and int(count) > 0
        print(f"Widget {widget} OK, {count} {counter} records", flush=True)

    chart, = call("widget-six.figure", UNIVERSITY, 0)
    label = chart["data"][0]["labels"][0]
    details, = call("widget-six-details.children", {"points": [{"label": label}]})
    assert "University Details" in json.dumps(details)
    print("Widget 6 collaborations and details OK", flush=True)


if __name__ == "__main__":
    verify(None)
