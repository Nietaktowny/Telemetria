import dagster as dg
import json
from pathlib import Path


class JsonIoManager(dg.IOManager):
    def __init__(self, base_path: str):
        self.base_path = Path(base_path)

    def _path(self, context):
        return self.base_path / f"{context.asset_key.path[-1]}.json"

    def handle_output(self, context, obj):
        path = self._path(context)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w") as f:
            json.dump(obj, f)

    def load_input(self, context):
        with open(self._path(context), "r") as f:
            return json.load(f)