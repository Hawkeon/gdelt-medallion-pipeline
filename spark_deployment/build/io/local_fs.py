import os
import shutil
import zipfile
from typing import Any, List
from .base import IOManager

class LocalFSIOManager(IOManager):
    def read(self, path: str, **kwargs) -> Any:
        # Generic read, could be extended
        if not os.path.exists(path):
            return None
        with open(path, 'r') as f:
            return f.read()

    def write(self, data: Any, path: str, mode='w', **kwargs) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if hasattr(data, 'read'): # It's a file-like object
             with open(path, 'wb') as f:
                shutil.copyfileobj(data, f)
        else:
            with open(path, mode) as f:
                f.write(data)

    def exists(self, path: str) -> bool:
        return os.path.exists(path)

    def ensure_dir(self, path: str):
        os.makedirs(path, exist_ok=True)

    def list_files(self, path: str) -> List[str]:
        if not self.exists(path):
            return []
        return os.listdir(path)

    def unzip(self, zip_path: str, extract_to: str):
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            zip_ref.extractall(extract_to)
