from abc import ABC, abstractmethod
from typing import Any, Optional, Dict

class IOManager(ABC):
    @abstractmethod
    def read(self, path: str, **kwargs) -> Any:
        pass

    @abstractmethod
    def write(self, data: Any, path: str, **kwargs) -> None:
        pass
    
    @abstractmethod
    def exists(self, path: str) -> bool:
        pass
