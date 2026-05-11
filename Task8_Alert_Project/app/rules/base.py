from abc import ABC, abstractmethod
import pandas as pd

class AlertRule(ABC):
    @abstractmethod
    def process(self, df: pd.DataFrame):
        """Individual implementation of every rule here"""
        pass