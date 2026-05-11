from .base import AlertRule
from collections import defaultdict, deque

class BundleFatalRule(AlertRule):
    def __init__(self, threshold=10):
        self.threshold = threshold
        # Словарь "хвостов": bundle_id -> очередь таймстампов за 1 час
        self.state = defaultdict(deque)
        self.last_alerts = {} # Чтобы не спамить для одного и того же бандла

    def process(self, df):
        alerts = []
        for ts, bundle in df[['dt', 'bundle_id']].values:
            q = self.state[bundle]
            q.append(ts)
            
            # Хвост на 1 час (3600 секунд)
            while q and (ts - q[0]).total_seconds() > 3600:
                q.popleft()
            
            if len(q) > self.threshold:
                current_hour = ts.floor('1h')
                # Проверяем, не алертили ли мы уже этот бандл в этот час
                if self.last_alerts.get(bundle) != current_hour:
                    alerts.append(f"BUNDLE SLIDING ALERT: {bundle} exceeded {self.threshold} errors/hour")
                    self.last_alerts[bundle] = current_hour
        return alerts