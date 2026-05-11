from .base import AlertRule
from collections import deque

class FatalGlobalRule(AlertRule):
    def __init__(self, window_seconds=60, threshold=10):
        self.window_size = window_seconds
        self.threshold = threshold
        # Это наш "хвост". Он сохраняется МЕЖДУ вызовами метода process
        self.state = deque() 
        self.last_alert_minute = None

    def process(self, df):
        alerts = []
        for ts in df['dt']:
            self.state.append(ts)
            
            # Очищаем хвост от того, что старше 1 минуты
            while self.state and (ts - self.state[0]).total_seconds() > self.window_size:
                self.state.popleft()
            
            # Если превысили порог
            if len(self.state) > self.threshold:
                # Round to minute due to not spam, if there are two sets of errors or more
                current_minute = ts.floor('1min')
                # Generate alert only once a minute
                if current_minute != self.last_alert_minute:
                    alerts.append(f"GLOBAL SLIDING ALERT: {len(self.state)} errors in last 60s (at {ts})")
                    self.last_alert_minute = current_minute
        return alerts