"""Single-process metrics and a bounded, illustrative local alert evaluator."""
from collections import deque
import math
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, ProcessCollector, generate_latest
from telemetry import emit

class Metrics:
    def __init__(self,logger):
        self.logger=logger
        self.registry=CollectorRegistry()
        ProcessCollector(registry=self.registry)  # Linux process CPU and resident memory
        self.requests=Counter("edap_http_requests_total","Completed HTTP requests",
                              ["route","status"],registry=self.registry)
        self.latency=Histogram("edap_http_request_duration_seconds","HTTP request duration",
                               ["route"],buckets=(.005,.01,.025,.05,.1,.25,.5,1,2,5),registry=self.registry)
        self.queries=Counter("edap_queries_total","Admitted query executions",["outcome"],registry=self.registry)
        self.query_latency=Histogram("edap_query_duration_seconds","Admitted query duration",
                                     registry=self.registry)
        self.inflight=Gauge("edap_queries_in_flight","Admitted queries",registry=self.registry)
        self.alert=Gauge("edap_alert_active","Local alert condition",["alert"],registry=self.registry)
        self.samples=deque(maxlen=100)
        self.states={"high_error_rate":False,"high_p95_latency":False}
        for name in self.states:self.alert.labels(name).set(0)

    def request(self,route,status,seconds):
        if route not in ("store_sales","health","metrics","unknown"):raise ValueError("Invalid route label")
        self.requests.labels(route,str(status)).inc()
        self.latency.labels(route).observe(seconds)
        if route=="store_sales" and (200<=status<300 or status>=500):
            self.samples.append((status,seconds))
            # Last 100 eligible requests, not a wall-clock window; 4xx excluded from this SLO.
            n=len(self.samples)
            p95=sorted(s for _,s in self.samples)[math.ceil(.95*n)-1]
            next_states={"high_error_rate":n>=10 and sum(c>=500 for c,_ in self.samples)/n>=.05,
                         "high_p95_latency":n>=10 and p95>.25}
            for name,state in next_states.items():
                if state!=self.states[name]:
                    self.alert.labels(name).set(int(state))
                    emit(self.logger,"alert_transition",alert=name,active=state)
            self.states=next_states

    def exposition(self):
        return generate_latest(self.registry)
