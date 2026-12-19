import json

from pyspark.sql.streaming import StreamingQueryListener


class ProgressLogger(StreamingQueryListener):
    def onQueryStarted(self, event):
        print(json.dumps({"query_started": str(event.id), "name": event.name}), flush=True)

    def onQueryProgress(self, event):
        print(event.progress.json, flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(json.dumps({"query_terminated": str(event.id), "error": event.exception}), flush=True)
