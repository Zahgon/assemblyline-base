import json
import redis

from assemblyline.remote.datatypes import get_client, retry_call, log, decode


class CommsQueue(object):
    def __init__(self, names, host=None, port=None, private=False):
        self.c = get_client(host, port, private)
        self.p = retry_call(self.c.pubsub)
        if not isinstance(names, list):
            names = [names]
        self.names = names
        self._connected = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        retry_call(self.p.unsubscribe)


    def close(self):
        retry_call(self.p.close)


    def publish(self, message):
        for name in self.names:
            retry_call(self.c.publish, name, json.dumps(message))
