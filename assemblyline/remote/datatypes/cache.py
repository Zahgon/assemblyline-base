import json

from redis.exceptions import ConnectionError

from assemblyline.common.uid import get_id_from_data
from assemblyline.remote.datatypes import get_client, retry_call

DEFAULT_TTL = 60 * 60  # 1 Hour


class Cache(object):
    def __init__(self, prefix="al_cache", separator="-", host=None, port=None, ttl=DEFAULT_TTL):
        self.c = get_client(host, port, False)
        self.prefix = prefix + separator
        self.ttl = DEFAULT_TTL

    def __enter__(self):
        return self

    def _get_key(self, name):
        return f"{self.prefix}-{name}"

    def clear(self, key=None):
        # Clear all items belonging to this cahce
        if key:
            retry_call(self.c.delete, f"{self.prefix}{key}")
        else:
            for queue in retry_call(self.c.keys, f"{self.prefix}*"):
                retry_call(self.c.delete, queue)


    def get(self, key, ttl=None, reset=True):
        # Get the key name
        cache_name = self._get_key(key)

        # Get the value from the cache
        item = retry_call(self.c.get, cache_name)
        if not item:
            return item

        if reset:
            # Reset the cache while we're still using it
            retry_call(self.c.expire, cache_name, ttl or self.ttl)

        return json.loads(item)



