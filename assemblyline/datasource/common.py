import re
HASH_RE = r'^[0-9a-fA-F]{32,64}$'
HASH_PATTERN = re.compile(HASH_RE)


class DatasourceException(Exception):
    pass




# noinspection PyUnusedLocal
class Datasource(object):

    # Subclasses should implement the following methods.
    def __init__(self, log, **kw):  # pylint: disable=W0613
        self.log = log

    def parse(self, result, **kw):  # pylint: disable=W0613
        pass

    def query(self, value, **kw):  # pylint: disable=W0613
        pass


# noinspection PyMethodMayBeStatic,PyUnusedLocal
class Null(object):
    def __init__(self, e=None):
        self.e = e

    def parse(self, result, **kw):  # pylint: disable=W0613
        return []

