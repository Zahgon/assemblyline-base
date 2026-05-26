import json
import typing
from copy import deepcopy


class ElasticBulkPlan(object):
    def __init__(self, indexes: typing.List[str], model: typing.Optional[type] = None):
        self.indexes = indexes
        self.model = model
        self.operations: typing.List[str] = []






