from assemblyline.common import forge
from assemblyline.datasource.common import Datasource

Classification = forge.get_classification()


class AL(Datasource):
    def __init__(self, log, **kw):
        super(AL, self).__init__(log, **kw)
        self.datastore = forge.get_datastore()

    def parse(self, results, **kw):
        return results

