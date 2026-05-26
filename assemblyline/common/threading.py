import elasticapm

from concurrent.futures import ThreadPoolExecutor
from elasticapm.traces import execution_context




class APMAwareThreadPoolExecutor(ThreadPoolExecutor):
    def __init__(self, *args, **kwargs):
        # If an APM server is defined we will get the current transaction
        self.apm_transaction = execution_context.get_transaction()

        # You are not allowed to use the following
        kwargs.pop("initializer", None)

        super().__init__(initializer=self._set_apm_transaction, *args, **kwargs)


    # Change the submit function so all subfunctions are monitored
