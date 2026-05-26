# TODO: Are we still using this?

import re


_operators = {
    'in': lambda args: lambda x: x in args,
    'not in': lambda args: lambda x: x not in args,
    'regexp': lambda args: re.compile(*args).match,
}




# noinspection PyBroadException






