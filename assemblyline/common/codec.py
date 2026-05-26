import os
import tempfile

from cart import is_cart, pack_stream, unpack_stream
from cart.cart import _unpack_header
from assemblyline.common.dict_utils import flatten
from assemblyline.common.file import normalize_uri_file




