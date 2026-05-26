import csv
import json
import logging
import os
import re
import struct
import subprocess
import sys
import threading
import uuid
import zipfile
from binascii import hexlify
from itertools import islice
from tempfile import NamedTemporaryFile
from typing import Dict, Optional, Tuple, Union
from urllib.parse import unquote, urlparse

import magic
import msoffcrypto
from pathlib import Path
import yaml
import yara

from assemblyline.common.digests import DEFAULT_BLOCKSIZE, get_digests_for_file
from assemblyline.common.forge import get_cachestore, get_config, get_constants, get_datastore
from assemblyline.common.identify_defaults import OLE_CLSID_GUIDs, untrusted_mimes
from assemblyline.common.identify_defaults import magic_patterns as default_magic_patterns
from assemblyline.common.identify_defaults import trusted_mimes as default_trusted_mimes
from assemblyline.common.str_utils import dotdump, safe_str
from assemblyline.filestore import FileStoreException
from assemblyline.remote.datatypes.events import EventWatcher
from cart import get_metadata_only, unpack_file
from magika import Magika

constants = get_constants()


# These headers are found in the custom.magic file to assist with identification, and are imported by services
# that can create files with a high-confidence type
CUSTOM_PS1_ID = b"#!/usr/bin/env pwsh\n"
CUSTOM_BATCH_ID = b"REM Batch extracted by Assemblyline\n"
CUSTOM_URI_ID = "# Assemblyline URI file\n"


class Identify:
    def __init__(self, use_cache: bool = True, config=None, datastore=None, log=None) -> None:
        self.log = log or logging.getLogger("assemblyline.identify")
        self.config = None
        self.datastore = None
        self.use_cache = use_cache
        self.custom = re.compile(r"^custom: ", re.IGNORECASE)
        self.lock = threading.Lock()
        self.yara_default_externals = {"mime": "", "magic": "", "type": ""}
        self.magika = Magika()

        # If cache is use, load the config and datastore objects to load potential items from cache
        if self.use_cache:
            self.log.info("Using cache with identify")
            self.config = config or get_config()
            self.datastore = datastore or get_datastore(config)

        # Load all data for the first time
        self._load_magic_file()
        self._load_yara_file()
        self._load_magic_patterns()
        self._load_trusted_mimes()

        # Register hot reloader
        if self.use_cache:
            self.reload_map = {
                "magic": self._load_magic_file,
                "mimes": self._load_trusted_mimes,
                "patterns": self._load_magic_patterns,
                "yara": self._load_yara_file,
            }
            self.reload_watcher: Optional[EventWatcher[str]] = EventWatcher()
            self.reload_watcher.register("system.identify", self._handle_reload_event)
            self.reload_watcher.start()
        else:
            self.reload_watcher = None
            self.reload_map = {}






    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()

    def stop(self):
        if self.reload_watcher:
            self.reload_watcher.stop()







# noinspection PyBroadException






if __name__ == "__main__":
    from pprint import pprint

    use_cache = True
    uncart = False
    args = sys.argv[1:]
    if "--no-cache" in args:
        args.remove("--no-cache")
        use_cache = False
    if "--uncart" in args:
        args.remove("--uncart")
        uncart = True

    identify = Identify(use_cache=use_cache)

    if len(args) > 0:
        fileinfo_data = identify.fileinfo(args[0])

        if fileinfo_data["type"] == "archive/cart" and uncart:
            with NamedTemporaryFile("w") as f:
                unpack_file(args[0], f.name)
                fileinfo_data = identify.fileinfo(f.name)

        pprint(fileinfo_data)
    else:
        name = sys.stdin.readline().strip()
        while name:
            a = identify.fileinfo(name, skip_fuzzy_hashes=True)
            print(
                "\t".join(
                    dotdump(str(a[k]))
                    for k in (
                        "type",
                        "ascii",
                        "entropy",
                        "hex",
                        "magic",
                        "mime",
                        "md5",
                        "sha1",
                        "sha256",
                        "ssdeep",
                        "size",
                    )
                )
            )
            name = sys.stdin.readline().strip()
