import hashlib
from typing import Dict

from assemblyline.common import entropy
from assemblyline_toolbox import SsdeepHasher, TlshHasher
DEFAULT_BLOCKSIZE = 65536


# noinspection PyBroadException
def get_digests_for_file(path: str, blocksize: int = DEFAULT_BLOCKSIZE, calculate_entropy: bool = True,
                         on_first_block=lambda _b, _l, _p: {}, skip_fuzzy_hashes: bool = False) -> Dict:
    """ Generate digests for file reading only 'blocksize bytes at a time."""
    bc = None
    if calculate_entropy:
        bc = entropy.BufferedCalculator()

    result = {}

    md5 = hashlib.md5()
    sha1 = hashlib.sha1()
    sha256 = hashlib.sha256()
    if not skip_fuzzy_hashes:
        th = TlshHasher()
        ssdeep = SsdeepHasher()

    size = 0

    with open(path, 'rb') as f:
        data = f.read(blocksize)
        length = len(data)

        if not size:
            result.update(on_first_block(data, length, path))

        while length > 0:
            if bc is not None:
                bc.update(data)
            md5.update(data)
            sha1.update(data)
            sha256.update(data)
            if not skip_fuzzy_hashes:
                th.update(data)
                ssdeep.update(data)
            size += length

            data = f.read(blocksize)
            length = len(data)

    if bc is not None:
        result['entropy'] = bc.entropy()
    else:
        result['entropy'] = 0
    result['md5'] = md5.hexdigest()
    result['sha1'] = sha1.hexdigest()
    result['sha256'] = sha256.hexdigest()
    result['size'] = size

    if not skip_fuzzy_hashes:
        result["ssdeep"] = ssdeep.digest()
        thash = th.digest()
        if thash:
            result['tlsh'] = thash

    return result




