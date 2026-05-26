
import concurrent.futures
import json
import os
from copy import deepcopy
from datetime import datetime
from typing import Any, List, Optional, Tuple, Union

import elasticapm

from assemblyline.common import forge
from assemblyline.common.classification import Classification, InvalidClassification
from assemblyline.common.dict_utils import flatten, recursive_update
from assemblyline.common.isotime import now_as_iso
from assemblyline.common.tagging import tag_dict_to_ai_list
from assemblyline.common.uid import get_id_from_data
from assemblyline.datastore.collection import ESCollection, Index, log
from assemblyline.datastore.exceptions import MultiKeyError, VersionConflictException
from assemblyline.datastore.store import ESStore
from assemblyline.filestore import FileStore
from assemblyline.odm import DATEFORMAT, Date, Model
from assemblyline.odm.models.alert import Alert
from assemblyline.odm.models.apikey import Apikey
from assemblyline.odm.models.badlist import Badlist
from assemblyline.odm.models.cached_file import CachedFile
from assemblyline.odm.models.config import METADATA_FIELDTYPE_MAP, Metadata
from assemblyline.odm.models.emptyresult import EmptyResult
from assemblyline.odm.models.error import Error
from assemblyline.odm.models.file import File
from assemblyline.odm.models.filescore import FileScore
from assemblyline.odm.models.heuristic import Heuristic
from assemblyline.odm.models.result import Result
from assemblyline.odm.models.retrohunt import Retrohunt, RetrohuntHit
from assemblyline.odm.models.safelist import Safelist
from assemblyline.odm.models.service import Service
from assemblyline.odm.models.service_delta import ServiceDelta
from assemblyline.odm.models.signature import Signature
from assemblyline.odm.models.submission import Submission, SubmissionParams
from assemblyline.odm.models.submission_summary import SubmissionSummary
from assemblyline.odm.models.submission_tree import SubmissionTree
from assemblyline.odm.models.user import User
from assemblyline.odm.models.user_favorites import UserFavorites
from assemblyline.odm.models.user_settings import UserSettings
from assemblyline.odm.models.workflow import Workflow
from assemblyline.remote.datatypes.hash import Hash

config = forge.get_config()

THREAD_POOL_SIZE = int(os.environ.get("POOL_SIZE", 20))

JSON_SECTIONS = [
    "GRAPH_DATA",
    "IMAGE",
    "JSON",
    "KEY_VALUE",
    "MULTI",
    "ORDERED_KEY_VALUE",
    "PROCESS_TREE",
    "SANDBOX",
    "TABLE",
    "TIMELINE",
    "URL",
]


class AssemblylineDatastore(object):
    def __init__(self, datastore_object: ESStore):

        self.ds = datastore_object
        self.ds.register('alert', Alert)
        self.ds.register('badlist', Badlist)
        self.ds.register('cached_file', CachedFile)
        self.ds.register('emptyresult', EmptyResult)
        self.ds.register('error', Error)
        self.ds.register('file', File)
        self.ds.register('filescore', FileScore)
        self.ds.register('heuristic', Heuristic)
        self.ds.register('result', Result)
        self.ds.register('retrohunt', Retrohunt)
        self.ds.register('retrohunt_hit', RetrohuntHit)
        self.ds.register('safelist', Safelist)
        self.ds.register('service', Service)
        self.ds.register('service_delta', ServiceDelta)
        self.ds.register('signature', Signature)
        self.ds.register('submission', Submission)
        self.ds.register('submission_tree', SubmissionTree)
        self.ds.register('submission_summary', SubmissionSummary)
        self.ds.register('user', User)
        self.ds.register('apikey', Apikey)
        self.ds.register('user_avatar')
        self.ds.register('user_favorites', UserFavorites)
        self.ds.register('user_settings', UserSettings)
        self.ds.register('workflow', Workflow)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.ds.close()










    @property
    def error(self) -> ESCollection[Error]:
        return self.ds.error






















    @staticmethod
    def create_empty_result_from_key(key, cl_engine=forge.get_classification(), as_obj=True):
        sha256, svc_name, svc_version, _ = key.split(".", 3)
        svc_version = svc_version[1:]

        data = Result({
            "archive_ts": None,
            "expiry_ts": now_as_iso(config.submission.emptyresult_dtl * 24 * 60 * 60),
            "classification": cl_engine.UNRESTRICTED,
            "response": {
                "service_name": svc_name,
                "service_version": svc_version,
            },
            "sha256": sha256
        })
        if as_obj:
            return data
        else:
            return data.as_primitives()





    @elasticapm.capture_span(span_type='datastore')
    def get_multiple_results(self, keys, cl_engine=forge.get_classification(), as_obj=False):
        results = {k: self.create_empty_result_from_key(k, cl_engine, as_obj=as_obj)
                   for k in keys if k.endswith(".e")}
        keys = [k for k in keys if not k.endswith(".e")]
        try:
            results.update(self.result.multiget(keys, as_dictionary=True, as_obj=as_obj))
        except MultiKeyError as e:
            log.warning(f"Trying to get multiple results but some are missing: {str(e.keys)}")
            results.update(e.partial_output)
        return results






    @elasticapm.capture_span(span_type='datastore')
    def get_or_create_file_tree(self, submission, max_depth, cl_engine=forge.get_classification(),
                                user_classification=None, get_full_tree: bool = False):
        # Generate cache key
        if user_classification is not None:
            user_classification = cl_engine.normalize_classification(user_classification, long_format=False)
            cache_key = f"{submission['sid']}_{user_classification}_supp"
            for illegal_char in [" ", ":", "/"]:
                cache_key = cache_key.replace(illegal_char, "")
        else:
            cache_key = f"{submission['sid']}_supp"

        # Transform submission into primitives
        if isinstance(submission, Model):
            submission = submission.as_primitives()

        # Get number of files and score
        num_files = len(list({x[:64] for x in submission['results']}))
        max_score = submission['max_score']

        # bypass cache if the full tree is requested as the cache may hold a non-full version
        if get_full_tree:
            cached_tree = None
        else:
            # Load / Validate cache tree if exist
            cached_tree = self.submission_tree.get_if_exists(cache_key, as_obj=False)
        if cached_tree:
            tree = json.loads(cached_tree['tree'])
            if self._is_valid_tree(tree, num_files, max_score):
                log.debug(f"File tree for submission '{submission['sid']}' was loaded from cache.")
                return {
                    "tree": tree,
                    "classification": cached_tree['classification'],
                    "filtered": cached_tree['filtered'],
                    "partial": False,
                    "supplementary": json.loads(cached_tree['supplementary'])
                }

        # Set default state
        file_data_map = {}
        files = {}
        forbidden_files = set()
        max_classification = cl_engine.UNRESTRICTED
        missing_files = {}
        names = {}
        partial = submission['state'] != 'completed'
        scores = {}
        supplementary = []
        tree_cache = set()

        # Get file data
        file_hashes = [x[:64] for x in submission['results']]
        file_hashes.extend([x[:64] for x in submission['errors']])
        file_hashes.extend([f['sha256'] for f in submission['files']])
        try:
            temp_file_data_map = self.file.multiget(list(set(file_hashes)), as_dictionary=True, as_obj=False)
        except MultiKeyError as e:
            log.warning(f"Trying to generate file tree but we are missing file(s): {str(e.keys)}")
            temp_file_data_map = e.partial_output
            missing_files = set(e.keys)
            partial = True

        for key, value in temp_file_data_map.items():
            if user_classification and not cl_engine.is_accessible(user_classification, value['classification']):
                partial = True
                forbidden_files.add(key)
                continue
            file_data_map[key] = value
            max_classification = cl_engine.max_classification(max_classification, value['classification'])

        # Get result data
        try:
            results_data = self.result.multiget([x for x in submission['results'] if not x.endswith(".e")],
                                                as_obj=False)
        except MultiKeyError as e:
            log.warning(f"Trying to generate file tree but we are missing result(s): {str(e.keys)}")
            results_data = e.partial_output
            partial = True

        # Scan for extracted/supplementary files and their names
        for key, item in results_data.items():
            sha256 = key[:64]

            # Get scores
            if sha256 not in scores:
                scores[sha256] = 0
            scores[sha256] += item["result"]["score"]

            # Get files
            extracted = item['response']['extracted']

            # Get file names
            for e in extracted:
                names.setdefault(e['sha256'], set())
                names[e['sha256']].add(e['name'])

            files.setdefault(sha256, [])
            files[sha256].extend(extracted)

            # Get supplementary files
            supplementary.extend([x['sha256'] for x in item['response']['supplementary']])

        # Process a file and its children
        def process_file(current_file, tree_branch, partial, lvl=0):
            # Enforce depth protection while building the tree
            if lvl >= max_depth + 1:
                return

            # Get information about the file
            file_sha256 = current_file['sha256']
            file_name = current_file['name']

            # Check if the file not already in the tree (unless full tree is requested) and if its allowed to be processed
            if (get_full_tree or file_sha256 not in tree_branch) \
                    and file_sha256 not in forbidden_files \
                    and file_sha256 not in missing_files:

                # Set default state for the file
                children = {}
                truncated = False

                # Load file data information if still missing
                if file_sha256 not in file_data_map:
                    file_data_map[file_sha256] = self.file.get(file_sha256, as_obj=False)

                # If file data still can't be found, bail out
                if file_sha256 not in file_data_map:
                    log.warning(f"Trying to generate file tree but we are missing a file: {file_sha256}")
                    partial = True
                    return

                # Process each children of the file
                for new_child in files.get(file_sha256, []):
                    # Check if the file has already been processed elsewhere in the tree
                    if not get_full_tree and new_child['sha256'] in tree_cache:
                        truncated = True
                    else:
                        # Process file children
                        tree_cache.add(new_child['sha256'])
                        process_file(new_child, children, partial, lvl + 1)

                # Add file and it's children to the tree
                tree_branch[file_sha256] = {
                    "name": list(names.get(file_sha256, [file_name])),
                    "type": file_data_map[file_sha256]['type'],
                    "sha256": file_data_map[file_sha256]['sha256'],
                    "size": file_data_map[file_sha256]['size'],
                    "children": children,
                    "truncated": truncated,
                    "score": scores.get(file_sha256, 0),
                }

        # Build tree
        tree = {}
        for f in submission['files']:
            tree_cache.add(f['sha256'])
            process_file(f, tree, partial)

        # Cleanup supplementary
        supplementary = list(set(supplementary))

        # Create a cache entry for the tree if it's not partial
        if not partial:
            cached_tree = {
                'expiry_ts': now_as_iso(config.datastore.cache_dtl * 24 * 60 * 60),
                'tree': json.dumps(tree),
                'classification': max_classification,
                'filtered': len(forbidden_files) > 0,
                "supplementary": json.dumps(supplementary)
            }

            self.submission_tree.save(cache_key, cached_tree)

        return {
            'tree': tree,
            'classification': max_classification,
            'filtered': len(forbidden_files) > 0,
            'partial': partial,
            "supplementary": supplementary
        }

    @staticmethod
    def _is_valid_tree(tree, num_files, max_score):
        def _count_children(sub_tree, cur_files, cur_score):
            temp_score = cur_score
            for k, v in sub_tree.items():
                if v['score'] > temp_score:
                    temp_score = v['score']
                cur_files.append(k)
                cur_files, temp_score = _count_children(v.get("children", {}), cur_files, temp_score)
            return cur_files, temp_score

        files, tree_score = _count_children(tree, [], 0)
        files = list(set(files))

        if len(files) < num_files:
            log.warning(f"Invalid cached tree, number of files is not the same: {len(files)} != {num_files}")
            return False

        if tree_score != max_score:
            log.warning(
                f"Invalid cached tree, the tree score does not match the submission score: {tree_score} != {max_score}")
            return False

        return True









    @elasticapm.capture_span(span_type='datastore')
    def list_all_services(self, as_obj=True, full=False) -> Union[List[dict], List[Service]]:
        """
        :param as_obj: Return ODM objects rather than dicts
        :param full: If true retrieve all the fields of the service object, otherwise only
                     fields returned by search are given.
        """
        pass

    @elasticapm.capture_span(span_type='datastore')
    def list_service_heuristics(self, service_name, as_obj=True) -> Union[List[dict], List[Heuristic]]:
        """
        :param as_obj: Return ODM objects rather than dicts
        """
        pass

    @elasticapm.capture_span(span_type='datastore')
    def list_all_heuristics(self, as_obj=True) -> Union[List[dict], List[Heuristic]]:
        """
        :param as_obj: Return ODM objects rather than dicts
        """
        pass

    @elasticapm.capture_span(span_type='datastore')
    def save_or_freshen_file(
            self, sha256, fileinfo, expiry, classification, cl_engine=forge.get_classification(),
            redis=None, is_section_image=False, is_supplementary=False):
        # Remove control fields from new file info
        fileinfo = {
            k: v for k, v in fileinfo.items()
            if k not in
            ['classification', 'expiry_ts', 'seen', 'archive_ts', 'labels', 'label_categories', 'comments', 'from_json']}

        # Reset archive_ts field
        fileinfo['archive_ts'] = None

        # Update section image status
        fileinfo['is_section_image'] = fileinfo.get('is_section_image', False) or is_section_image

        # Update section image status
        fileinfo['is_supplementary'] = fileinfo.get('is_supplementary', False) or is_supplementary

        # Clean up and prepare timestamps
        if isinstance(expiry, datetime):
            expiry = expiry.strftime(DATEFORMAT)

        while True:
            current_fileinfo, version = self.file.get_if_exists(sha256, as_obj=False, version=True,
                                                                index_type=Index.HOT)

            if current_fileinfo is None:
                current_fileinfo = {}
            else:
                # If the freshen we are doing won't change classification, we can do it via an update operation
                classification = cl_engine.min_classification(
                    str(current_fileinfo.get('classification', classification)),
                    str(classification)
                )
                if classification == cl_engine.normalize_classification(
                        current_fileinfo.get('classification', classification)):

                    # Before we build the UPDATE_SET commands, make sure the flags are merged with OR
                    fileinfo['is_section_image'] |= current_fileinfo.get('is_section_image', False)
                    fileinfo['is_supplementary'] |= current_fileinfo.get('is_supplementary', False)

                    operations = [
                        (self.file.UPDATE_SET, key, value)
                        for key, value in fileinfo.items()
                    ]
                    operations.extend([
                        (self.file.UPDATE_INC, 'seen.count', 1),
                        (self.file.UPDATE_MAX, 'seen.last', now_as_iso()),
                    ])
                    if expiry:
                        operations.append((self.file.UPDATE_MAX, 'expiry_ts', expiry))
                    if self.file.update(sha256, operations, retry_on_conflict=8):
                        return

            # Before we overwrite current_fileinfo make sure to OR the flags together.
            # This is done here and above to ensure that once a file is marked by a service
            # as safe for a display as a section image (or use as supplementary file) further
            # handling of this file, such as extraction or resubmission, won't remove this marking.
            fileinfo['is_section_image'] |= current_fileinfo.get('is_section_image', False)
            fileinfo['is_supplementary'] |= current_fileinfo.get('is_supplementary', False)

            # Add new fileinfo to current from database
            current_fileinfo.update(fileinfo)

            # Update expiry time
            current_expiry = current_fileinfo.get('expiry_ts', expiry)
            if current_expiry and expiry:
                current_fileinfo['expiry_ts'] = max(current_expiry, expiry)
            else:
                current_fileinfo['expiry_ts'] = None

            # Update seen counters
            now = now_as_iso()
            current_fileinfo['seen'] = seen = current_fileinfo.get('seen', {})
            seen['count'] = seen.get('count', 0) + 1
            seen['last'] = now
            seen['first'] = seen.get('first', now)

            # Update Classification
            current_fileinfo['classification'] = classification

            try:
                self.file.save(sha256, current_fileinfo, version=version)
                return
            except VersionConflictException as vce:
                log.info(f"Retrying save or freshen due to version conflict: {str(vce)}")









class MetadataValidator:
    """
    Type mismatched metadata recived by ingestion can cause us to suffer
    errors in ingester when it goes to save the submission.

    This class aims to limit those errors by offering limited validation
    at the time of the API call, letting the user get a reasonable error instead.
    """

    def __init__(self, datastore: AssemblylineDatastore, meta_suggestions: Hash) -> None:
        self.datastore = datastore
        self.meta_suggestions = meta_suggestions
        self.metadata = forge.CachedObject(self.get_metadata, refresh=60 * 20)

    def get_metadata(self) -> dict[str, dict[str, Any]]:
        """Fetch the type mapping for submission metadata."""
        pass

    def check_metadata(self, metadata: dict[str, Any],
                       validation_scheme: dict[str, Metadata] = None,
                       strict: bool = False,
                       skip_elastic_fields: bool = False) -> Optional[Tuple[str, str]]:
        """
        Check if the type of every metedata field for obvious errors.

        This isn't meant to be comprehensive, just to cover the types that most frequently
        cause issues for us.

        Return a tuple of (key name, error message) if any problems are detected.
        """
        pass
