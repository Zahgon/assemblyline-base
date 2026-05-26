from __future__ import annotations

import base64
import json
import logging
import re
import time
import typing
import warnings
from copy import deepcopy
from datetime import datetime
from enum import Enum
from os import environ
from typing import Any, Dict, Generic, Optional, TypeVar, Union

import elasticsearch
import elasticsearch.helpers
from datemath import dm
from datemath.helpers import DateMathException

from assemblyline import odm
from assemblyline.common.dict_utils import recursive_update
from assemblyline.common.isotime import now_as_iso
from assemblyline.datastore.bulk import ElasticBulkPlan
from assemblyline.datastore.exceptions import (
    ArchiveDisabled,
    DataStoreException,
    MultiKeyError,
    SearchException,
    VersionConflictException,
)
from assemblyline.datastore.support.build import back_mapping, build_mapping
from assemblyline.datastore.support.schemas import (
    default_dynamic_strings,
    default_dynamic_templates,
    default_index,
    default_mapping,
)
from assemblyline.odm.base import (
    BANNED_FIELDS,
    ClassificationObject,
    Integer,
    Keyword,
    List,
    Mapping,
    Model,
    _Field,
)

if typing.TYPE_CHECKING:
    from .store import ESStore


log = logging.getLogger('assemblyline.datastore')
ModelType = TypeVar('ModelType', bound=Model)
write_block_settings = {"index.blocks.write": True}
write_unblock_settings = {"index.blocks.write": None}

# A token value to represent a document not existing. Its a string to match the
# type used for version values. Any string will do as long as it never matches
# a real version string.
CREATE_TOKEN = 'create'


def _strip_lists(model, data):
    """Elasticsearch returns everything as lists, regardless of whether
    we want the field to be multi-valued or not. This method uses the model's
    knowlage of what should or should not have multiple values to fix the data.
    """
    fields = model.fields()
    out = {}
    for key, value in odm.flat_to_nested(data).items():
        doc_type = fields.get(key, fields.get('', model))
        # TODO: While we strip lists we don't want to know that the field is optional but we want to know what
        #       type of optional field that is. The following two lines of code change the doc_type to the
        #       child_type of the field. (Should model.fields() actually do that for us instead?)
        if isinstance(doc_type, odm.Optional):
            doc_type = doc_type.child_type

        if isinstance(doc_type, odm.List):
            out[key] = value
        elif isinstance(doc_type, odm.Compound) or isinstance(doc_type, odm.Mapping):
            out[key] = _strip_lists(doc_type.child_type, value)
        elif isinstance(value, list):
            out[key] = value[0]
        else:
            out[key] = value
    return out




def parse_sort(sort, ret_list=True):
    """
    This function tries to do two things at once:
        - convert AL sort syntax to elastic,
        - convert any sorts on the key _id to id
    """
    if sort is None:
        return sort

    if isinstance(sort, list):
        return [parse_sort(row, ret_list=False) for row in sort]
    elif isinstance(sort, dict):
        return {('id' if key == '_id' else key): value for key, value in sort.items()}
    elif "," in sort:
        return [parse_sort(row.strip(), ret_list=False) for row in sort.split(',')]

    parts = sort.split(' ')
    if len(parts) == 1:
        if parts == '_id':
            if ret_list:
                return ['id']
            return 'id'
        if ret_list:
            return [parts]
        return parts
    elif len(parts) == 2:
        if parts[1] not in ['asc', 'desc']:
            raise SearchException('Unknown sort parameter ' + sort)
        if parts[0] == '_id':
            if ret_list:
                return [{'id': parts[1]}]
            return {'id': parts[1]}
        if ret_list:
            return [{parts[0]: parts[1]}]
        return {parts[0]: parts[1]}
    raise SearchException('Unknown sort parameter ' + sort)


class Index (Enum):
    HOT = 1
    ARCHIVE = 2
    HOT_AND_ARCHIVE = 3


class ESCollection(Generic[ModelType]):
    DEFAULT_ROW_SIZE = 25
    DEFAULT_SEARCH_FIELD = '__text__'
    DEFAULT_SORT = [{'_id': 'asc'}]
    FIELD_SANITIZER = re.compile("^[a-z][a-z0-9_\\-.]+$")
    MAX_GROUP_LIMIT = 10
    MAX_HISTOGRAM_STEPS = 100
    MAX_RETRY_BACKOFF = 10
    MAX_SEARCH_ROWS = 500
    MAX_FACET_SIZE = 100
    RETRY_NORMAL = 1
    RETRY_NONE = 0
    RETRY_INFINITY = -1
    KEEP_ALIVE = "5m"
    UPDATE_SET = "SET"
    UPDATE_INC = "INC"
    UPDATE_DEC = "DEC"
    UPDATE_MAX = "MAX"
    UPDATE_MIN = "MIN"
    UPDATE_APPEND = "APPEND"
    UPDATE_APPEND_IF_MISSING = "APPEND_IF_MISSING"
    UPDATE_PREPEND = "PREPEND"
    UPDATE_PREPEND_IF_MISSING = "PREPEND_IF_MISSING"
    UPDATE_REMOVE = "REMOVE"
    UPDATE_DELETE = "DELETE"
    UPDATE_OPERATIONS = [
        UPDATE_APPEND,
        UPDATE_APPEND_IF_MISSING,
        UPDATE_DEC,
        UPDATE_INC,
        UPDATE_MAX,
        UPDATE_MIN,
        UPDATE_PREPEND,
        UPDATE_PREPEND_IF_MISSING,
        UPDATE_REMOVE,
        UPDATE_SET,
        UPDATE_DELETE,
    ]
    DEFAULT_SEARCH_VALUES: dict[str, typing.Any] = {
        'timeout': None,
        'field_list': None,
        'facet_active': False,
        'facet_mincount': 1,
        'facet_size': 10,
        "facet_include": None,
        'facet_fields': [],
        'stats_active': False,
        'stats_fields': [],
        'field_script': None,
        'filters': [],
        'group_active': False,
        'group_field': None,
        'group_sort': None,
        'group_limit': 1,
        'histogram_active': False,
        'histogram_field': None,
        'histogram_type': None,
        'histogram_gap': None,
        'histogram_mincount': 1,
        'histogram_start': None,
        'histogram_end': None,
        'start': 0,
        'rows': DEFAULT_ROW_SIZE,
        'query': "*",
        'sort': DEFAULT_SORT,
        'df': None,
        'script_fields': []
    }

    def __init__(self, datastore: ESStore, name, model_class=None, validate=True, archive_alernate_dtl=0):
        self.replicas = environ.get(f"ELASTIC_{name.upper()}_REPLICAS", environ.get('ELASTIC_DEFAULT_REPLICAS', 0))
        self.shards = environ.get(f"ELASTIC_{name.upper()}_SHARDS", environ.get('ELASTIC_DEFAULT_SHARDS', 1))
        self.archive_replicas = environ.get(f"ELASTIC_{name.upper()}_ARCHIVE_REPLICAS", self.replicas)
        self.archive_shards = environ.get(f"ELASTIC_{name.upper()}_ARCHIVE_SHARDS", self.shards)

        self.datastore = datastore
        self.name = name
        self.index_name = f"{name}_hot"

        # Initialize archive
        self.archive_name = None
        self.index_archive_name = None
        if name in datastore.archive_indices:
            self.archive_name = f"{name}-ma"
            self.index_archive_name = f"{name}-ma_hot"

        self.model_class = model_class
        self.validate = validate
        self.archive_alernate_dtl = archive_alernate_dtl

        self._ensure_collection()

        self.stored_fields = {}
        if model_class:
            for name, field in model_class.flat_fields().items():
                if field.store:
                    self.stored_fields[name] = field

    def is_archive_index(self, index) -> bool:
        return bool(self.archive_name and index.startswith(self.archive_name))

    def get_index_list(self, index_type):
        # Default value
        if index_type is None:
            # If has an archive: hot + archive
            if self.archive_name and self.datastore.archive_access:
                return [self.name, self.archive_name]
            # Otherwise just hot
            return [self.name]

        # If specified index is HOT
        elif index_type == Index.HOT:
            return [self.name]

        # If only archive asked
        elif index_type == Index.ARCHIVE:
            # Crash if index has no archive
            if not self.archive_name:
                raise ArchiveDisabled(f"Index {self.name.upper()} does not have an archive")

            # Crash if no archive access
            if not self.datastore.archive_access:
                raise ArchiveDisabled(
                    "Trying to get access to the archive on a datastore where archive_access is disabled")

            # Return only archive index
            return [self.archive_name]
        else:
            # Crash if no archive access
            if not self.datastore.archive_access:
                raise ArchiveDisabled(
                    "Trying to get access to the archive on a datastore where archive_access is disabled")

            # Return HOT if asked for both but only has HOT
            if not self.archive_name:
                return [self.name]

            # Otherwise return hot and archive indices
            return [self.name, self.archive_name]

    def get_joined_index(self, index_type):
        return ",".join(self.get_index_list(index_type))

    def scan_with_search_after(self, query, sort=None, source=None, index=None, keep_alive=KEEP_ALIVE, size=1000,
                               timeout=None):
        if index is None:
            index = self.name
        if not sort:
            sort = []

        # Generate the point in time
        pit = {'id': self.with_retries(self.datastore.client.open_point_in_time,
                                       index=index, keep_alive=keep_alive)['id'],
               'keep_alive': keep_alive}

        # Add tie_breaker sort using _shard_doc ID
        sort.append({"_shard_doc": "desc"})

        # initial search
        resp = self.with_retries(self.datastore.client.search, query=query, pit=pit,
                                 size=size, timeout=timeout, sort=sort, _source=source)
        try:
            while resp["hits"]["hits"]:
                search_after = resp['hits']['hits'][-1]['sort']
                for hit in resp["hits"]["hits"]:
                    yield hit

                resp = self.with_retries(self.datastore.client.search, query=query, pit=pit,
                                         size=size, timeout=timeout, sort=sort, _source=source,
                                         search_after=search_after)

        finally:
            try:
                self.with_retries(self.datastore.client.close_point_in_time, id=pit['id'])
            except elasticsearch.exceptions.NotFoundError:
                pass

    def with_retries(self, func, *args, **kwargs):
        """
        This function performs the passed function with the given args and kwargs and reconnect if it fails

        :return: return the output of the function passed
        """
        retries = 0
        while True:
            try:
                return self.datastore.with_retries(func, *args, **kwargs)
            except elasticsearch.exceptions.NotFoundError as e:
                if "index_not_found_exception" in str(e):
                    time.sleep(min(retries, self.MAX_RETRY_BACKOFF))
                    log.debug("The index does not exist. Trying to recreate it...")
                    self._ensure_collection()
                    retries += 1
                else:
                    raise

    @staticmethod
    def _normalize_output(data_output):
        if "__non_doc_raw__" in data_output:
            return data_output['__non_doc_raw__']
        data_output.pop('id', None)
        return data_output


    def _wait_for_status(self, index, min_status='yellow'):
        status_ok = False
        while not status_ok:
            try:
                res = self.datastore.client.cluster.health(index=index, timeout='5s', wait_for_status=min_status)
                status_ok = not res['timed_out']
            except elasticsearch.exceptions.TransportError as e:
                err_code, _, _ = e.args
                if err_code == 408 or err_code == '408':
                    log.warning(f"Waiting for index {index} to get to status {min_status}...")
                    pass
                else:
                    raise
            except elasticsearch.ApiError as err:
                if err.meta.status == 408:
                    log.warning(f"Waiting for index {index} to get to status {min_status}...")
                    pass
                else:
                    raise

    def _safe_index_copy(self, copy_function, src, target, settings=None, min_status='yellow'):
        ret = copy_function(index=src, target=target, settings=settings, timeout='60s')
        if not ret['acknowledged']:
            raise DataStoreException(f"Failed to create index {target} from {src}.")

        self._wait_for_status(target, min_status=min_status)



    def restore_old_archive(self, delete_after=False):
        """
        This function moves documents that were previously in the old archiving system back to the hot index

        :param delete_after: Delete everything related to the old archive when the data move is complete
        :return: Number documents restaured
        """
        pass

    def archive(self, key, delete_after=False, allow_missing=False, use_alternate_dtl=False):
        """
        Copy/Move a single document into the archive and return the document that was archived.

        :param key: ID of the document to copy or move to the archive
        :param allow_missing: If True, does not crash if the document you are trying to archive is missing
        :param delete_after: Delete the document from hot storage after archive
        """
        pass

    def bulk(self, operations):
        """
        Receives a bulk plan and executes the plan.

        :return: Results of the bulk operation
        """
        pass

    def get_bulk_plan(self, index_type=None):
        """
        Creates a BulkPlan tailored for the current datastore

        :param index_type: Type of indices to target
        :return: The BulkPlan object
        """
        pass

    def commit(self, index_type=None):
        """
        This function should be overloaded to perform a commit of the index data of all the different hosts
        specified in self.datastore.hosts.

        :param index_type: Type of indices to target
        :return: Should return True of the commit was successful on all hosts
        """
        for index in self.get_index_list(index_type):
            self.with_retries(self.datastore.client.indices.refresh, index=index)
            self.with_retries(self.datastore.client.indices.clear_cache, index=index)
        return True

    def fix_replicas(self, index_type=None):
        """
        This function should be overloaded to fix the replica configuration of the index of all the different hosts
        specified in self.datastore.hosts.

        :param index_type: Type of indices to target
        :return: Should return True of the fix was successful on all hosts
        """
        pass

    def fix_shards(self, logger=None, index_type=None):
        """
        This function should be overloaded to fix the shard configuration of the index of all the different hosts
        specified in self.datastore.hosts.

        :param index_type: Type of indices to target
        :return: Should return True of the fix was successful on all hosts
        """
        pass

    def clone_index_to(self, destination_name: str, index_type: Optional[Index] = None):
        """Copy the data from the current index into a backup that does not exist."""
        pass

    def clone_index_from(self, backup_name: str, index_type: Optional[Index] = None):
        """Overwrite this index from a backup."""
        pass

    def reindex(self, index_type=None):
        """
        This function triggers a reindex of the current index, this should almost never be used because:
            1. There is no crash recovery
            2. Even if the system is still accessible during that time the data is partially accessible

        :param index_type: Type of indices to target
        :return: Returns a list of the index process results from elasticsearch
        """
        pass

    def multiexists(self, key_list, index_type=None):
        """
        With a list of keys, check if all those keys exists in the specified indices

        :param index_type: Type of indices to target
        :param key_list: list of keys to check if exists
        :return: dictionary with the exists result of all original keys
        """
        pass

    def multiget(self, key_list, as_dictionary=True, as_obj=True, error_on_missing=True, index_type=None):
        """
        Get a list of documents from the datastore and make sure they are normalized using
        the model class

        :param index_type: Type of indices to target
        :param error_on_missing: Should it raise a key error when keys are missing
        :param as_dictionary: Return a disctionary of items or a list
        :param as_obj: Return objects or not
        :param key_list: list of keys of documents to get
        :return: list of instances of the model class
        """
        index_list = self.get_index_list(index_type)

        def add_to_output(data_output, data_id):
            if "__non_doc_raw__" in data_output:
                if as_dictionary:
                    out[data_id] = data_output['__non_doc_raw__']
                else:
                    out.append(data_output['__non_doc_raw__'])
            else:
                data_output.pop('id', None)
                if as_dictionary:
                    out[data_id] = self.normalize(data_output, as_obj=as_obj)
                else:
                    out.append(self.normalize(data_output, as_obj=as_obj))

        if as_dictionary:
            out = {}
        else:
            out = []

        for index in index_list:
            if not key_list:
                break

            data = self.with_retries(self.datastore.client.mget, ids=key_list, index=index)

            for row in data.get('docs', []):
                if 'found' in row and not row['found']:
                    continue

                try:
                    key_list.remove(row['_id'])

                    # If this index has an archive, check is the document was found in it.
                    if self.archive_name:
                        row['_source']['from_archive'] = self.is_archive_index(index)

                    add_to_output(row['_source'], row['_id'])
                except ValueError:
                    log.error(f'MGet returned multiple documents for id: {row["_id"]}')
                except KeyError:
                    log.error(f'MGet returned a document without any data {row["_id"]}')

        if key_list and error_on_missing:
            raise MultiKeyError(key_list, out)

        return out

    def normalize(self, data, as_obj=True) -> Union[ModelType, Dict[str, Any], None]:
        """
        Normalize the data using the model class

        :param as_obj: Return an object instead of a dictionary
        :param data: data to normalize
        :return: instance of the model class
        """
        if as_obj and data is not None and self.model_class and not isinstance(data, self.model_class):
            return self.model_class(data)

        if isinstance(data, dict):
            data = {k: v for k, v in data.items() if k not in BANNED_FIELDS}

        return data

    def exists(self, key: str, index_type: typing.Optional[Index] = None) -> bool:
        """
        Check if a document exists in the datastore.

        :param index_type: Type of indices to target
        :param key: key of the document to get from the datastore
        :return: true/false depending if the document exists or not
        """
        index_list = self.get_index_list(index_type)
        found = False

        for index in index_list:
            found = self.with_retries(self.datastore.client.exists, index=index, id=key, _source=False)
            if found:
                break

        return found

    def _get(self, key, retries, index_type=None, version=False):
        """
        Versioned get-save for atomic update has three paths:
            1. Document doesn't exist at all. Create token will be returned for version.
               This way only the first query to try and create the document will succeed.
            2. Document exists. A version string with the info needed to do a versioned save is returned.

        The create token is needed to differentiate between "I'm saving a new
        document non-atomic (version=None)" and "I'm saving a new document
        atomically (version=CREATE_TOKEN)".
        """
        index_list = self.get_index_list(index_type)

        if retries is None:
            retries = self.RETRY_NONE

        done = False
        while not done:
            for index in index_list:
                try:
                    doc = self.with_retries(self.datastore.client.get, index=index, id=key)

                    # If this index has an archive, check is the document was found in it.
                    if self.archive_name:
                        doc['_source']['from_archive'] = self.is_archive_index(index)

                    if version:
                        return self._normalize_output(doc['_source']), f"{doc['_seq_no']}---{doc['_primary_term']}"
                    return self._normalize_output(doc['_source'])
                except elasticsearch.exceptions.NotFoundError:
                    pass

            if retries > 0:
                time.sleep(0.05)
                retries -= 1
            elif retries < 0:
                time.sleep(0.05)
            else:
                done = True

        if version:
            return None, CREATE_TOKEN
        return None

    @typing.overload
    def get(self, key: str, as_obj: typing.Literal[True] = True, index_type: typing.Optional[Index] = None,
            version=False) -> typing.Optional[ModelType]:
        ...

    @typing.overload
    def get(self, key: str, as_obj: typing.Literal[False], index_type: typing.Optional[Index] = None,
            version=False) -> typing.Optional[dict]:
        ...

    def get(self, key, as_obj=True, index_type=None, version=False):
        """
        Get a document from the datastore, retry a few times if not found and normalize the
        document with the model provided with the collection.

        This is the normal way to get data of the system.

        :param index_type: Type of indices to target
        :param as_obj: Should the data be returned as an ODM object
        :param key: key of the document to get from the datastore
        :param version: should the version number be returned by the call
        :return: an instance of the model class loaded with the document data
        """
        data = self._get(key, self.RETRY_NORMAL, index_type=index_type, version=version)
        if version:
            data, version = data
            return self.normalize(data, as_obj=as_obj), version
        return self.normalize(data, as_obj=as_obj)

    @typing.overload
    def get_if_exists(self, key: str, as_obj: typing.Literal[True] = True, index_type: typing.Optional[Index] = None,
                      version=False) -> typing.Optional[ModelType]:
        ...

    @typing.overload
    def get_if_exists(self, key: str, as_obj: typing.Literal[False], index_type: typing.Optional[Index] = None,
                      version=False) -> typing.Optional[dict]:
        ...

    def get_if_exists(self, key, as_obj=True, index_type=None, version=False):
        """
        Get a document from the datastore but do not retry if not found.

        Use this more in caching scenarios because eventually consistent database may lead
        to have document reported has missing even if they exist.

        :param index_type: Type of indices to target
        :param as_obj: Should the data be returned as an ODM object
        :param key: key of the document to get from the datastore
        :param version: should the version number be returned by the call
        :return: an instance of the model class loaded with the document data
        """
        data = self._get(key, self.RETRY_NONE, index_type=index_type, version=version)
        if version:
            data, version = data
            return self.normalize(data, as_obj=as_obj), version
        return self.normalize(data, as_obj=as_obj)

    def require(self, key, as_obj=True, index_type=None, version=False) -> Union[Dict[str, Any], ModelType]:
        """
        Get a document from the datastore and retry forever because we know for sure
        that this document should exist. If it does not right now, this will wait for the
        document to show up in the datastore.

        :param index_type: Type of indices to target
        :param as_obj: Should the data be returned as an ODM object
        :param key: key of the document to get from the datastore
        :param version: should the version number be returned by the call
        :return: an instance of the model class loaded with the document data
        """
        pass

    def save(self, key, data, version=None, index_type=Index.HOT, refresh=None):
        """
        Save a to document to the datastore using the key as its document id.

        The document data will be normalized before being saved in the datastore.

        :param index_type: Type of indices to target
        :param key: ID of the document to save
        :param data: raw data or instance of the model class to save as the document
        :param version: version of the document to save over, if the version check fails this will raise an exception
        :return: True if the document was saved properly
        """
        if " " in key:
            raise DataStoreException(f'You are not allowed to use spaces in datastore keys: "{key}"')

        data = self.normalize(data)

        if self.model_class:
            saved_data = data.as_primitives(hidden_fields=True)
        else:
            if not isinstance(data, dict):
                saved_data = {'__non_doc_raw__': data}
            else:
                saved_data = deepcopy(data)

        saved_data['id'] = key
        operation = 'index'
        seq_no = None
        primary_term = None

        if version == CREATE_TOKEN:
            operation = 'create'
        elif version:
            seq_no, primary_term = version.split('---')

        index_list = self.get_index_list(index_type)
        for index in index_list:
            self.with_retries(
                self.datastore.client.index,
                index=index,
                id=key,
                document=json.dumps(saved_data),
                op_type=operation,
                if_seq_no=seq_no,
                if_primary_term=primary_term,
                raise_conflicts=True,
                refresh=refresh,
            )

        return True

    def delete(self, key, index_type=None):
        """
        This function should delete the underlying document referenced by the key.
        It should return true if the document was in fact properly deleted.

        :param index_type: Type of indices to target
        :param key: id of the document to delete
        :return: True is delete successful
        """
        index_list = self.get_index_list(index_type)

        deleted = False
        for index in index_list:
            try:
                info = self.with_retries(self.datastore.client.delete, id=key, index=index)
                deleted |= info['result'] == 'deleted'
            except elasticsearch.NotFoundError:
                deleted = True

        return deleted

    def delete_by_query(self, query, sort=None, max_docs=None, index_type=None):
        """
        This function should delete the underlying documents referenced by the query.
        It should return true if the documents were in fact properly deleted.

        :param index_type: Type of indices to target
        :param sort: In which order to delete the documens
        :param max_docs: maximum number of documents to delete
        :param query: Query of the documents to download
        :return: True is delete successful
        """
        pass

    def _create_scripts_from_operations(self, operations):
        op_sources = []
        op_params = {}
        val_id = 0
        for op, doc_key, value in operations:
            if op == self.UPDATE_SET:
                op_sources.append(f"ctx._source.{doc_key} = params.value{val_id}")
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_DELETE:
                op_sources.append(f"ctx._source.{doc_key}.remove(params.value{val_id})")
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_APPEND:
                script = f"if (ctx._source.{doc_key} == null) " \
                         f"{{ctx._source.{doc_key} = new ArrayList()}} " \
                         f"ctx._source.{doc_key}.add(params.value{val_id})"
                op_sources.append(script)
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_APPEND_IF_MISSING:
                script = f"if (ctx._source.{doc_key} == null) " \
                         f"{{ctx._source.{doc_key} = new ArrayList()}} " \
                         f"if (ctx._source.{doc_key}.indexOf(params.value{val_id}) == -1) " \
                         f"{{ctx._source.{doc_key}.add(params.value{val_id})}}"
                op_sources.append(script)
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_PREPEND:
                op_sources.append(f"ctx._source.{doc_key}.add(0, params.value{val_id})")
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_PREPEND_IF_MISSING:
                script = f"if (ctx._source.{doc_key}.indexOf(params.value{val_id}) == -1) " \
                         f"{{ctx._source.{doc_key}.add(0, params.value{val_id})}}"
                op_sources.append(script)
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_REMOVE:
                script = f"if (ctx._source.{doc_key}.indexOf(params.value{val_id}) != -1) " \
                         f"{{ctx._source.{doc_key}.remove(ctx._source.{doc_key}.indexOf(params.value{val_id}))}}"
                op_sources.append(script)
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_INC:
                op_sources.append(f"ctx._source.{doc_key} += params.value{val_id}")
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_DEC:
                op_sources.append(f"ctx._source.{doc_key} -= params.value{val_id}")
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_MAX:
                script = f"if (ctx._source.{doc_key} == null || " \
                         f"ctx._source.{doc_key}.compareTo(params.value{val_id}) < 0) " \
                         f"{{ctx._source.{doc_key} = params.value{val_id}}}"
                op_sources.append(script)
                op_params[f'value{val_id}'] = value
            elif op == self.UPDATE_MIN:
                script = f"if (ctx._source.{doc_key} == null || " \
                         f"ctx._source.{doc_key}.compareTo(params.value{val_id}) > 0) " \
                         f"{{ctx._source.{doc_key} = params.value{val_id}}}"
                op_sources.append(script)
                op_params[f'value{val_id}'] = value

            val_id += 1

        joined_sources = """;\n""".join(op_sources)

        script = {
            "lang": "painless",
            "source": joined_sources.replace("};\n", "}\n"),
            "params": op_params
        }
        return script

    def _validate_operations(self, operations):
        """
        Validate the different operations received for a partial update

        TODO: When the field is of type Mapping, the validation/check only works for depth 1. A full recursive
              solution is needed to support multi-depth cases.

        :param operations: list of operation tuples
        :raises: DatastoreException if operation not valid
        """
        if self.model_class:
            fields = self.model_class.flat_fields(show_compound=True)
            if 'classification' in fields:
                fields.update({"__access_lvl__": Integer(),
                               "__access_req__": List(Keyword()),
                               "__access_grp1__": List(Keyword()),
                               "__access_grp2__": List(Keyword())})
        else:
            fields = None

        ret_ops = []
        for op, doc_key, value in operations:
            if op not in self.UPDATE_OPERATIONS:
                raise DataStoreException(f"Not a valid Update Operation: {op}")

            if fields is not None:
                prev_key = None
                if doc_key not in fields:
                    if '.' in doc_key:
                        prev_key = doc_key[:doc_key.rindex('.')]
                        if prev_key in fields and not isinstance(fields[prev_key], Mapping):
                            raise DataStoreException(f"Invalid field for model: {prev_key}")
                    else:
                        raise DataStoreException(f"Invalid field for model: {doc_key}")

                if prev_key:
                    field = fields[prev_key].child_type
                else:
                    field = fields[doc_key]

                if op in [self.UPDATE_APPEND, self.UPDATE_APPEND_IF_MISSING, self.UPDATE_PREPEND,
                          self.UPDATE_PREPEND_IF_MISSING, self.UPDATE_REMOVE]:
                    if not field.multivalued:
                        raise DataStoreException(f"Invalid operation for field {doc_key}: {op}")

                    try:
                        value = field.check(value)
                    except (ValueError, TypeError, AttributeError):
                        raise DataStoreException(f"Invalid value for field {doc_key}: {value}")

                elif op in [self.UPDATE_DEC, self.UPDATE_INC]:
                    try:
                        value = field.check(value)
                    except (ValueError, TypeError):
                        raise DataStoreException(f"Invalid value for field {doc_key}: {value}")

                elif op in [self.UPDATE_SET]:
                    try:
                        if field.multivalued and isinstance(value, list):
                            value = [field.check(v) for v in value]
                        else:
                            value = field.check(value)
                    except (ValueError, TypeError):
                        raise DataStoreException(f"Invalid value for field {doc_key}: {value}")

                if isinstance(value, Model):
                    value = value.as_primitives()
                elif isinstance(value, datetime):
                    value = value.isoformat()
                elif isinstance(value, ClassificationObject):
                    value = str(value)

            ret_ops.append((op, doc_key, value))

        return ret_ops

    def update(self, key, operations, index_type=Index.HOT, retry_on_conflict=None):
        """
        This function performs an atomic update on some fields from the
        underlying documents referenced by the id using a list of operations.

        Operations supported by the update function are the following:
        INTEGER ONLY: Increase and decreased value
        LISTS ONLY: Append and remove items
        ALL TYPES: Set value

        :param index_type: Type of indices to target
        :param key: ID of the document to modify
        :param operations: List of tuple of operations e.q. [(SET, document_key, operation_value), ...]
        :return: True is update successful
        """
        operations = self._validate_operations(operations)
        script = self._create_scripts_from_operations(operations)
        index_list = self.get_index_list(index_type)

        for index in index_list:
            try:
                res = self.with_retries(self.datastore.client.update, index=index, id=key,
                                        script=script, retry_on_conflict=retry_on_conflict)
                return res['result'] == "updated"
            except elasticsearch.NotFoundError:
                pass
            except Exception:
                return False

        return False

    def update_by_query(self, query, operations, filters=None, access_control=None, max_docs=None,
                        index_type=Index.HOT):
        """
        This function performs an atomic update on some fields from the
        underlying documents matching the query and the filters using a list of operations.

        Operations supported by the update function are the following:
        INTEGER ONLY: Increase and decreased value
        LISTS ONLY: Append and remove items
        ALL TYPES: Set value

        :param index_type: Type of indices to target
        :param access_control:
        :param filters: Filter queries to reduce the data
        :param query: Query to find the matching documents
        :param operations: List of tuple of operations e.q. [(SET, document_key, operation_value), ...]
        :return: True is update successful
        """
        pass

    def _format_output(self, result, fields=None, as_obj=True):
        # Getting search document data
        extra_fields = result.get('fields', {})
        source_data = result.pop('_source', None)

        for f in BANNED_FIELDS:
            source_data.pop(f, None)
        item_id = result['_id']

        # If this index has an archive, check is the document was found in it.
        if self.archive_name:
            source_data['from_archive'] = self.is_archive_index(result['_index'])

        if self.model_class:
            if not fields:
                fields = list(self.stored_fields.keys())
                fields.append('id')
            elif isinstance(fields, str):
                fields = fields.split(',')

            extra_fields = _strip_lists(self.model_class, extra_fields)
            if as_obj:
                for f in fields:
                    if f.startswith("_") and f in result:
                        extra_fields[f] = result[f]
                if '*' in fields:
                    fields = None
                return self.model_class(source_data, mask=fields, docid=item_id, extra_fields=extra_fields)
            else:
                source_data = recursive_update(source_data, extra_fields)
                if 'id' in fields:
                    source_data['id'] = item_id
                for f in fields:
                    if f.startswith("_") and f in result:
                        source_data[f] = result[f]
                return source_data

        if isinstance(fields, str):
            fields = fields

        if fields is None or '*' in fields or 'id' in fields:
            source_data['id'] = item_id

        if fields is None or '*' in fields:
            return source_data

        return {key: val for key, val in source_data.items() if key in fields}


    def search(self, query, offset=0, rows=None, sort=None, fl=None, timeout=None, filters=None, access_control=None,
               deep_paging_id=None, as_obj=True, index_type=Index.HOT, track_total_hits=None, key_space=None,
               script_fields=[]):
        """
        This function should perform a search through the datastore and return a
        search result object that consist on the following::

            {
                "offset": 0,      # Offset in the search index
                "rows": 25,       # Number of document returned per page
                "total": 123456,  # Total number of documents matching the query
                "items": [        # List of dictionary where each keys are one of
                    {             #   the field list parameter specified
                        fl[0]: value,
                        ...
                        fl[x]: value
                    }, ...]
            }

        :param script_fields: List of name/script tuple of fields to be evaluated at runtime
        :param track_total_hits: Return to total matching document count
        :param index_type: Type of indices to target
        :param deep_paging_id: ID of the next page during deep paging searches
        :param as_obj: Return objects instead of dictionaries
        :param query: lucene query to search for
        :param offset: offset at which you want the results to start at (paging)
        :param rows: number of items that the search function should return
        :param sort: field to sort the data with
        :param fl: list of fields to return from the search
        :param timeout: maximum time of execution
        :param filters: additional queries to run on the original query to reduce the scope
        :param key_space: IDs of documents for the query to limit the scope to these documents
        :param access_control: access control parameters to limit the scope of the query
        :return: a search result object
        """
        pass

    def stream_search(self, query, fl=None, filters=None, access_control=None,
                      item_buffer_size=200, as_obj=True, index_type=Index.HOT):
        """
        This function should perform a search through the datastore and stream
        all related results as a dictionary of key value pair where each keys
        are one of the field specified in the field list parameter.

        >>> # noinspection PyUnresolvedReferences
        >>> {
        >>>     fl[0]: value,
        >>>     ...
        >>>     fl[x]: value
        >>> }

        :param query: lucene query to search for
        :param fl: list of fields to return from the search
        :param filters: additional queries to run on the original query to reduce the scope
        :param access_control: access control parameters to run the query with
        :param item_buffer_size: number of items to buffer with each search call
        :param as_obj: Return objects instead of dictionaries
        :param index_type: Type of indices to target
        :return: a generator of dictionary of field list results
        """
        if item_buffer_size > 2000 or item_buffer_size < 50:
            raise SearchException("Variable item_buffer_size must be between 50 and 2000.")

        index = self.get_joined_index(index_type)

        if filters is None:
            filters = []
        elif isinstance(filters, str):
            filters = [filters]

        if access_control:
            filters.append(access_control)

        if fl:
            fl = fl.split(',')

        query_expression = {
            "bool": {
                "must": {
                    "query_string": {
                        "query": query,
                        "default_field": self.DEFAULT_SEARCH_FIELD
                    }
                },
                'filter': [{'query_string': {'query': ff}} for ff in filters]
            }
        }
        sort = parse_sort(self.datastore.DEFAULT_SORT)
        source = fl or list(self.stored_fields.keys())

        for value in self.scan_with_search_after(query=query_expression, sort=sort, source=source,
                                                 index=index, size=item_buffer_size):
            # Unpack the results, ensure the id is always set
            yield self._format_output(value, fl, as_obj=as_obj)

    def keys(self, access_control=None, index_type=Index.HOT):
        """
        This function streams the keys of all the documents of this collection.

        :param index_type: Type of indices to target
        :param access_control: access control parameter to limit the scope of the key scan
        :return: a generator of keys
        """
        for item in self.stream_search("id:*", fl='id', access_control=access_control, index_type=index_type):
            try:
                yield item.id
            except AttributeError:
                value = item['id']
                if isinstance(value, list):
                    for v in value:
                        yield v
                else:
                    yield value






    @staticmethod
    def _get_odm_type(ds_type: str):
        try:
            return back_mapping[ds_type].__name__.lower()
        except KeyError:
            return ds_type.lower()

    def fields(self, include_description=False) -> dict[str, dict[str, Any]]:
        """
        This function should return all the fields in the index with their types

        :return:
        """

        def flatten_fields(props):
            out = {}
            for name, value in props.items():
                if 'properties' in value:
                    for child, cprops in flatten_fields(value['properties']).items():
                        out[name + '.' + child] = cprops
                elif 'type' in value:
                    out[name] = value
                else:
                    raise ValueError("Unknown field data " + str(props))
            return out

        data = self.with_retries(self.datastore.client.indices.get, index=self.name)
        idx_name = list(data.keys())[0]
        properties = flatten_fields(data[idx_name]['mappings'].get('properties', {}))

        if self.model_class:
            model_fields = self.model_class.flat_fields()
        else:
            model_fields = {}

        collection_data = {}

        for p_name, p_val in properties.items():
            if p_name.startswith("_") or "//" in p_name:
                continue
            if not self.FIELD_SANITIZER.match(p_name):
                continue

            field_model = model_fields.get(p_name, None)
            f_type = self._get_odm_type(p_val.get('analyzer', None) or p_val['type'])
            collection_data[p_name] = {
                "default": self.DEFAULT_SEARCH_FIELD in p_val.get('copy_to', []),
                "indexed": p_val.get('index', p_val.get('enabled', True)),
                "list": field_model.multivalued if field_model else False,
                "stored": field_model.store if field_model else False,
                "type": f_type
            }
            if include_description:
                collection_data[p_name]['description'] = field_model.description if field_model else ''

        return collection_data

    def _get_index_settings(self, archive=False) -> dict:
        default_stub: dict = deepcopy(default_index)
        settings: dict = default_stub.pop('settings', {})

        if 'index' not in settings:
            settings['index'] = {}
        settings['index']['number_of_shards'] = self.shards if not archive else self.archive_shards
        settings['index']['number_of_replicas'] = self.replicas if not archive else self.archive_replicas
        return settings

    def _get_index_mappings(self) -> dict:
        """Build the mapping for an elasticsearch index representing this collection."""

        # Start with the defaults and overwrite with collection specific details as we can.
        mappings: dict = deepcopy(default_mapping)

        if self.model_class:
            mappings['properties'], mappings['dynamic_templates'] = build_mapping(self.model_class.fields().values())
            # Add a rule that adds the elasticsearch "ignore_above" parameter to strings as
            # the last rule in the dynamic templates so it only applies when no other rules match
            mappings['dynamic_templates'].append(default_dynamic_strings)
        else:
            mappings['dynamic_templates'] = deepcopy(default_dynamic_templates)

        # build_mapping adds 'refuse_all_implicit_mappings' when it wants to reject all further dynamic mappings
        # If this template is first, it means there are no dynamic templates. In that case we want to
        # set dynamic to strict in order to prevent any documents with fields not in the properties to be added
        if not mappings['dynamic_templates'] or 'refuse_all_implicit_mappings' in mappings['dynamic_templates'][0]:
            mappings['dynamic'] = "strict"

        # Add the ID field that all documents need to have
        mappings['properties']['id'] = {
            "store": True,
            "doc_values": True,
            "type": 'keyword',
            "copy_to": "__text__",
        }

        # Add the text field, which acts as our default search field.
        mappings['properties']['__text__'] = {
            "store": False,
            "type": 'text',
        }

        return mappings

    def __get_possible_fields(self, field):
        field_types = [field.__name__.lower()]
        if field.__bases__[0] != _Field:
            field_types.extend(self.__get_possible_fields(field.__bases__[0]))

        return field_types

    def _check_fields(self, target_model: Optional[odm.Model] = None):
        if not self.validate:
            return

        if target_model is None:
            if self.model_class:
                return self._check_fields(self.model_class)
            return

        fields = self.fields()
        model = target_model.flat_fields(skip_mappings=True)

        missing = set(model.keys()) - set(fields.keys())
        if missing:
            self._add_fields({key: model[key] for key in missing})

        matching = set(fields.keys()) & set(model.keys())
        for field_name in matching:
            if fields[field_name]['indexed'] != model[field_name].index and model[field_name].index:
                log.warning("Field %s of '%s' index should be indexed but is not.", field_name, self.name)

            possible_field_types = self.__get_possible_fields(model[field_name].__class__)

            if fields[field_name]['type'] not in possible_field_types:
                raise RuntimeError(f"Field {field_name} didn't have the expected store "
                                   f"type. [{fields[field_name]['type']} != "
                                   f"{model[field_name].__class__.__name__.lower()}]")

    def _ensure_collection(self):
        """
        This function should test if the collection that you are trying to access does indeed exist
        and should create it if it does not.

        :return:
        """
        for alias in self.get_index_list(None):
            index = f"{alias}_hot"
            # Create HOT index
            if not self.with_retries(self.datastore.client.indices.exists, index=alias):
                log.debug("Index %s does not exists. Creating it now...", alias.upper())
                try:
                    self.with_retries(self.datastore.client.indices.create, index=index,
                                      mappings=self._get_index_mappings(),
                                      settings=self._get_index_settings(archive=self.is_archive_index(index)))
                except elasticsearch.exceptions.RequestError as e:
                    if "resource_already_exists_exception" not in str(e):
                        raise
                    log.warning("Tried to create an index template that already exists: %s", alias.upper())

                self.with_retries(self.datastore.client.indices.put_alias, index=index, name=alias)
            elif not self.with_retries(self.datastore.client.indices.exists, index=index) and \
                    not self.with_retries(self.datastore.client.indices.exists_alias, name=alias):
                # Turn on write block
                self.with_retries(self.datastore.client.indices.put_settings,
                                  index=alias, settings=write_block_settings)

                # Create a copy on the result index
                self._safe_index_copy(self.datastore.client.indices.clone, alias, index)

                # Make the hot index the new clone
                actions = [{"add":  {"index": index, "alias": alias}}, {
                    "remove_index": {"index": alias}}]
                self.with_retries(self.datastore.client.indices.update_aliases, actions=actions)

                self.with_retries(self.datastore.client.indices.put_settings,
                                  index=alias, settings=write_unblock_settings)

        self._check_fields()

    def _add_fields(self, missing_fields: Dict):
        no_fix = []
        properties = {}
        for name, field in missing_fields.items():
            # Figure out the path of the field in the document, if the name is set in the field, it
            # is going to be duplicated in the path from missing_fields, so drop it
            prefix = name.split('.')
            if field.name:
                prefix = prefix[:-1]

            # Build the fields and templates for this new mapping
            sub_properties, sub_templates = build_mapping([field], prefix=prefix, allow_refuse_implicit=False)
            properties.update(sub_properties)
            if sub_templates:
                no_fix.append(name)

        # If we have collected any fields that we can't just blindly add, as they might conflict
        # with existing things, (we might have the refuse_all_implicit_mappings rule in place)
        # simply raise an exception
        if no_fix:
            raise ValueError(f"Can't update database mapping for {self.name}, "
                             f"couldn't safely amend mapping for {no_fix}")

        # If we got this far, the missing fields have been described in properties, upload them to the
        # server, and we should be able to move on.
        for index in self.get_index_list(None):
            self.with_retries(self.datastore.client.indices.put_mapping, index=index, properties=properties)

    def wipe(self, recreate=True, index_type=None):
        """
        This function should completely delete the collection

        NEVER USE THIS!

        :return:
        """

        for name in self.get_index_list(index_type):
            index = f"{name}_hot"
            log.debug("Wipe operation started for collection: %s" % name.upper())
            if self.with_retries(self.datastore.client.indices.exists, index=index):
                self.with_retries(self.datastore.client.indices.delete, index=index)

        if recreate:
            self._ensure_collection()
