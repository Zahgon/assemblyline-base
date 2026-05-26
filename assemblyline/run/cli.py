#!/usr/bin/env python
# coding=utf-8

import cmd
import inspect
import io
import multiprocessing
import os
import re
import shutil
import signal
import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from tempfile import gettempdir

import datemath
import yaml

from assemblyline.common import forge
from assemblyline.common import log as al_log
from assemblyline.common.backupmanager import DistributedBackup
from assemblyline.common.cleanup_filestore import cleanup_filestore
from assemblyline.common.dict_utils import flatten
from assemblyline.common.isotime import epoch_to_iso
from assemblyline.common.security import generate_random_secret, get_totp_token
from assemblyline.common.uid import get_random_id
from assemblyline.common.version import FRAMEWORK_VERSION, SYSTEM_VERSION
from assemblyline.filestore import create_transport
from assemblyline.odm.models.signature import RULE_STATUSES
from assemblyline.remote.datatypes.hash import ExpiringHash

warnings.filterwarnings("ignore")

config = forge.get_config()
config.logging.log_to_console = False
al_log.init_logging('cli')

PROCESSES_COUNT = 50
COUNT_INCREMENT = 500
DATASTORE = None
t_count = 0
t_last = time.time()


class NullLogger(object):
    @staticmethod
    def info(msg, *args, **kwargs):
        pass

    @staticmethod
    def warning(msg, *args, **kwargs):
        pass

    @staticmethod
    def warn(msg, *args, **kwargs):
        pass

    @staticmethod
    def error(msg, *args, **kwargs):
        pass

    @staticmethod
    def exception(msg, *args, **kwargs):
        pass


class IndentedPrintLogger():
    @staticmethod
    def info(msg, end=None):
        print(f"    {msg}", end=end)

    @staticmethod
    def warning(msg, end=None):
        print(f"    [W] {msg}", end=end)

    @staticmethod
    def warn(msg, end=None):
        print(f"    [W] {msg}", end=end)

    @staticmethod
    def error(msg, end=None):
        print(f"    [E] {msg}", end=end)

    @staticmethod
    def exception(msg, end=None):
        print(f"    [EX] {msg}", end=end)








# noinspection PyMethodMayBeStatic,PyProtectedMember,PyBroadException
class ALCommandLineInterface(cmd.Cmd):  # pylint:disable=R0904

    def __init__(self, show_prompt=True, logger_class=al_log.PrintLogger):
        cmd.Cmd.__init__(self)
        self.logger = logger_class()
        self.prompt = ""
        self.intro = ""
        self.datastore = forge.get_datastore(archive_access=True)
        self.config = forge.get_config()
        if show_prompt:
            self._update_context()
        self._platform = sys.platform
        self._cmd_lex = None


    def _compile_cmd_lex(self):
        """Compiles regular expression for for command-line splitting.
        For use with subprocess, for argv injection etc. Using fast REGEX.

        self._platform: auto from current platform;
                        'win32' = Windows/CMD
                        'linux', etc. = POSIX
        """
        pass

    def _parse_args(self, s):
        """Multi-platform variant of shlex.split() for command-line splitting.
        For use with subprocess, for argv injection etc. Using fast compiled class REGEX.
        """
        pass

    def _get_completion_list(self, text, line, collection_name,
                             valid_actions=None, terminal_actions=None, multiple_actions=None):
        """
        Helper for command completion for subcommands that take no arguments, take one argument,
        or multiple arguments of the same type.
        """
        pass


    #
    # Exit actions
    #
    def do_exit(self, arg):
        """Quits the CLI"""
        pass

    def do_quit(self, arg):
        """Quits the CLI"""
        pass

    #
    # Backup actions
    #
    def do_backup(self, args):
        """
        Backup the database content to a set of json files

        Usage:
            backup <destination_folder>
                   <destination_folder> <index_name> [follow] [force] <query>

        Parameters:
            <destination_folder> Path to the destination folder [required]

            <index_name>         Name of the index to backup [required in backup by query]

            follow               Follow IDs to backup more then the specified index
                                 [optional, only used in backup by query]

            force                Automatically perform backup without asking for confirmation
                                 [optional, only used in backup by query]

            <query>              Query that the data need to match
                                 [optional, only used in backup by query]

        Examples:
            # Create a backup of the system indices
            backup /tmp/backup_folder

            # Created a backup of all alerts
            backup /tmp/alerts_backup alert "*:*"
        """
        pass

    def do_restore(self, args):
        """
        Restore a backup created by the backup command

        Usage:
            restore <backup_directory>

        Parameters:
            <backup_directory> Path to the backup folder [required]

        Examples:
            restore /tmp/backup_folder
        """
        pass

    def do_delete(self, args):
        """
        Delete all data from a index that match a given query

        Usage:
            delete <index> [full] [force] <query>

        Parameters:
            <index>   Name of the index to delete from
            full      Follow IDs and remap classification
                      [Optional: Only work while deleting submissions]
            force     Automatically perform deletion without asking for confirmation [optional]
            <query>   Query to run to find the data to delete

        Examples:
            # Delete all submission for "user" with all associated results
            delete submission full "params.submitter:user"
        """
        pass

    def do_service(self, args):
        """
        Perform operation on the different services on the system

        Usage:
            service list
                    cleanup
                    show    <name>
                    disable <name>
                    enable  <name>
                    remove  <name>

        Actions:
            list      List all services on the system
            cleanup   Remove services incompatible with your version
                      and fix all service deltas
            disable   Disable the service in the system
            enable    Enable the service in the system
            remove    Remove the service from the system
            show      Show the service description

        Parameters:
            <name>   Name of the service to perform the action on

        Examples:
            # Show service 'Extract'
            service show Extract
        """
        pass

    def complete_service(self, text, line, begidx, endidx):
        """
        Command completion for the 'service' command
        """
        pass

    def do_signature(self, args):
        """
        Perform operation on a signature in the system

        Usage:
            signature change_status by_id    [force] <status_value> <id>
                      change_status by_query [force] <status_value> <query>
                      remove        <id>
                      show          <id>

        Actions:
            change_status  Change the status of a signature
            remove         Remove the signature from the system
            show           Show the signature description

        Parameters:
            <id>           ID of the signature to perform the action on
            <query>        Query to match the signature
            <status_value> New status value for the signature
            force          Automatically perform status change without asking for confirmation [optional]
            by_id          Use an ID to choose the signature
            by_query       Use a search query to choose the signatures

        Examples:
            # Change the status of all STAGING signatures to DEPLOYED
            signature change_status by_query DEPLOYED "meta.al_status:STAGING"
        """
        pass

    def do_user(self, args):
        """
        Perform operation on a user in the system

        Usage:
            user list
                 show        <uname>
                 disable     <uname>
                 enable      <uname>
                 set_admin   <uname>
                 unset_admin <uname>
                 remove      <uname>
                 set_otp     <uname>
                 unset_otp   <uname>
                 show_otp    <uname>

        Actions:
            list         List all the users
            show         Describe a user
            disable      Disable a user
            enable       Enable a user
            set_admin    Grant a user admin privileges
            unset_admin  Revoke a user's admin privileges
            remove       Remove a user
            set_otp      Generate a new random OTP secret key for user
            unset_otp    Remove OTP Secret Token
            show_otp     Show current OTP Token

        Parameters:
            <uname>      Username of the user to perform the action on


        Examples:
            # Disable user 'user'
            user disable user
        """
        pass

    def complete_user(self, text, line, begidx, endidx):
        """
        Command completion for the 'user' command
        """
        pass

    def do_index(self, args):
        """
        Perform operations on the database index.

        ** Do not use these operations unless you absolutely have to as they may slow down
           considerably your system and some of these operations may result in dataloss if
           something went wrong in the middle of it.

        Usage:
            index commit               [<safe>] [<index>]
                  reindex              [<safe>] [<index>]
                  fix_replicas         [<safe>] [<index>]
                  fix_shards           [<safe>] [<index>]
                  restore_old_archive  [<cleanup>] [<index>]

        Actions:
            commit               Force datastore to commit the specified index
            reindex              Force a reindex of the sepcified index
                                    ** This operation is really slow because it re-index all documents
            fix_replicas         Fix replica count on specified indices
            fix_shards           Fix sharding on specified indices
                                    ** This operation can be slow and will prevent data from being written
                                       the cluster while it is hapenning.
            restore_old_archive  Restaure all documents from the old archiving method into the hot index

        Parameters:
            <safe>       Does not validate the model. This can incur possible dataloss if used so we recommend creating a backup. [optional]
            <cleanup>    After restoring the data, remove old indices (restore_old_archive only) [optional]
            <index>      index to do the operation on [optional]


        Examples:
            # Force commit on file index
            index commit file
            # Force commit on all index
            index commit
        """
        pass

    def do_clone(self, args):
        """
        Perform clone operations on the database index. This can be used for
        in place backups as an alternative to snapshot based backups.

        ** Be aware that these operations will apply a write lock when cloning from
           a system index and ENTIRELY ERASE THE CURRENT CONTENT when cloning to.

        Usage:
            clone <index> to <backup_name>
                  <index> from <backup_name>

        Actions:
            <index> to <backup>     Given a name <backup> that doesn't already exist
                                    clone the system index <index> into a new index with that name.
            <index> from <backup>   Given a name <backup> of an index created by the `to` varient
                                    of this command wipe the current <index> and replace it with a
                                    clone of the data stored at <backup>.

        Parameters:
            <index>         system index to do the operation on
            <backup_name>   other index to do the operation on

        """
        pass

    def do_wipe(self, args):
        """
        Wipe all data from one or many indices

        DO NOT USE ON PRODUCTION SYSTEM

        Usage:
            wipe index <index_name>
                 non_system
                 submission_data

        Actions:
            index           Single index wipe mode
            non_system       Delete all data from:
                                 alert
                                 emptyresult
                                 error
                                 file
                                 filescore
                                 result
                                 submission
                                 workflow
            submission_data  Delete all data from:
                                 emptyresult
                                 error
                                 file
                                 filescore
                                 result
                                 submission

        Parameters:
            <index_name>  Name of the index to wipe

        Examples:
            # Wipe all files
            wipe index file
        """
        pass

    def do_data_reset(self, args):
        """
        Completely resets the database. Does a backup of the system data, wipe every indices then
        restores the backup.

        DO NOT USE ON PRODUCTION SYSTEM

        Usage:
            data_reset [full]

        Parameters:
            full   Does not just wipe the system index, also wipe all submissions and results

        Examples:
            # Reset the database
            data_reset full
        """
        pass

    def do_ui(self, args):
        """
        Perform UI related operations

        Usage:
            ui show_sessions [username]
            ui clear_sessions [username]

        actions:
            show_sessions      show all active sessions
            clear_sessions     Removes all active sessions

        Parameters:
            username           User use to filter sessions
                               [optional]

        Examples:
            # Clear sessions for user bob
            ui clear_sessions bob

            # Show all current sessions
            ui show_sessions
        """
        pass

    def do_filestore(self, args):
        """
        Perform filestore related operations

        Usage:
            filestore gc

        actions:
            gc      Try to find and erase filestore entries that shouldn't be there

        """
        pass

    def do_expiry(self, args):
        """
        Operations related to the data expiry system.

        Usage:
            expiry fix [index]

        actions:
            fix      Try to correct corrupted expiry values on the given index or "all".

        """
        pass






if __name__ == '__main__':
    try:
        shell_main()
    except KeyboardInterrupt:
        exit()
