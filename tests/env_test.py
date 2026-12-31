#
# Copyright 2013 The py-lmdb authors, all rights reserved.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted only as authorized by the OpenLDAP
# Public License.
#
# A copy of this license is available in the file LICENSE in the
# top-level directory of the distribution or, alternatively, at
# <http://www.OpenLDAP.org/license.html>.
#
# OpenLDAP is a registered trademark of the OpenLDAP Foundation.
#
# Individual files and/or contributed packages may be copyright by
# other parties and/or subject to additional restrictions.
#
# This work also contains materials derived from public sources.
#
# Additional information about OpenLDAP can be obtained at
# <http://www.openldap.org/>.
#

import os
import subprocess
import sys
import unittest
import weakref

import testlib
from testlib import B
from testlib import OCT
from testlib import INT_TYPES

import lmdb

# Whether we have the patch that allows env.copy* to take a txn
have_txn_patch = lmdb.version(subpatch=True)[3]

NO_READERS = str('(no active readers)\n')

try:
    PAGE_SIZE = os.sysconf(os.sysconf_names['SC_PAGE_SIZE'])
except (AttributeError, KeyError, OSError):
    PAGE_SIZE = 4096


class VersionTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_version(self):
        ver = lmdb.version()
        assert len(ver) == 3
        assert all(isinstance(i, INT_TYPES) for i in ver)
        assert all(i >= 0 for i in ver)

    def test_version_subpatch(self):
        ver = lmdb.version(subpatch=True)
        assert len(ver) == 4
        assert all(isinstance(i, INT_TYPES) for i in ver)
        assert all(i >= 0 for i in ver)

class OpenTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_bad_paths(self):
        self.assertRaises(Exception,
            lambda: lmdb.open('/doesnt/exist/at/all'))
        self.assertRaises(Exception,
            lambda: lmdb.open(testlib.temp_file()))

    def test_bytes_path(self):
        """A bytes path must work, including on reopen.

        Regression guard: the engine sniffer joined the incoming path with a
        str filename, which raises "Can't mix strings and bytes in path
        components" for bytes paths.  Reopen matters as much as create --
        the sniffer only reads an existing data file.
        """
        path = testlib.temp_dir().encode()
        env = lmdb.open(path)
        try:
            with env.begin(write=True) as txn:
                txn.put(B('a'), B('b'))
        finally:
            env.close()

        env = lmdb.open(path)
        testlib._cleanups.append(env.close)
        with env.begin() as txn:
            assert txn.get(B('a')) == B('b')

    def test_bytes_path_nosubdir(self):
        """As above, for subdir=False, where the path is the data file."""
        path = testlib.temp_file(create=False).encode()
        env = lmdb.open(path, subdir=False)
        try:
            with env.begin(write=True) as txn:
                txn.put(B('a'), B('b'))
        finally:
            env.close()

        env = lmdb.open(path, subdir=False)
        testlib._cleanups.append(env.close)
        with env.begin() as txn:
            assert txn.get(B('a')) == B('b')

    def test_ok_path(self):
        path, env = testlib.temp_env()
        assert os.path.exists(path)
        assert os.path.exists(os.path.join(path, 'data.mdb'))
        assert os.path.exists(os.path.join(path, 'lock.mdb'))
        assert env.path() == path

    def test_bad_size(self):
        self.assertRaises(OverflowError,
            lambda: testlib.temp_env(map_size=-123))

    def test_tiny_size(self):
        _, env = testlib.temp_env(map_size=10)
        def txn():
            with env.begin(write=True) as txn:
                txn.put(B('a'), B('a'))
        self.assertRaises(lmdb.MapFullError, txn)

    def test_subdir_false_junk(self):
        path = testlib.temp_file()
        fp = open(path, 'wb')
        fp.write(B('A' * 8192))
        fp.close()
        self.assertRaises(lmdb.InvalidError,
            lambda: lmdb.open(path, subdir=False))

    def test_subdir_false_ok(self):
        path = testlib.temp_file(create=False)
        _, env = testlib.temp_env(path, subdir=False)
        assert os.path.exists(path)
        assert os.path.isfile(path)
        assert os.path.isfile(path + '-lock')
        assert not env.flags()['subdir']

    def test_subdir_true_noexist_nocreate(self):
        path = testlib.temp_dir(create=False)
        self.assertRaises(lmdb.Error,
            lambda: testlib.temp_env(path, subdir=True, create=False))
        assert not os.path.exists(path)

    def test_subdir_true_noexist_create(self):
        path = testlib.temp_dir(create=False)
        path_, env = testlib.temp_env(path, subdir=True, create=True)
        assert path_ == path
        assert env.path() == path

    def test_subdir_true_exist_nocreate(self):
        path, env = testlib.temp_env()
        env.close()
        assert lmdb.open(path, subdir=True, create=False).path() == path

    def test_subdir_true_exist_create(self):
        path, env = testlib.temp_env()
        env.close()
        assert lmdb.open(path, subdir=True, create=True).path() == path

    def test_readonly_false(self):
        path, env = testlib.temp_env(readonly=False)
        with env.begin(write=True) as txn:
            txn.put(B('a'), B(''))
        with env.begin() as txn:
            assert txn.get(B('a')) == B('')
        assert not env.flags()['readonly']

    def test_readonly_true_noexist(self):
        path = testlib.temp_dir(create=False)
        # Open readonly missing store should fail.
        self.assertRaises(lmdb.Error,
            lambda: lmdb.open(path, readonly=True, create=True))
        # And create=True should not have mkdir'd it.
        assert not os.path.exists(path)

    def test_readonly_true_exist(self):
        path, env = testlib.temp_env()
        env.close()
        env2 = lmdb.open(path, readonly=True)
        assert env2.path() == path
        # Attempting a write txn should fail.
        self.assertRaises(lmdb.ReadonlyError,
            lambda: env2.begin(write=True))
        # Flag should be set.
        assert env2.flags()['readonly']

    def test_open_same_path_twice(self):
        path, env = testlib.temp_env()
        self.assertRaises(lmdb.Error,
            lambda: lmdb.open(path))

    def test_open_same_path_after_close(self):
        path, env = testlib.temp_env()
        env.close()
        env2 = lmdb.open(path)
        env2.close()

    def test_open_same_path_twice_nosubdir(self):
        path = testlib.temp_file(create=False)
        _, env = testlib.temp_env(path, subdir=False)
        self.assertRaises(lmdb.Error,
            lambda: lmdb.open(path, subdir=False))

    @unittest.skipIf(sys.platform == 'win32',
                     'open files cannot be deleted on Windows')
    def test_open_same_path_after_delete(self):
        # Deleting an open environment and re-creating it at the same path
        # yields new, unrelated files, which may be opened (issue #491).
        path, env = testlib.temp_env()
        with env.begin(write=True) as txn:
            txn.put(B('old'), B('1'))
        rtxn = env.begin()
        for name in 'data.mdb', 'lock.mdb':
            os.unlink(os.path.join(path, name))

        _, env2 = testlib.temp_env(path)
        with env2.begin(write=True) as txn:
            txn.put(B('new'), B('2'))
        # The two environments stay independent.
        assert rtxn.get(B('old')) == B('1')
        assert rtxn.get(B('new')) is None
        with env2.begin() as txn:
            assert txn.get(B('old')) is None
            assert txn.get(B('new')) == B('2')
        rtxn.abort()

        # Closing the old one must not forget the new one.
        env.close()
        self.assertRaises(lmdb.Error, lambda: lmdb.open(path))
        env2.close()
        lmdb.open(path).close()

    @unittest.skipIf(sys.platform == 'win32',
                     'open files cannot be deleted on Windows')
    def test_open_same_path_after_delete_nosubdir(self):
        path = testlib.temp_file(create=False)
        _, env = testlib.temp_env(path, subdir=False)
        os.unlink(path)
        os.unlink(path + '-lock')
        _, env2 = testlib.temp_env(path, subdir=False)
        with env2.begin(write=True) as txn:
            txn.put(B('a'), B('b'))

    @unittest.skipIf(sys.platform == 'win32',
                     'open files cannot be deleted on Windows')
    def test_open_same_lock_file_after_data_delete(self):
        # With only the data file replaced, a second environment would share
        # the lock file -- and so the reader table and fcntl() locks -- of
        # the one still open, so it is still refused.
        path, env = testlib.temp_env()
        os.unlink(os.path.join(path, 'data.mdb'))
        self.assertRaises(lmdb.Error, lambda: lmdb.open(path))

    def test_open_hard_link_twice(self):
        # The same files reached by another name are still the same
        # environment.
        path = testlib.temp_file(create=False)
        _, env = testlib.temp_env(path, subdir=False)
        link = testlib.temp_file(create=False)
        try:
            os.link(path, link)
        except (AttributeError, OSError) as e:
            self.skipTest('hard links unsupported: %s' % (e,))
        self.assertRaises(lmdb.Error,
            lambda: lmdb.open(link, subdir=False))

    @unittest.skipIf(sys.platform == 'win32',
                     'symlinks need privileges on Windows')
    def test_open_symlink_twice(self):
        path, env = testlib.temp_env()
        link = testlib.temp_dir(create=False)
        os.symlink(path, link)
        self.assertRaises(lmdb.Error, lambda: lmdb.open(link))

    def test_metasync(self):
        for flag in True, False:
            path, env = testlib.temp_env(metasync=flag)
            assert env.flags()['metasync'] == flag

    def test_lock(self):
        for flag in True, False:
            path, env = testlib.temp_env(lock=flag)
            lock_path = os.path.join(path, 'lock.mdb')
            assert env.flags()['lock'] == flag
            assert flag == os.path.exists(lock_path)

    def test_sync(self):
        for flag in True, False:
            path, env = testlib.temp_env(sync=flag)
            assert env.flags()['sync'] == flag

    def test_map_async(self):
        for flag in True, False:
            path, env = testlib.temp_env(map_async=flag)
            assert env.flags()['map_async'] == flag

    def test_mode_subdir_create(self):
        if sys.platform == 'win32':
            # Mode argument is ignored on Windows; see lmdb.h
            return

        oldmask = os.umask(0)
        try:
            for mode in OCT('777'), OCT('755'), OCT('700'):
                path = testlib.temp_dir(create=False)
                env = lmdb.open(path, subdir=True, create=True, mode=mode)
                fmode = mode & ~OCT('111')
                assert testlib.path_mode(path) == mode
                assert testlib.path_mode(path+'/data.mdb') == fmode
                assert testlib.path_mode(path+'/lock.mdb') == fmode
        finally:
            os.umask(oldmask)

    def test_mode_subdir_nocreate(self):
        if sys.platform == 'win32':
            # Mode argument is ignored on Windows; see lmdb.h
            return

        oldmask = os.umask(0)
        try:
            for mode in OCT('777'), OCT('755'), OCT('700'):
                path = testlib.temp_dir()
                env = lmdb.open(path, subdir=True, create=False, mode=mode)
                fmode = mode & ~OCT('111')
                assert testlib.path_mode(path+'/data.mdb') == fmode
                assert testlib.path_mode(path+'/lock.mdb') == fmode
        finally:
            os.umask(oldmask)

    def test_readahead(self):
        for flag in True, False:
            path, env = testlib.temp_env(readahead=flag)
            assert env.flags()['readahead'] == flag

    def test_writemap(self):
        for flag in True, False:
            path, env = testlib.temp_env(writemap=flag)
            assert env.flags()['writemap'] == flag

    def test_writemap_commit(self):
        """Write and commit under writemap, at both sync settings.

        test_writemap above only checks the flag round-trips; nothing
        exercised a commit.  The default sync=True path in particular went
        untested, since the writemap tests elsewhere either pass sync=False
        (crash_test) or only write on Linux (cursor_test).

        On Windows, LMDB 1.0.1 could not commit with sync=True (issue #486);
        1.0.2 fixed that upstream (ITS#10575), and this is the check.
        """
        for sync in True, False:
            path, env = testlib.temp_env(writemap=True, sync=sync)
            with env.begin(write=True) as txn:
                for i in range(100):
                    txn.put(b'k%04d' % i, b'v' * 100)
            with env.begin() as txn:
                assert sum(1 for _ in txn.cursor()) == 100, sync
            env.close()

    def test_meminit(self):
        for flag in True, False:
            path, env = testlib.temp_env(meminit=flag)
            assert env.flags()['meminit'] == flag

    def test_max_readers(self):
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: testlib.temp_env(max_readers=0))
        for val in 123, 234:
            _, env = testlib.temp_env(max_readers=val)
            assert env.info()['max_readers'] == val

    def test_max_dbs(self):
        self.assertRaises(OverflowError,
            lambda: testlib.temp_env(max_dbs=-1))
        for val in 0, 10, 20:
            _, env = testlib.temp_env(max_dbs=val)
            dbs = [env.open_db(B('db%d' % i)) for i in range(val)]
            self.assertRaises(lmdb.DbsFullError,
                lambda: env.open_db(B('toomany')))


class SetMapSizeTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_invalid(self):
        _, env = testlib.temp_env()
        env.close()
        self.assertRaises(Exception,
            lambda: env.set_mapsize(999999))

    def test_negative(self):
        _, env = testlib.temp_env()
        self.assertRaises(OverflowError,
            lambda: env.set_mapsize(-2015))

    def test_applied(self):
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        assert env.info()['map_size'] == PAGE_SIZE * 8

        env.set_mapsize(PAGE_SIZE * 16)
        assert env.info()['map_size'] == PAGE_SIZE * 16

    def test_data_survives(self):
        """Data written before set_mapsize is readable after."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        with env.begin(write=True) as txn:
            txn.put(b'key1', b'val1')
            txn.put(b'key2', b'val2')

        env.set_mapsize(PAGE_SIZE * 16)

        with env.begin() as txn:
            assert txn.get(b'key1') == b'val1'
            assert txn.get(b'key2') == b'val2'

    def test_write_after_resize(self):
        """Writes succeed after set_mapsize."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        env.set_mapsize(PAGE_SIZE * 16)

        with env.begin(write=True) as txn:
            txn.put(b'key', b'value')
        with env.begin() as txn:
            assert txn.get(b'key') == b'value'

    def test_invalidates_txn(self):
        """Open read transactions are invalidated by set_mapsize."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        txn = env.begin()
        txn.get(b'key')  # use the txn

        env.set_mapsize(PAGE_SIZE * 16)

        self.assertRaises(Exception, lambda: txn.get(b'key'))

    def test_invalidates_cursor(self):
        """Open cursors are invalidated by set_mapsize."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        txn = env.begin()
        cursor = txn.cursor()

        env.set_mapsize(PAGE_SIZE * 16)

        self.assertRaises(Exception, lambda: cursor.first())

    def test_rejects_with_write_txn(self):
        """set_mapsize raises if a write transaction is active."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        txn = env.begin(write=True)
        self.assertRaises(Exception,
            lambda: env.set_mapsize(PAGE_SIZE * 16))
        txn.abort()

    def test_named_dbs_after_resize(self):
        """Named databases are accessible after set_mapsize."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8, max_dbs=4)
        db = env.open_db(b'mydb')
        with env.begin(write=True, db=db) as txn:
            txn.put(b'k', b'v')

        env.set_mapsize(PAGE_SIZE * 16)

        db2 = env.open_db(b'mydb')
        with env.begin(db=db2) as txn:
            assert txn.get(b'k') == b'v'

    def test_multiple_resizes(self):
        """Multiple consecutive set_mapsize calls work."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        with env.begin(write=True) as txn:
            txn.put(b'key', b'val')

        env.set_mapsize(PAGE_SIZE * 16)
        env.set_mapsize(PAGE_SIZE * 32)

        with env.begin() as txn:
            assert txn.get(b'key') == b'val'
        assert env.info()['map_size'] == PAGE_SIZE * 32

    def test_retained_named_db_handle_survives_resize(self):
        """A named-db handle opened before set_mapsize stays usable after it.

        Regression for issue #475: set_mapsize invalidated database handles,
        so a retained handle raised "Database handle belongs to another
        environment" (cpython) or an invalid-dbi error (cffi)."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8, max_dbs=4)
        db = env.open_db(b'mydb')
        with env.begin(write=True, db=db) as txn:
            txn.put(b'k', b'v')

        env.set_mapsize(PAGE_SIZE * 16)

        # Reuse the ORIGINAL handle — do not re-open.
        with env.begin(write=True, db=db) as txn:
            with txn.cursor(db) as cursor:
                assert cursor.set_key(b'k')
                assert cursor.value() == b'v'
            txn.put(b'k2', b'v2', db=db)
        with env.begin(db=db) as txn:
            assert txn.get(b'k') == b'v'
            assert txn.get(b'k2') == b'v2'

    def test_retained_main_db_handle_survives_resize(self):
        """The default (main) database is usable through repeated resizes,
        mirroring the report in issue #475 (commit, resize, keep writing)."""
        _, env = testlib.temp_env(map_size=PAGE_SIZE * 8)
        for i in range(4):
            with env.begin(write=True) as txn:
                with txn.cursor() as cursor:
                    cursor.put(str(i).encode(), b'word', overwrite=False)
            map_pages = env.info()['last_pgno'] + 1
            env.set_mapsize((map_pages + 8) * PAGE_SIZE)

        with env.begin() as txn:
            for i in range(4):
                assert txn.get(str(i).encode()) == b'word'


@unittest.skipIf(os.getenv('LMDB_PURE') or os.getenv('LMDB_FORCE_SYSTEM'),
                 'requires patched LMDB: unpatched mdb_env_set_mapsize can '
                 'fail under concurrent load, invalidating the environment')
class SetMapSizeConcurrencyTest(unittest.TestCase):
    """Stress set_mapsize() against concurrent environment operations.

    set_mapsize's invalidate/remap critical section must exclude new LMDB
    operations (they fail fast until the resize completes) while draining
    in-flight ones.  Concurrent operations may observe an invalidated
    transaction (lmdb.Error) but must never crash, corrupt, or deadlock.
    Issue #475."""

    DURATION = 2.0

    def tearDown(self):
        testlib.cleanup()

    def test_resize_vs_ops_stress(self):
        import threading
        import time

        # set_mapsize fails while a write txn is active, which on a slow disk
        # is nearly always.  Holding both locks keeps the writer out: it
        # cannot pass `turnstile` again until the resize is done.
        turnstile = threading.Lock()
        writing = threading.Lock()

        _, env = testlib.temp_env(map_size=PAGE_SIZE * 64)
        with env.begin(write=True) as txn:
            for i in range(512):
                txn.put(str(i).encode(), b'x' * 64)

        stop = threading.Event()
        failures = []

        def tolerated(e):
            """A handle invalidated by a concurrent resize surfaces as
            lmdb.Error on both implementations (issue #503)."""
            return isinstance(e, lmdb.Error)

        def worker_read():
            while not stop.is_set():
                try:
                    with env.begin() as txn:
                        txn.get(b'1')
                except Exception as e:
                    if not tolerated(e):
                        failures.append(e)
                        return

        def worker_env_ops():
            while not stop.is_set():
                try:
                    env.stat()
                    env.info()
                except Exception as e:
                    if not tolerated(e):
                        failures.append(e)
                        return

        def worker_write():
            while not stop.is_set():
                with turnstile:
                    pass
                try:
                    with writing, env.begin(write=True) as txn:
                        txn.put(b'wkey', b'wval')
                except Exception as e:
                    if not tolerated(e):
                        failures.append(e)
                        return

        threads = [threading.Thread(target=t) for t in
                   (worker_read, worker_read, worker_env_ops, worker_write)]
        for t in threads:
            t.start()

        size = PAGE_SIZE * 64
        deadline = time.time() + self.DURATION
        resizes = 0
        try:
            while time.time() < deadline:
                size += PAGE_SIZE * 8
                try:
                    env.set_mapsize(size)
                    resizes += 1
                except lmdb.Error:
                    # A write txn was active: resize between two of them.
                    with turnstile, writing:
                        env.set_mapsize(size)
                    resizes += 1
        finally:
            stop.set()
            for t in threads:
                # A generous timeout: a deadlocked gate shows up here.
                t.join(timeout=60)

        for t in threads:
            self.assertFalse(t.is_alive(), "worker deadlocked")
        self.assertEqual(failures, [])
        self.assertGreater(resizes, 0)

        # Environment remains fully usable afterward.
        with env.begin(write=True) as txn:
            txn.put(b'after', b'ok')
        with env.begin() as txn:
            assert txn.get(b'after') == b'ok'
            assert txn.get(b'1') == b'x' * 64


class CloseTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_close(self):
        _, env = testlib.temp_env()
        # Attempting things should be ok.
        txn = env.begin(write=True)
        txn.put(B('a'), B(''))
        cursor = txn.cursor()
        list(cursor)
        cursor.first()
        it = iter(cursor)

        env.close()
        # Repeated calls are ignored:
        env.close()
        # Attempting to use invalid objects should crash.
        self.assertRaises(Exception, lambda: txn.cursor())
        self.assertRaises(Exception, lambda: txn.commit())
        self.assertRaises(Exception, lambda: cursor.first())
        self.assertRaises(Exception, lambda: list(it))
        # Abort should be OK though.
        txn.abort()
        # Attempting to start new txn should crash.
        self.assertRaises(Exception,
            lambda: env.begin())


class ContextManagerTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_ok(self):
        path, env = testlib.temp_env()
        with env as env_:
            assert env_ is env
            with env.begin() as txn:
                txn.get(B('foo'))
        self.assertRaises(Exception, lambda: env.begin())

    def test_crash(self):
        path, env = testlib.temp_env()
        try:
            with env as env_:
                assert env_ is env
                with env.begin() as txn:
                    txn.get(123)  # type: ignore[arg-type]
        except:
            pass
        self.assertRaises(Exception, lambda: env.begin())


class InfoMethodsTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_path(self):
        path, env = testlib.temp_env()
        assert path == env.path()
        assert isinstance(env.path(), str)

        env.close()
        self.assertRaises(Exception,
            lambda: env.path())

    def test_stat(self):
        _, env = testlib.temp_env()
        stat = env.stat()
        for k in 'psize', 'depth', 'branch_pages', 'overflow_pages',\
                 'entries':
            assert isinstance(stat[k], INT_TYPES), k
            assert stat[k] >= 0

        assert stat['entries'] == 0
        txn = env.begin(write=True)
        txn.put(B('a'), B('b'))
        txn.commit()
        stat = env.stat()
        assert stat['entries'] == 1

        env.close()
        self.assertRaises(Exception,
            lambda: env.stat())

    def test_info(self):
        _, env = testlib.temp_env()
        info = env.info()
        for k in 'map_addr', 'map_size', 'last_pgno', 'last_txnid', \
                 'max_readers', 'num_readers':
            assert isinstance(info[k], INT_TYPES), k
            assert info[k] >= 0

        assert info['last_txnid'] == 0
        txn = env.begin(write=True)
        txn.put(B('a'), B(''))
        txn.commit()
        info = env.info()
        assert info['last_txnid'] == 1

        env.close()
        self.assertRaises(Exception,
            lambda: env.info())

    def test_info_map_addr_is_pointer_sized(self):
        """info()['map_addr'] must survive a full-width pointer.

        Regression guard for a Windows-only defect: the cffi implementation
        converted me_mapaddr through C `long`, which is 32 bits on Windows
        even in 64-bit builds (LLP64), so an address with bit 31 set came
        back negative.  It could not fail on Linux, where `long` is 64-bit,
        and on Windows it only failed when ASLR happened to place the
        mapping accordingly -- so it surfaced as an intermittent CI failure.

        me_mapaddr is NULL unless MDB_FIXEDMAP is used, so this exercises
        the conversion directly rather than relying on a real mapping.
        """
        if lmdb.Environment.__module__ != 'lmdb.cffi':
            self.skipTest('cffi implementation not in use')
        from lmdb.cffi import _ffi

        for addr in (0x80320000, 0x7ff680320000):
            p = _ffi.cast('void *', addr)
            self.assertEqual(int(_ffi.cast('uintptr_t', p)), addr)
        self.assertEqual(_ffi.sizeof('uintptr_t'), _ffi.sizeof('void *'))

    def test_flags(self):
        _, env = testlib.temp_env()
        info = env.flags()
        for k in 'subdir', 'readonly', 'metasync', 'sync', 'map_async',\
                 'readahead', 'writemap':
            assert isinstance(info[k], bool)

        env.close()
        self.assertRaises(Exception,
            lambda: env.flags())

    def test_max_key_size(self):
        _, env = testlib.temp_env()
        mks = env.max_key_size()
        assert isinstance(mks, INT_TYPES)
        assert mks > 0

        env.close()
        self.assertRaises(Exception,
            lambda: env.max_key_size())

    def test_max_readers(self):
        _, env = testlib.temp_env()
        mr = env.max_readers()
        assert isinstance(mr, INT_TYPES)
        assert mr > 0 and mr == env.info()['max_readers']

        env.close()
        self.assertRaises(Exception,
            lambda: env.max_readers())

    def test_readers(self):
        _, env = testlib.temp_env(max_spare_txns=0)
        r = env.readers()
        assert isinstance(r, str)
        assert r == NO_READERS

        rtxn = env.begin()
        r2 = env.readers()
        assert isinstance(env.readers(), str)
        assert env.readers() != r

        env.close()
        self.assertRaises(Exception,
            lambda: env.readers())


class OtherMethodsTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_copy(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.put(B('a'), B('b'))
        txn.commit()

        dest_dir = testlib.temp_dir()

        if have_txn_patch:
            with env.begin() as txn:
                self.assertRaises(Exception,
                                  lambda: env.copy(dest_dir, txn=txn))

        env.copy(dest_dir, compact=True)
        assert os.path.exists(dest_dir + '/data.mdb')

        cenv = lmdb.open(dest_dir)
        ctxn = cenv.begin()
        assert ctxn.get(B('a')) == B('b')

        env.close()
        self.assertRaises(Exception,
            lambda: env.copy(testlib.temp_dir()))

    def test_copy_compact(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.put(B('a'), B('b'))
        txn.commit()

        dest_dir = testlib.temp_dir()
        env.copy(dest_dir, compact=True)
        assert os.path.exists(dest_dir + '/data.mdb')

        cenv = lmdb.open(dest_dir)
        ctxn = cenv.begin()
        assert ctxn.get(B('a')) == B('b')

        # Test copy with transaction provided
        dest_dir = testlib.temp_dir()
        with env.begin(write=True) as txn:
            copy_txn = env.begin()
            txn.put(B('b'), B('b'))
        assert ctxn.get(B('b')) is None

        if have_txn_patch:

            env.copy(dest_dir, compact=True, txn=copy_txn)
            assert os.path.exists(dest_dir + '/data.mdb')

            cenv = lmdb.open(dest_dir)
            ctxn = cenv.begin()
            assert ctxn.get(B('a')) == B('b')
            # Verify that the write that occurred outside the txn isn't seen in the
            # copy
            assert ctxn.get(B('b')) is None

        else:
            self.assertRaises(Exception,
                              lambda: env.copy(dest_dir, compact=True, txn=copy_txn))

        env.close()
        self.assertRaises(Exception,
            lambda: env.copy(testlib.temp_dir()))

    def test_copyfd_compact(self):
        path, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.put(B('a'), B('b'))
        txn.commit()

        dst_path = testlib.temp_file(create=False)
        fp = open(dst_path, 'wb')
        env.copyfd(fp.fileno())

        dstenv = lmdb.open(dst_path, subdir=False)
        dtxn = dstenv.begin()
        assert dtxn.get(B('a')) == B('b')
        fp.close()

        # Test copy with transaction provided
        dst_path = testlib.temp_file(create=False)
        fp = open(dst_path, 'wb')
        with env.begin(write=True) as txn:
            copy_txn = env.begin()
            txn.put(B('b'), B('b'))
        assert dtxn.get(B('b')) is None

        if have_txn_patch:

            env.copyfd(fp.fileno(), compact=True, txn=copy_txn)

            dstenv = lmdb.open(dst_path, subdir=False)
            dtxn = dstenv.begin()
            assert dtxn.get(B('a')) == B('b')
            # Verify that the write that occurred outside the txn isn't seen in the
            # copy
            assert dtxn.get(B('b')) is None
            dstenv.close()

        else:
            self.assertRaises(Exception,
                lambda: env.copyfd(fp.fileno(), compact=True, txn=copy_txn))

        env.close()
        self.assertRaises(Exception,
            lambda: env.copyfd(fp.fileno()))
        fp.close()

    def test_copyfd(self):
        path, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.put(B('a'), B('b'))
        txn.commit()

        dst_path = testlib.temp_file(create=False)
        fp = open(dst_path, 'wb')

        if have_txn_patch:
            with env.begin() as txn:
                self.assertRaises(Exception,
                                  lambda: env.copyfd(fp.fileno(), txn=txn))
        env.copyfd(fp.fileno())

        dstenv = lmdb.open(dst_path, subdir=False)
        dtxn = dstenv.begin()
        assert dtxn.get(B('a')) == B('b')

        env.close()
        self.assertRaises(Exception,
            lambda: env.copyfd(fp.fileno()))
        fp.close()

    def test_sync(self):
        _, env = testlib.temp_env()
        env.sync(False)
        env.sync(True)
        env.sync(force=True)  # keyword accepted on both (issue #499)
        env.close()
        self.assertRaises(Exception,
            lambda: env.sync(False))

    @staticmethod
    def _test_reader_check_child(path):
        """Function to run in child process since we can't use fork() on
        win32."""
        env = lmdb.open(path, max_spare_txns=0)
        txn = env.begin()
        os._exit(0)

    def test_reader_check(self):
        if sys.platform == 'win32':
            # Stale writers are cleared automatically on Windows, see lmdb.h
            return

        path, env = testlib.temp_env(max_spare_txns=0)
        rc = env.reader_check()
        assert rc == 0

        txn1 = env.begin()
        assert env.readers() != NO_READERS
        assert env.reader_check() == 0

        # Start a child, open a txn, then crash the child.
        #
        # Run it through subprocess rather than os.spawnl so a child that
        # dies before it ever opens a transaction can say why.  The child
        # is launched as a script, so Python puts tests/ on its sys.path
        # rather than the repo root: unless py-lmdb is actually installed
        # (or the repo root is on PYTHONPATH), the child cannot import
        # lmdb.  That is a harness problem, not a reader-check failure,
        # and it used to surface only as a bare "assert 1 == 0".
        proc = subprocess.run(
            [sys.executable, __file__, 'test_reader_check_child', path],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        rc = proc.returncode
        stderr = proc.stderr.decode('utf-8', 'replace')

        if rc != 0 and 'No module named' in stderr and 'lmdb' in stderr:
            self.skipTest(
                'child process cannot import lmdb, so this test cannot run. '
                'Install the package (e.g. "pip install -e .") or put the '
                'repo root on PYTHONPATH; a child launched as a script only '
                'gets tests/ on sys.path.\nChild stderr:\n' + stderr)

        assert rc == 0, (
            'reader-check child exited %d\n--- child stderr ---\n%s'
            % (rc, stderr or '(none)'))
        assert env.reader_check() == 1
        assert env.reader_check() == 0
        assert env.readers() != NO_READERS

        # abort() only resets a read-only txn; the reader slot is freed
        # when the TransObject is deallocated.
        txn1.abort()
        del txn1
        assert env.readers() == NO_READERS

        env.close()
        self.assertRaises(Exception,
            lambda: env.reader_check())


class BeginTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_begin_closed(self):
        _, env = testlib.temp_env()
        env.close()
        self.assertRaises(Exception,
            lambda: env.begin())

    def test_begin_readonly(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        # Read txn can't write.
        self.assertRaises(lmdb.ReadonlyError,
            lambda: txn.put(B('a'), B('')))
        txn.abort()

    def test_begin_write(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        # Write txn can write.
        assert txn.put(B('a'), B(''))
        txn.commit()

    def test_bind_db(self):
        _, env = testlib.temp_env()
        main = env.open_db(None)
        self.assertRaises(ValueError, lambda: env.open_db(None, dupsort=True))
        sub = env.open_db(B('db1'))

        txn = env.begin(write=True, db=sub)
        assert txn.put(B('b'), B(''))           # -> sub
        assert txn.put(B('a'), B(''), db=main)  # -> main
        txn.commit()

        txn = env.begin()
        assert txn.get(B('a')) == B('')
        assert txn.get(B('b')) is None
        assert txn.get(B('a'), db=sub) is None
        assert txn.get(B('b'), db=sub) == B('')
        txn.abort()

    def test_parent_readonly(self):
        _, env = testlib.temp_env()
        parent = env.begin()
        # Nonsensical.
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: env.begin(parent=parent))

    def test_parent(self):
        _, env = testlib.temp_env()
        parent = env.begin(write=True)
        parent.put(B('a'), B('a'))

        child = env.begin(write=True, parent=parent)
        assert child.get(B('a')) == B('a')
        assert child.put(B('a'), B('b'))
        child.abort()

        # put() should have rolled back
        assert parent.get(B('a')) == B('a')

        child = env.begin(write=True, parent=parent)
        assert child.put(B('a'), B('b'))
        child.commit()

        # put() should be visible
        assert parent.get(B('a')) == B('b')

    def test_buffers(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True, buffers=True)
        assert txn.put(B('a'), B('a'))
        b = txn.get(B('a'))
        assert b is not None
        assert len(b) == 1
        assert not isinstance(b, type(B('')))
        txn.commit()

        txn = env.begin(buffers=False)
        b = txn.get(B('a'))
        assert b is not None
        assert len(b) == 1
        assert isinstance(b, type(B('')))
        txn.abort()


class OpenDbTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_main(self):
        _, env = testlib.temp_env()
        # Start write txn, so we cause deadlock if open_db attempts txn.
        txn = env.begin(write=True)
        # Now get main DBI, we should already be open.
        db = env.open_db(None)
        # w00t, no deadlock.

        flags = db.flags(txn)  # type: ignore[call-arg]
        assert not flags['reverse_key']
        assert not flags['dupsort']
        txn.abort()

    def test_unicode(self):
        _, env = testlib.temp_env()
        assert env.open_db(B('myindex')) is not None
        self.assertRaises(TypeError,
            lambda: env.open_db(str('myindex')))  # type: ignore[arg-type]

    def test_sub_notxn(self):
        _, env = testlib.temp_env()
        assert env.info()['last_txnid'] == 0
        db1 = env.open_db(B('subdb1'))
        assert env.info()['last_txnid'] == 1
        db2 = env.open_db(B('subdb2'))
        assert env.info()['last_txnid'] == 2

        env.close()
        self.assertRaises(Exception,
            lambda: env.open_db('subdb3'))  # type: ignore[arg-type]

    def test_handle_from_aborted_txn_not_reused(self):
        '''Issue #502: a database created in a transaction that aborted
        does not exist afterwards; CFFI used to return its cached handle.
        Same when the creating child commits but its parent aborts.'''
        _, env = testlib.temp_env(max_dbs=4)
        txn = env.begin(write=True)
        env.open_db(B('gone'), txn=txn)
        txn.abort()
        self.assertRaises(lmdb.NotFoundError,
            lambda: env.open_db(B('gone'), create=False))

        parent = env.begin(write=True)
        child = env.begin(write=True, parent=parent)
        env.open_db(B('nested'), txn=child)
        child.commit()
        parent.abort()
        self.assertRaises(lmdb.NotFoundError,
            lambda: env.open_db(B('nested'), create=False))

        with env.begin(write=True) as txn:
            env.open_db(B('kept'), txn=txn)
        env.open_db(B('kept'), create=False)

    def test_sub_rotxn(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=False)
        self.assertRaises(lmdb.ReadonlyError,
            lambda: env.open_db(B('subdb'), txn=txn))

    def test_sub_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        db1 = env.open_db(B('subdb1'), txn=txn)
        db2 = env.open_db(B('subdb2'), txn=txn)
        for db in db1, db2:
            assert db.flags(txn) == {  # type: ignore[call-arg]
                'dupfixed': False,
                'dupsort': False,
                'integerdup': False,
                'integerkey': False,
                'reverse_key': False,
            }
        txn.commit()

    def test_reopen(self):
        path, env = testlib.temp_env()
        db1 = env.open_db(B('subdb1'))
        env.close()
        env = lmdb.open(path, max_dbs=10)
        db1 = env.open_db(B('subdb1'))
        env.close()

    FLAG_SETS = [
        (flag, val)
        for flag in (
            'reverse_key', 'dupsort', 'integerkey', 'integerdup', 'dupfixed'
        )
        for val in (True, False)
    ]

    def test_flags(self):
        path, env = testlib.temp_env()
        txn = env.begin(write=True)

        for flag, val in self.FLAG_SETS:
            key = B('%s-%s' % (flag, val))
            db = env.open_db(key, txn=txn, **{flag: val})
            assert db.flags(txn)[flag] == val  # type: ignore[call-arg]
            assert db.flags(None)[flag] == val  # type: ignore[call-arg]
            assert db.flags()[flag] == val
            self.assertRaises(TypeError, lambda: db.flags(1, 2, 3))  # type: ignore[call-arg]

        txn.commit()
        # Test flag persistence.
        env.close()
        env = lmdb.open(path, max_dbs=10)
        txn = env.begin(write=True)

        for flag, val in self.FLAG_SETS:
            key = B('%s-%s' % (flag, val))
            db = env.open_db(key, txn=txn)
            assert db.flags(txn)[flag] == val  # type: ignore[call-arg]

        txn.abort()
        env.close()

    def test_readonly_env_main(self):
        path, env = testlib.temp_env()
        env.close()

        env = lmdb.open(path, readonly=True)
        db = env.open_db(None)
        env.close()

    def test_readonly_env_sub_noexist(self):
        # https://github.com/dw/py-lmdb/issues/109
        path, env = testlib.temp_env()
        env.close()

        env = lmdb.open(path, max_dbs=10, readonly=True)
        self.assertRaises(lmdb.NotFoundError,
            lambda: env.open_db(B('node_schedules'), create=False))
        env.close()

    def test_readonly_env_sub_eperm(self):
        # https://github.com/dw/py-lmdb/issues/109
        path, env = testlib.temp_env()
        env.close()

        env = lmdb.open(path, max_dbs=10, readonly=True)
        self.assertRaises(lmdb.ReadonlyError,
            lambda: env.open_db(B('node_schedules'), create=True))
        env.close()

    def test_readonly_env_sub(self):
        # https://github.com/dw/py-lmdb/issues/109
        path, env = testlib.temp_env()
        assert env.open_db(B('node_schedules')) is not None
        env.close()

        env = lmdb.open(path, max_dbs=10, readonly=True)
        db = env.open_db(B('node_schedules'), create=False)
        assert db is not None
        env.close()


class DbsTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_empty(self):
        _, env = testlib.temp_env()
        assert env.dbs() == []

    def test_named(self):
        _, env = testlib.temp_env()
        env.open_db(B('db1'))
        env.open_db(B('db2'))
        env.open_db(B('db3'))
        assert sorted(env.dbs()) == [B('db1'), B('db2'), B('db3')]

    def test_with_txn(self):
        _, env = testlib.temp_env()
        env.open_db(B('mydb'))
        with env.begin() as txn:
            assert env.dbs(txn=txn) == [B('mydb')]

    def test_mixed_main_db(self):
        """Named dbs are returned even when main db has regular keys."""
        _, env = testlib.temp_env()
        env.open_db(B('mydb'))
        with env.begin(write=True) as txn:
            txn.put(B('regular_key'), B('regular_value'))
        assert env.dbs() == [B('mydb')]

    def test_closed(self):
        _, env = testlib.temp_env()
        env.close()
        self.assertRaises(Exception, env.dbs)


reader_count = lambda env: env.readers().count('\n') - 1

class SpareTxnTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_none(self):
        _, env = testlib.temp_env(max_spare_txns=0)
        assert 0 == reader_count(env)

        t1 = env.begin()
        assert 1 == reader_count(env)

        t2 = env.begin()
        assert 2 == reader_count(env)

        t1.abort()
        del t1
        assert 1 == reader_count(env)

        t2.abort()
        del t2
        assert 0 == reader_count(env)

    def test_default_is_no_caching(self):
        '''Issue #501: both implementations default to max_spare_txns=0,
        so a finished read txn leaves no reader slot behind.'''
        _, env = testlib.temp_env()
        t1 = env.begin()
        assert 1 == reader_count(env)
        t1.abort()
        del t1
        assert 0 == reader_count(env)

    def test_one(self):
        _, env = testlib.temp_env(max_spare_txns=1)
        # 1 here, since CFFI uses a temporary reader during init.
        assert 1 >= reader_count(env)

        t1 = env.begin()
        assert 1 == reader_count(env)

        t2 = env.begin()
        assert 2 == reader_count(env)

        t1.abort()
        del t1
        assert 2 == reader_count(env)  # 1 live, 1 cached

        t2.abort()
        del t2
        assert 1 == reader_count(env)  # 1 cached

        t3 = env.begin()
        assert 1 == reader_count(env)  # 1 live

        t3.abort()
        del t3
        assert 1 == reader_count(env)  # 1 cached


class LeakTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_open_unref_does_not_leak(self):
        temp_dir = testlib.temp_dir()
        env = lmdb.open(temp_dir)
        ref = weakref.ref(env)
        env = None
        testlib.debug_collect()
        assert ref() is None

    def test_open_close_does_not_leak(self):
        temp_dir = testlib.temp_dir()
        env = lmdb.open(temp_dir)
        env.close()
        ref = weakref.ref(env)
        env = None
        testlib.debug_collect()
        assert ref() is None

    def test_weakref_callback_invoked_once(self):
        temp_dir = testlib.temp_dir()
        env = lmdb.open(temp_dir)
        env.close()
        count = [0]
        def callback(ref):
            count[0] += 1
        ref = weakref.ref(env, callback)
        env = None
        testlib.debug_collect()
        assert ref() is None
        assert count[0] == 1


class FailedBeginTest(unittest.TestCase):
    '''Issue #512: a transaction whose mdb_txn_begin fails must not raise
    from __del__ (CFFI raised AttributeError when that happened inside
    Environment()), nor stay registered with its environment.

    The failure is a full reader table: a child process holds reader slots
    of an environment opened with a small max_readers.'''

    HOLDER = ('import sys, lmdb; '
              'env = lmdb.open(sys.argv[1], max_readers=int(sys.argv[2])); '
              'txn = env.begin(); '
              'print("ready", flush=True); '
              'sys.stdin.readline()')

    def tearDown(self):
        testlib.cleanup()

    def _hold_reader(self, path, max_readers):
        child_env = dict(os.environ)
        # Let the child import the lmdb under test, whether installed or not.
        root = os.path.dirname(os.path.dirname(os.path.abspath(lmdb.__file__)))
        child_env['PYTHONPATH'] = os.pathsep.join(
            p for p in (root, child_env.get('PYTHONPATH')) if p)
        holder = subprocess.Popen(
            [sys.executable, '-c', self.HOLDER, path, str(max_readers)],
            env=child_env,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, universal_newlines=True)
        stdin, stdout, stderr = holder.stdin, holder.stdout, holder.stderr
        assert stdin is not None and stdout is not None and stderr is not None

        def release():
            if not stdin.closed:
                stdin.close()
            holder.wait()
            stdout.close()
            stderr.close()
        self.addCleanup(release)
        if stdout.readline().strip() != 'ready':
            stdin.close()
            self.fail('reader-holding child failed: %s' % stderr.read())

    def test_failed_open_raises_nothing_from_del(self):
        import gc
        path = testlib.temp_dir()
        self._hold_reader(path, max_readers=1)  # the only slot

        unraisable = []
        old_hook = sys.unraisablehook
        sys.unraisablehook = unraisable.append
        try:
            self.assertRaises(lmdb.ReadersFullError,
                              lambda: lmdb.open(path, max_readers=1))
            for _ in range(3):
                gc.collect()
        finally:
            sys.unraisablehook = old_hook
        self.assertEqual(
            ['%s: %s' % (u.exc_type.__name__, u.exc_value)
             for u in unraisable], [])

    @unittest.skipUnless(lmdb.Environment.__module__ == 'lmdb.cffi',
                         'checks the CFFI implementation\'s _deps set')
    def test_failed_begin_not_retained(self):
        path, env = testlib.temp_env(max_readers=2)
        env.close()
        self._hold_reader(path, max_readers=2)  # one of two slots
        env = lmdb.open(path, max_readers=2)
        txn = env.begin()  # takes the last free slot
        deps = getattr(env, '_deps')
        before = len(deps)
        for _ in range(5):
            self.assertRaises(lmdb.ReadersFullError, env.begin)
        self.assertEqual(len(deps), before)
        txn.abort()
        env.close()


class FailedConstructionTest(unittest.TestCase):
    '''Issue #512's siblings: a _Database or Cursor whose construction
    fails must not raise from __del__, nor stay registered with its
    environment or transaction.'''

    def tearDown(self):
        testlib.cleanup()

    @unittest.skipUnless(lmdb.Environment.__module__ == 'lmdb.cffi',
                         'checks the CFFI implementation\'s _deps set')
    def test_failed_open_db_not_retained(self):
        _, env = testlib.temp_env(max_dbs=2)
        with env.begin(write=True) as txn:
            for i in range(5):
                txn.put(b'plain%d' % i, b'value')
        deps = getattr(env, '_deps')
        before = len(deps)
        for _ in range(3):
            self.assertRaises(lmdb.NotFoundError,
                              lambda: env.open_db(b'missing', create=False))
            # Tries each plain key as a database, which fails.
            self.assertEqual(env.dbs(), [])
        self.assertEqual(len(deps), before)

    def test_bad_cursor_db_raises_nothing_from_del(self):
        import gc
        _, env = testlib.temp_env()
        txn = env.begin()
        unraisable = []
        old_hook = sys.unraisablehook
        sys.unraisablehook = unraisable.append
        try:
            # TypeError from the C extension, AttributeError from CFFI.
            self.assertRaises((TypeError, AttributeError),
                              lambda: txn.cursor(db='not a database'))  # type: ignore[arg-type]
            gc.collect()
        finally:
            sys.unraisablehook = old_hook
        self.assertEqual(
            ['%s: %s' % (u.exc_type.__name__, u.exc_value)
             for u in unraisable], [])
        if lmdb.Environment.__module__ == 'lmdb.cffi':
            self.assertEqual(len(getattr(txn, '_deps')), 0)
        txn.abort()


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == 'test_reader_check_child':
        OtherMethodsTest._test_reader_check_child(sys.argv[2])
    else:
        unittest.main()
