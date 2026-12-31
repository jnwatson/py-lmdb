#
# Copyright 2013-2025 The py-lmdb authors, all rights reserved.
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
import sys
import struct
import time
import unittest
import weakref

import testlib
from testlib import B
from testlib import INT_TYPES

import lmdb


UINT_0001 = struct.pack('I', 1)
UINT_0002 = struct.pack('I', 2)
ULONG_0001 = struct.pack('L', 1)  # L != size_t
ULONG_0002 = struct.pack('L', 2)  # L != size_t


class InitTest(testlib.LmdbTest):
    def tearDown(self):
        testlib.cleanup()

    def test_closed(self):
        _, env = testlib.temp_env()
        env.close()
        self.assertRaises(Exception,
            lambda: lmdb.Transaction(env))

    def test_readonly(self):
        _, env = testlib.temp_env()
        txn = lmdb.Transaction(env)
        # Read txn can't write.
        self.assertRaises(lmdb.ReadonlyError,
            lambda: txn.put(B('a'), B('')))
        txn.abort()

    def test_begin_write(self):
        _, env = testlib.temp_env()
        txn = lmdb.Transaction(env, write=True)
        # Write txn can write.
        assert txn.put(B('a'), B(''))
        txn.commit()

    def test_bind_db(self):
        _, env = testlib.temp_env()
        main = env.open_db(None)
        sub = env.open_db(B('db1'))

        txn = lmdb.Transaction(env, write=True, db=sub)
        assert txn.put(B('b'), B(''))           # -> sub
        assert txn.put(B('a'), B(''), db=main)  # -> main
        txn.commit()

        txn = lmdb.Transaction(env)
        assert txn.get(B('a')) == B('')
        assert txn.get(B('b')) is None
        assert txn.get(B('a'), db=sub) is None
        assert txn.get(B('b'), db=sub) == B('')
        txn.abort()

    def test_bind_db_methods(self):
        _, env = testlib.temp_env()
        maindb = env.open_db(None)
        db1 = env.open_db(B('d1'))
        txn = lmdb.Transaction(env, write=True, db=db1)
        assert txn.put(B('a'), B('d1'))
        assert txn.get(B('a'), db=db1) == B('d1')
        assert txn.get(B('a'), db=maindb) is None
        assert txn.replace(B('a'), B('d11')) == B('d1')
        assert txn.pop(B('a')) == B('d11')
        assert txn.put(B('a'), B('main'), db=maindb, overwrite=False)
        assert not txn.delete(B('a'))
        txn.abort()

    def test_parent_readonly(self):
        _, env = testlib.temp_env()
        parent = lmdb.Transaction(env)
        # Nonsensical.
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: lmdb.Transaction(env, parent=parent))

    def test_parent(self):
        _, env = testlib.temp_env()
        parent = lmdb.Transaction(env, write=True)
        parent.put(B('a'), B('a'))

        child = lmdb.Transaction(env, write=True, parent=parent)
        assert child.get(B('a')) == B('a')
        assert child.put(B('a'), B('b'))
        child.abort()

        # put() should have rolled back
        assert parent.get(B('a')) == B('a')

        child = lmdb.Transaction(env, write=True, parent=parent)
        assert child.put(B('a'), B('b'))
        child.commit()

        # put() should be visible
        assert parent.get(B('a')) == B('b')

    def test_buffers(self):
        _, env = testlib.temp_env()
        txn = lmdb.Transaction(env, write=True, buffers=True)
        assert txn.put(B('a'), B('a'))
        b = txn.get(B('a'))
        assert b is not None
        assert len(b) == 1
        assert not isinstance(b, type(B('')))
        txn.commit()

        txn = lmdb.Transaction(env, buffers=False)
        b = txn.get(B('a'))
        assert b is not None
        assert len(b) == 1
        assert isinstance(b, type(B('')))
        txn.abort()

    @unittest.skipIf(sys.platform.startswith('win'), "No fork on Windows")
    def test_cached_txn_across_fork(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=False)
        del txn

        pid = os.fork()
        if pid == 0:
            os._exit(0)  # or the child runs the rest of the suite too

        os.waitpid(pid, 0)
        txn = env.begin(write=False)  # Used to raise MDB_BAD_RSLOT (#346)

    @unittest.skipIf(sys.platform.startswith('win'), "No fork on Windows")
    def test_fork_child_dealloc_write_txn(self):
        """Write txn created before fork must not be committed/aborted in
        child — the cached-PID fork detection should silently skip cleanup."""
        _, env = testlib.temp_env()
        with env.begin(write=True) as txn:
            txn.put(b'k', b'before_fork')

        txn = env.begin(write=True)
        txn.put(b'k', b'in_write_txn')

        pid = os.fork()
        if pid == 0:
            # Child: dealloc should detect fork via cached PID and skip
            # the LMDB abort/commit.  If the cache is stale this would
            # corrupt the parent's environment.
            del txn
            del env
            os._exit(0)

        os.waitpid(pid, 0)
        # Parent: abort the write txn — should still work fine.
        txn.abort()
        with env.begin() as txn:
            assert txn.get(b'k') == b'before_fork'

    @unittest.skipIf(sys.platform.startswith('win'), "No fork on Windows")
    def test_child_deleting_transaction(self):
        _, env = testlib.temp_env()
        with env.begin(write=True) as txn:
            txn.put(b'a', b'foo')
        txn = env.begin()

        r = env.readers()
        assert r != '(no active readers)\n'

        pid = os.fork()
        if pid == 0:
            del txn   # I am the child
            os._exit(0)

        os.waitpid(pid, 0)
        # Make sure my child didn't mess with my environment
        r2 = env.readers()
        assert r2 == r, '%r != %r' % (r2, r)
        assert txn.get(b'a') == b'foo'
        del txn


class ContextManagerTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_ok(self):
        path, env = testlib.temp_env()
        txn = env.begin(write=True)
        with txn as txn_:
            assert txn is txn_
            txn.put(B('foo'), B('123'))

        self.assertRaises(Exception, lambda: txn.get(B('foo')))
        with env.begin() as txn:
            assert txn.get(B('foo')) == B('123')

    def test_crash(self):
        path, env = testlib.temp_env()
        txn = env.begin(write=True)

        try:
            with txn as txn_:
                txn.put(B('foo'), B('123'))
                txn.put(123, 123)  # type: ignore[arg-type]
        except:
            pass

        self.assertRaises(Exception, lambda: txn.get(B('foo')))
        with env.begin() as txn:
            assert txn.get(B('foo')) is None


class IdTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_readonly_new(self):
        _, env = testlib.temp_env()
        with env.begin() as txn:
            assert txn.id() == 0

    def test_write_new(self):
        _, env = testlib.temp_env()
        with env.begin(write=True) as txn:
            assert txn.id() == 1

    def test_readonly_after_write(self):
        _, env = testlib.temp_env()
        with env.begin(write=True) as txn:
            txn.put(B('a'), B('a'))
        with env.begin() as txn:
            assert txn.id() == 1

    def test_invalid_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        txn.abort()
        self.assertRaises(Exception, lambda: txn.id())


class StatTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_stat(self):
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'))
        db2 = env.open_db(B('db2'))

        txn = lmdb.Transaction(env)
        for db in db1, db2:
            stat = txn.stat(db)
            for k in 'psize', 'depth', 'branch_pages', 'overflow_pages',\
                     'entries':
                assert isinstance(stat[k], INT_TYPES), k
                assert stat[k] >= 0
            assert stat['entries'] == 0

        txn = lmdb.Transaction(env, write=True)
        txn.put(B('a'), B('b'), db=db1)
        txn.commit()

        txn = lmdb.Transaction(env)
        stat = txn.stat(db1)
        assert stat['entries'] == 1

        stat = txn.stat(db2)
        assert stat['entries'] == 0

        txn.abort()
        self.assertRaises(Exception,
            lambda: env.stat(db1))  # type: ignore[call-arg]
        env.close()
        self.assertRaises(Exception,
            lambda: env.stat(db1))  # type: ignore[call-arg]

    def test_stat_default_db(self):
        """txn.stat() without db arg uses the transaction's default db."""
        _, env = testlib.temp_env()
        txn = lmdb.Transaction(env, write=True)
        txn.put(B('a'), B('b'))
        txn.commit()

        txn = lmdb.Transaction(env)
        stat = txn.stat()
        assert stat['entries'] == 1
        txn.abort()


class DropTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_empty(self):
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'))
        txn = env.begin(write=True)
        txn.put(B('a'), B('a'), db=db1)
        assert txn.get(B('a'), db=db1) == B('a')
        txn.drop(db1, False)
        assert txn.get(B('a')) is None
        txn.drop(db1, False)  # should succeed.
        assert txn.get(B('a')) is None

    def test_delete(self):
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'))
        txn = env.begin(write=True)
        txn.put(B('a'), B('a'), db=db1)
        txn.drop(db1)
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: txn.get(B('a'), db=db1))
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: txn.drop(db1))

    def test_double_delete(self):
        _, env = testlib.temp_env()

        db1 = env.open_db(B('db1'))
        txn = env.begin(write=True, db=db1)
        txn.put(B('a'), B('a'), db=db1)
        txn.drop(db1)
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: txn.get(B('a'), db=db1))
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: txn.drop(db1))
        txn.commit()

        db1 = env.open_db(B('db1'))
        txn = env.begin(write=True, db=db1)
        txn.put(B('a'), B('a'), db=db1)
        txn.drop(db1)
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: txn.get(B('a'), db=db1))
        self.assertRaises(lmdb.InvalidParameterError,
            lambda: txn.drop(db1))
        txn.commit()


class CommitTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_bad_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        txn.abort()
        self.assertRaises(Exception,
            lambda: txn.commit())

    def test_bad_env(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        env.close()
        self.assertRaises(Exception,
            lambda: txn.commit())

    def test_commit_ro(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        txn.commit()
        self.assertRaises(Exception,
            lambda: txn.commit())

    def test_commit_rw(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        assert txn.put(B('a'), B('a'))
        txn.commit()
        self.assertRaises(Exception,
            lambda: txn.commit())
        txn = env.begin()
        assert txn.get(B('a')) == B('a')
        txn.abort()


class AbortTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_abort_ro(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        assert txn.get(B('a')) is None
        txn.abort()
        self.assertRaises(Exception,
            lambda: txn.get(B('a')))
        env.close()
        self.assertRaises(Exception,
            lambda: txn.get(B('a')))

    def test_abort_rw(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        assert txn.put(B('a'), B('a'))
        txn.abort()
        txn = env.begin()
        assert txn.get(B('a')) is None


class GetTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_bad_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        txn.abort()
        self.assertRaises(Exception,
            lambda: txn.get(B('a')))

    def test_bad_env(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        env.close()
        self.assertRaises(Exception,
            lambda: txn.get(B('a')))

    def test_missing(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        assert txn.get(B('a')) is None
        assert txn.get(B('a'), default='default') == 'default'

    def test_empty_key(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        self.assertRaises(lmdb.BadValsizeError,
            lambda: txn.get(B('')))

    def test_db(self):
        _, env = testlib.temp_env()
        maindb = env.open_db(None)
        db1 = env.open_db(B('db1'))

        txn = env.begin()
        assert txn.get(B('a'), db=db1) is None
        txn.abort()

        txn = env.begin(write=True)
        txn.put(B('a'), B('a'), db=db1)
        txn.commit()

        txn = env.begin()
        assert txn.get(B('a')) is None
        txn.abort()

        txn = env.begin(db=db1)
        assert txn.get(B('a')) == B('a')
        assert txn.get(B('a'), db=maindb) is None

    def test_buffers_no(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        assert txn.put(B('a'), B('a'))
        assert type(txn.get(B('a'))) is bytes

    def test_buffers_yes(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True, buffers=True)
        assert txn.put(B('a'), B('a'))
        assert type(txn.get(B('a'))) is not bytes

    def test_dupsort(self):
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'), dupsort=True)
        txn = env.begin(write=True, db=db1)
        assert txn.put(B('a'), B('a'))
        assert txn.put(B('a'), B('b'))
        assert txn.get(B('a')) == B('a')

    def test_integerkey(self):
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'), integerkey=True)
        txn = env.begin(write=True, db=db1)
        assert txn.put(UINT_0001, B('a'))
        assert txn.put(UINT_0002, B('b'))
        assert txn.get(UINT_0001) == B('a')
        assert txn.get(UINT_0002) == B('b')

    def test_integerdup(self):
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'), dupsort=True, integerdup=True)
        txn = env.begin(write=True, db=db1)
        assert txn.put(UINT_0001, UINT_0002)
        assert txn.put(UINT_0001, UINT_0001)
        assert txn.get(UINT_0001) == UINT_0001

    def test_dupfixed(self):
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'), dupsort=True, dupfixed=True)
        txn = env.begin(write=True, db=db1)
        assert txn.put(B('a'), B('a'))
        assert txn.put(B('a'), B('b'))
        assert txn.get(B('a')) == B('a')

    def test_dupfixed_one_byte_values(self):
        """A 1-byte DUPFIXED value is narrower than sizeof(indx_t), which
        makes mdb_node_add() grow mp_upper past the sub-page rather than
        shrink it.  py-lmdb's validate-subpage-bounds patch read that as
        corruption and refused every duplicate from the fifth on (#481).

        test_dupfixed above stores only two, which fit the sub-page LMDB
        allocates up front, so it never reaches the check.
        """
        _, env = testlib.temp_env()
        db1 = env.open_db(B('db1'), dupsort=True, dupfixed=True)
        vals = [struct.pack('B', i) for i in range(256)]
        with env.begin(write=True, db=db1) as txn:
            for val in vals:
                assert txn.put(B('a'), val)
        with env.begin(db=db1) as txn:
            cur = txn.cursor()
            assert cur.set_key(B('a'))
            assert list(cur.iternext_dup()) == vals

    def test_dupfixed_value_sizes(self):
        """Duplicates beyond the initially allocated sub-page, at value
        sizes either side of sizeof(indx_t)."""
        _, env = testlib.temp_env()
        for size in (1, 2, 3, 4, 8):
            db = env.open_db(B('db%d' % size), dupsort=True, dupfixed=True)
            vals = [i.to_bytes(size, 'big')
                    for i in range(min(200, 256 ** size))]
            with env.begin(write=True, db=db) as txn:
                for val in vals:
                    assert txn.put(B('a'), val)
            with env.begin(db=db) as txn:
                cur = txn.cursor()
                assert cur.set_key(B('a'))
                assert list(cur.iternext_dup()) == vals, size


class PutTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_bad_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.abort()
        self.assertRaises(Exception,
            lambda: txn.put(B('a'), B('a')))

    def test_bad_env(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        env.close()
        self.assertRaises(Exception,
            lambda: txn.put(B('a'), B('a')))

    def test_ro_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        self.assertRaises(lmdb.ReadonlyError,
            lambda: txn.put(B('a'), B('a')))

    def test_empty_key_value(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        self.assertRaises(lmdb.BadValsizeError,
            lambda: txn.put(B(''), B('a')))

    def test_dupsort(self):
        _, env = testlib.temp_env()

    def test_dupdata_no_dupsort(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        assert txn.put(B('a'), B('a'), dupdata=True)
        assert txn.put(B('a'), B('b'), dupdata=True)
        txn.get(B('a'))


class ReplaceTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_bad_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.abort()
        self.assertRaises(Exception,
            lambda: txn.replace(B('a'), B('a')))

    def test_bad_env(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        env.close()
        self.assertRaises(Exception,
            lambda: txn.replace(B('a'), B('a')))

    def test_ro_txn(self):
        _, env = testlib.temp_env()
        txn = env.begin()
        self.assertRaises(lmdb.ReadonlyError,
            lambda: txn.replace(B('a'), B('a')))

    def test_empty_key_value(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        self.assertRaises(lmdb.BadValsizeError,
            lambda: txn.replace(B(''), B('a')))

    def test_dupsort_noexist(self):
        _, env = testlib.temp_env()
        db = env.open_db(B('db1'), dupsort=True)
        txn = env.begin(write=True, db=db)
        assert None is txn.replace(B('a'), B('x'))
        assert B('x') == txn.replace(B('a'), B('y'))
        assert B('y') == txn.replace(B('a'), B('z'))
        cur = txn.cursor()
        assert cur.set_key(B('a'))
        assert [B('z')] == list(cur.iternext_dup())

    def test_dupsort_del_none(self):
        _, env = testlib.temp_env()
        db = env.open_db(B('db1'), dupsort=True)
        with env.begin(write=True, db=db) as txn:
            assert txn.put(B('a'), B('a'))
            assert txn.put(B('a'), B('b'))
            cur = txn.cursor()
            assert cur.set_key(B('a'))
            assert [B('a'), B('b')] == list(cur.iternext_dup())
            assert txn.delete(B('a'), None)  # type: ignore[arg-type]

    def test_dupdata_no_dupsort(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        assert txn.put(B('a'), B('a'), dupdata=True)
        assert txn.put(B('a'), B('b'), dupdata=True)
        txn.get(B('a'))


class DoubleWriteTxnTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_double_write_txn_raises(self):
        '''Same-thread double write txn must be rejected to prevent deadlock.'''
        _, env = testlib.temp_env()
        txn1 = env.begin(write=True)
        self.assertRaises(lmdb.Error,
            lambda: env.begin(write=True))
        txn1.abort()

    def test_write_txn_after_abort(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.abort()
        txn2 = env.begin(write=True)
        txn2.abort()

    def test_write_txn_after_commit(self):
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        txn.commit()
        txn2 = env.begin(write=True)
        txn2.abort()

    def test_nested_write_txn_allowed(self):
        _, env = testlib.temp_env()
        parent = env.begin(write=True)
        child = env.begin(write=True, parent=parent)
        child.abort()
        parent.abort()

    def test_readonly_child_txn(self):
        '''Issue #496: LMDB 1.0 supports read-only children of a write txn;
        0.9 does not, and says so.  It used to segfault on the C extension
        (the child was reset into the spare cache) and silently return an
        unrelated snapshot on CFFI.'''
        _, env = testlib.temp_env()
        parent = env.begin(write=True)
        parent.put(B('k'), B('v'))
        if env.lib_version()[0] < 1:
            self.assertRaises(lmdb.InvalidParameterError,
                              lambda: env.begin(parent=parent))
            parent.abort()
            return
        children = [env.begin(parent=parent) for _ in range(2)]
        for child in children:
            self.assertEqual(child.get(B('k')), B('v'))  # sees parent write
        children[0].abort()
        children[1].commit()
        # A finished child is not recycled as a top-level snapshot.
        with env.begin() as txn:
            self.assertIsNone(txn.get(B('k')))
        parent.commit()
        with env.begin() as txn:
            self.assertEqual(txn.get(B('k')), B('v'))

    def test_child_invalid_after_parent_finishes(self):
        '''Issue #496: finishing a parent finishes its children first, so a
        child used afterwards raises instead of touching freed memory.'''
        for finish in ('abort', 'commit'):
            _, env = testlib.temp_env()
            parent = env.begin(write=True)
            child = env.begin(write=True, parent=parent)
            child.put(B('k'), B('v'))
            getattr(parent, finish)()
            self.assertRaises(lmdb.Error, lambda: child.get(B('k')))
            child.abort()  # no-op on a finished transaction
            # The child's write was discarded with it, not committed.
            with env.begin() as txn:
                self.assertIsNone(txn.get(B('k')))
            env.close()

    def test_child_does_not_release_parent_write_slot(self):
        '''Issue #496: ending a child write txn must not mark the parent's
        write lock as released (it used to clear the owner on the C
        extension, letting a second top-level writer start on this
        thread and deadlock).'''
        _, env = testlib.temp_env()
        parent = env.begin(write=True)
        env.begin(write=True, parent=parent).commit()
        self.assertRaises(lmdb.Error, lambda: env.begin(write=True))
        parent.abort()

    def test_nested_txn_parent_from_other_env(self):
        _, env1 = testlib.temp_env()
        _, env2 = testlib.temp_env()
        parent = env1.begin(write=True)
        self.assertRaises(lmdb.InvalidParameterError,
                          lambda: env2.begin(write=True, parent=parent))
        parent.abort()

    def test_explicit_finish_inside_with(self):
        '''Issue #497: commit()/abort() inside a with-block finishes the
        transaction; leaving the block is then a no-op on both
        implementations, and an exception from the block still
        propagates.'''
        for finish in ('commit', 'abort'):
            _, env = testlib.temp_env()
            with env.begin(write=True) as txn:
                txn.put(B('k'), B('v'))
                getattr(txn, finish)()
            with env.begin() as txn:
                expected = B('v') if finish == 'commit' else None
                self.assertEqual(txn.get(B('k')), expected)

            def raising():
                with env.begin(write=True) as txn:
                    getattr(txn, finish)()
                    raise ValueError('from the block')
            self.assertRaises(ValueError, raising)
            env.close()

    def test_write_txn_after_context_manager(self):
        _, env = testlib.temp_env()
        with env.begin(write=True) as txn:
            txn.put(B('key'), B('val'))
        txn2 = env.begin(write=True)
        txn2.abort()

    def test_write_txn_after_context_manager_exception(self):
        _, env = testlib.temp_env()
        try:
            with env.begin(write=True) as txn:
                raise ValueError('test')
        except ValueError:
            pass
        txn2 = env.begin(write=True)
        txn2.abort()

    def test_same_thread_second_write_txn_raises(self):
        '''A second top-level write txn on the same thread would deadlock on
        LMDB's writer mutex, so both implementations raise instead.'''
        _, env = testlib.temp_env()
        txn = env.begin(write=True)
        self.assertRaises(lmdb.Error, lambda: env.begin(write=True))
        txn.abort()
        env.begin(write=True).abort()

    def test_cross_thread_write_txn_blocks(self):
        '''Issues #427, #500: cross-thread write txns should block, not
        error, on both implementations.'''
        import threading
        _, env = testlib.temp_env()
        results = []

        def writer():
            with env.begin(write=True) as txn:
                txn.put(B('from_thread'), B('val'))
            results.append('ok')

        # Hold write txn on main thread, start writer thread
        txn1 = env.begin(write=True)
        txn1.put(B('from_main'), B('val'))
        t = threading.Thread(target=writer)
        t.start()
        # Give the thread a moment to block on the write lock
        t.join(timeout=0.1)
        self.assertTrue(t.is_alive(),
            "Writer thread should be blocking, not finished")
        # Release main txn — thread should unblock and complete
        txn1.commit()
        t.join(timeout=60)  # generous: a slow disk can stall a commit
        self.assertFalse(t.is_alive())
        self.assertEqual(results, ['ok'])

    def _abort_while_writer_waits(self, finish):
        '''Run `finish(txn)` on a write txn while another thread waits in
        begin(write=True).  Both run on helper threads so a deadlock fails
        the test instead of hanging the suite.'''
        import threading
        _, env = testlib.temp_env()
        holding = threading.Event()
        results = []

        def holder():
            txn = env.begin(write=True)
            txn.put(B('from_holder'), B('val'))
            holding.set()
            time.sleep(0.2)  # let the waiter block in begin()
            try:
                finish(txn)
            except ValueError:
                pass
            results.append('holder')

        def waiter():
            holding.wait()
            with env.begin(write=True) as txn:
                txn.put(B('from_waiter'), B('val'))
            results.append('waiter')

        threads = [threading.Thread(target=holder, daemon=True),
                   threading.Thread(target=waiter, daemon=True)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
            self.assertFalse(t.is_alive(), 'deadlocked (issue #495)')
        self.assertEqual(sorted(results), ['holder', 'waiter'])
        with env.begin() as txn:
            self.assertIsNone(txn.get(B('from_holder')))
            self.assertEqual(txn.get(B('from_waiter')), B('val'))

    def test_abort_while_other_thread_waits_to_write(self):
        '''Issue #495: abort() must not wait for another thread's blocked
        begin(write=True), which is waiting for this abort.'''
        self._abort_while_writer_waits(lambda txn: txn.abort())

    def test_with_exception_while_other_thread_waits_to_write(self):
        '''Issue #495: a with-block exiting on an exception aborts, and must
        not deadlock against a writer waiting on another thread.'''
        def finish(txn):
            with txn:
                raise ValueError('test')
        self._abort_while_writer_waits(finish)


class LeakTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def test_open_close(self):
        temp_dir = testlib.temp_dir()
        env = lmdb.open(temp_dir)
        with env.begin() as txn:
            pass
        env.close()
        r1 = weakref.ref(env)
        r2 = weakref.ref(txn)
        env = None
        txn = None
        testlib.debug_collect()
        assert r1() is None
        assert r2() is None


if __name__ == '__main__':
    unittest.main()
