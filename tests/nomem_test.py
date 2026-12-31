#
# Copyright 2026 The py-lmdb authors, all rights reserved.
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


# Fail one allocation at a time inside a call and check that the C extension
# either succeeds or raises MemoryError, never crashing or raising SystemError.

import importlib
import types
import typing
import unittest

import testlib

import lmdb

_testcapi = None  # type: typing.Optional[types.ModuleType]
try:
    _testcapi = importlib.import_module('_testcapi')
except ImportError:
    _testcapi = None

HAVE_NOMEMORY = (lmdb.Environment.__module__ != 'lmdb.cffi' and
                 hasattr(_testcapi, 'set_nomemory'))


def fail_each_allocation(test, fn, limit=5000, clean_runs=20):
    capi = _testcapi
    assert capi is not None
    fn()  # build any lazily initialised state outside the failing window
    clean = 0
    for n in range(limit):
        capi.set_nomemory(n, n + 1)
        try:
            fn()
        except MemoryError:
            clean = 0
            continue
        finally:
            capi.remove_mem_hooks()
        clean += 1
        if clean == clean_runs:
            return
    test.fail('call kept failing after %d allocations' % limit)


KEYS = [b'k%02d' % i for i in range(8)]


@unittest.skipUnless(HAVE_NOMEMORY, 'needs _testcapi.set_nomemory and '
                                    'the C extension')
class NoMemoryTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def setUp(self):
        _, self.env = testlib.temp_env()
        self.plain = self.env.open_db(b'plain')
        self.dup = self.env.open_db(b'dup', dupsort=True)
        self.dfx = self.env.open_db(b'dfx', dupsort=True, dupfixed=True)
        with self.env.begin(write=True) as txn:
            for k in KEYS:
                txn.put(k, b'v' + k, db=self.plain)
                for v in (b'A', b'B', b'C'):
                    txn.put(k, v, db=self.dup)
                    txn.put(k, v, db=self.dfx)

    def check(self, fn, db=None, write=False):
        # Each attempt gets a fresh transaction and cursor, all inside the
        # failing window, so begin() and cursor() are covered too.
        db = db or self.plain
        for buffers in (False, True):
            def attempt():
                txn = self.env.begin(write=write, buffers=buffers, db=db)
                try:
                    fn(txn, txn.cursor())
                finally:
                    txn.abort()
            fail_each_allocation(self, attempt)

    def test_env_methods(self):
        for name in ('flags', 'info', 'stat', 'readers', 'path',
                     'max_key_size', 'max_readers'):
            fail_each_allocation(self, getattr(self.env, name))

    def test_db_flags(self):
        fail_each_allocation(self, self.dup.flags)

    def test_open_db(self):
        fail_each_allocation(self, lambda: self.env.open_db(b'plain'))

    def test_txn_reads(self):
        self.check(lambda t, c: (t.get(b'k01'), t.get(b'zz', default=1),
                                 t.stat(self.plain), t.id()))

    def test_txn_writes(self):
        self.check(lambda t, c: (t.put(b'new', b'v'), t.replace(b'k01', b'x'),
                                 t.pop(b'k02'), t.delete(b'k03')), write=True)

    def test_cursor_positioning(self):
        def fn(t, c):
            c.first(); c.item(); c.next(); c.key(); c.value()
            c.last(); c.prev(); c.set_key(b'k03'); c.set_range(b'k035')
            c.get(b'k04'); c.count()
        self.check(fn, db=self.dup)

    def test_cursor_dup_positioning(self):
        def fn(t, c):
            c.set_key(b'k03'); c.next_dup(); c.last_dup(); c.prev_dup()
            c.first_dup(); c.next_nodup(); c.prev_nodup()
            c.set_key_dup(b'k03', b'B'); c.set_range_dup(b'k03', b'AA')
        self.check(fn, db=self.dup)

    def test_cursor_writes(self):
        def fn(t, c):
            c.put(b'k03', b'Z'); c.replace(b'k04', b'Y'); c.pop(b'k05')
            c.set_key(b'k06'); c.delete()
            c.putmulti([(b'k01', b'X'), (b'n1', b'Y')])
        self.check(fn, db=self.dup, write=True)

    def test_cursor_iteration(self):
        def fn(t, c):
            for kw in ({}, {'values': False}, {'keys': False}):
                list(c.iternext(**kw)); list(c.iterprev(**kw))
            c.set_key(b'k03'); list(c.iternext_dup())
            c.set_key(b'k03'); list(c.iterprev_dup())
            list(c.iternext_nodup()); list(c.iterprev_nodup())
            list(t.cursor())
        self.check(fn, db=self.dup)

    def test_getmulti(self):
        self.check(lambda t, c: (c.getmulti(KEYS + [b'zz']),
                                 c.getmulti(KEYS, values=False)))
        self.check(lambda t, c: c.getmulti(KEYS, dupdata=True), db=self.dup)
        self.check(lambda t, c: (
            c.getmulti(KEYS, dupdata=True, dupfixed_bytes=1),
            c.getmulti(KEYS, dupdata=True, dupfixed_bytes=1, keyfixed=True)),
            db=self.dfx)


if __name__ == '__main__':
    unittest.main()
