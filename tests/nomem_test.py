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


@unittest.skipUnless(HAVE_NOMEMORY, 'needs _testcapi.set_nomemory and '
                                    'the C extension')
class NoMemoryTest(unittest.TestCase):
    def tearDown(self):
        testlib.cleanup()

    def setUp(self):
        _, self.env = testlib.temp_env()
        self.db = self.env.open_db(b'db', dupsort=True)

    def test_env_flags(self):
        fail_each_allocation(self, self.env.flags)

    def test_db_flags(self):
        fail_each_allocation(self, self.db.flags)


if __name__ == '__main__':
    unittest.main()
