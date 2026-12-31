import sys
import unittest

import testlib, struct
from testlib import KEYSFIXED, ITEMS_MULTI_FIXEDKEY
from testlib import putBigDataMultiFixed

class GetMultiTestBase(unittest.TestCase):

    dupsort = None  # type: bool | None
    dupfixed = None  # type: bool | None
    buffers = False

    def tearDown(self):
        testlib.cleanup()

    def setUp(self):
        self.db_key = "testdb".encode('utf-8')
        self.path, self.env = testlib.temp_env(max_dbs=1)
        self.txn = self.env.begin(write=True, buffers=self.buffers)
        self.db = self.env.open_db(
            key=self.db_key, txn=self.txn,
            dupsort=self.dupsort,  # type: ignore[arg-type]
            dupfixed=self.dupfixed  # type: ignore[arg-type]
            )
        putBigDataMultiFixed(self.txn, db=self.db)
        self.c = self.txn.cursor(db=self.db)

    def matchList(self, ls_a, ls_b):
        return ((not (ls_a or ls_b)) or
            (ls_a and ls_b and all(map(lambda x, y: x == y, ls_a, ls_b))))


class GetMultiTestNoDupsortNoDupfixed(GetMultiTestBase):

    ITEMS2_MULTI_NODUP = ITEMS_MULTI_FIXEDKEY[1::2]
    dupsort = False
    dupfixed = False

    def testGetMulti(self):
        test_list = self.c.getmulti(KEYSFIXED)  # type: ignore[arg-type]
        self.assertEqual(self.matchList(test_list, self.ITEMS2_MULTI_NODUP), True)


class GetMultiTestValuesOff(GetMultiTestBase):
    """Test getmulti(values=False) returns flat list of found keys."""

    dupsort = False
    dupfixed = False

    def testValuesOff(self):
        test_list = self.c.getmulti(KEYSFIXED, values=False)  # type: ignore[arg-type]
        self.assertIsInstance(test_list, list)
        self.assertEqual(len(test_list), len(KEYSFIXED))
        for k in test_list:
            if not self.buffers:
                self.assertIsInstance(k, bytes)
            self.assertIn(bytes(k), KEYSFIXED)

    def testValuesOffMissing(self):
        """Missing keys are skipped."""
        search_keys = list(KEYSFIXED) + [b'zzz_missing']
        test_list = self.c.getmulti(search_keys, values=False)
        self.assertEqual(len(test_list), len(KEYSFIXED))

    def testValuesOffEmpty(self):
        """Empty key list returns empty list."""
        test_list = self.c.getmulti([], values=False)
        self.assertEqual(test_list, [])


class GetMultiTestDupsortNoDupfixed(GetMultiTestBase):

    dupsort = True
    dupfixed = False

    def testGetMulti(self):
        test_list = self.c.getmulti(KEYSFIXED, dupdata=True)  # type: ignore[arg-type]
        self.assertEqual(self.matchList(test_list, ITEMS_MULTI_FIXEDKEY), True)

    def testValuesOffNoDupdata(self):
        """values=False works on dupsort DB when dupdata=False."""
        test_list = self.c.getmulti(KEYSFIXED, values=False)  # type: ignore[arg-type]
        self.assertIsInstance(test_list, list)
        self.assertEqual(len(test_list), len(KEYSFIXED))

    def testValuesOffDupdataRaises(self):
        """values=False with dupdata=True raises."""
        self.assertRaises(Exception, self.c.getmulti,
                          KEYSFIXED, dupdata=True, values=False)


class GetMultiTestDupsortDupfixed(GetMultiTestBase):

    dupsort = True
    dupfixed = True

    def testGetMulti(self):
        test_list = self.c.getmulti(KEYSFIXED, dupdata=True, dupfixed_bytes=1)  # type: ignore[arg-type]
        self.assertEqual(self.matchList(test_list, ITEMS_MULTI_FIXEDKEY), True)

class GetMultiTestDupsortDupfixedKeyfixed(GetMultiTestBase):

    dupsort = True
    dupfixed = True

    def testGetMulti(self):
        val_bytes = 1
        arr = bytearray(self.c.getmulti(
            KEYSFIXED, dupdata=True,  # type: ignore[arg-type]
            dupfixed_bytes=val_bytes, keyfixed=True
        ))
        asserts = []
        for i, kv in enumerate(ITEMS_MULTI_FIXEDKEY):
            key, val = kv
            asserts.extend((
                struct.pack('b', arr[i*2]) == key,
                struct.pack('b', arr[i*2+1]) == val
            ))
        self.assertEqual(all(asserts), True)

    def testGetMultiBuffers(self):
        # CFFI raised TypeError for keyfixed=True with buffers=True.
        expected = bytes(self.c.getmulti(
            KEYSFIXED, dupdata=True,  # type: ignore[arg-type]
            dupfixed_bytes=1, keyfixed=True))
        self.txn.commit()
        with self.env.begin(db=self.db, buffers=True) as txn:
            got = bytes(txn.cursor().getmulti(
                KEYSFIXED, dupdata=True,  # type: ignore[arg-type]
                dupfixed_bytes=1, keyfixed=True))
        self.assertEqual(got, expected)


class GetMultiDupfixedChecks(GetMultiTestBase):

    dupsort = True
    dupfixed = True

    def test_wrong_dupfixed_bytes_raises(self):
        for keyfixed in (False, True):
            self.assertRaises(
                ValueError, self.c.getmulti, KEYSFIXED,
                dupdata=True, dupfixed_bytes=3, keyfixed=keyfixed)

    def test_buffers_values_are_buffers(self):
        expected = self.c.getmulti(KEYSFIXED, dupdata=True, dupfixed_bytes=1)
        self.txn.commit()
        with self.env.begin(db=self.db, buffers=True) as txn:
            got = txn.cursor().getmulti(
                KEYSFIXED, dupdata=True, dupfixed_bytes=1)
            self.assertFalse(any(isinstance(v, bytes) for _, v in got))
            self.assertEqual([(bytes(k), bytes(v)) for k, v in got], expected)


class GetMultiKeyfixedMixedKeySizes(unittest.TestCase):
    """keyfixed=True packs a structured array assuming every key is the width
    of the first; keys of differing size must be rejected rather than silently
    reading past a shorter key."""

    def tearDown(self):
        testlib.cleanup()

    def test_mixed_key_sizes_raises(self):
        _, env = testlib.temp_env(max_dbs=1)
        with env.begin(write=True) as txn:
            db = env.open_db(b'mixed', txn=txn, dupsort=True, dupfixed=True)
            txn.put(b'a', struct.pack('b', 1), db=db)      # 1-byte key
            txn.put(b'bb', struct.pack('b', 2), db=db)     # 2-byte key
            c = txn.cursor(db=db)
            self.assertRaises(
                ValueError, c.getmulti, [b'a', b'bb'],
                dupdata=True, dupfixed_bytes=1, keyfixed=True)

    @unittest.skipUnless(hasattr(sys, 'getallocatedblocks'),
                         'needs sys.getallocatedblocks (CPython)')
    def test_mixed_key_sizes_no_leak(self):
        # The error exit leaked the key object (#520).
        _, env = testlib.temp_env(max_dbs=1)
        with env.begin(write=True) as txn:
            db = env.open_db(b'mixed', txn=txn, dupsort=True, dupfixed=True)
            txn.put(b'a' * 16, b'\x01', db=db)
            txn.put(b'b' * 256, b'\x02', db=db)
            c = txn.cursor(db=db)

            def call():
                try:
                    c.getmulti([b'a' * 16, b'b' * 256], dupdata=True,
                               dupfixed_bytes=1, keyfixed=True)
                except ValueError:
                    pass

            call()
            before = sys.getallocatedblocks()
            for _ in range(1000):
                call()
            self.assertLess(sys.getallocatedblocks() - before, 100)



# The same tests in a buffers=True transaction.
class GetMultiTestNoDupsortNoDupfixedBuffers(GetMultiTestNoDupsortNoDupfixed):
    buffers = True


class GetMultiTestValuesOffBuffers(GetMultiTestValuesOff):
    buffers = True


class GetMultiTestDupsortNoDupfixedBuffers(GetMultiTestDupsortNoDupfixed):
    buffers = True


class GetMultiTestDupsortDupfixedBuffers(GetMultiTestDupsortDupfixed):
    buffers = True


class GetMultiTestDupsortDupfixedKeyfixedBuffers(
        GetMultiTestDupsortDupfixedKeyfixed):
    buffers = True


if __name__ == '__main__':
    unittest.main()
