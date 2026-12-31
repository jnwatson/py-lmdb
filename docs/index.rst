
lmdb
====

.. currentmodule:: lmdb

.. toctree::
    :hidden:
    :maxdepth: 2

This is a universal Python binding for the `LMDB 'Lightning' Database
<http://lmdb.tech/>`_. Two variants are provided and automatically selected
during install: a `CFFI <https://cffi.readthedocs.io/>`_ variant
that supports `PyPy <http://www.pypy.org/>`_ and all versions of CPython >=3.9,
and a C extension that supports CPython >=3.9. Both variants provide the same
interface.

LMDB is a tiny database with some excellent properties:

* Ordered map interface (keys are always lexicographically sorted).
* Reader/writer transactions: readers don't block writers, writers don't block
  readers. Each environment supports one concurrent write transaction.
* Read transactions are extremely cheap.
* Environments may be opened by multiple processes on the same host, making it
  ideal for working around Python's `GIL
  <http://wiki.python.org/moin/GlobalInterpreterLock>`_.
* Multiple named databases may be created with transactions covering all
  named databases.
* Memory mapped, allowing for zero copy lookup and iteration. This is
  optionally exposed to Python using the :py:class:`memoryview` interface.
* Maintenance requires no external process or background threads.
* No application-level caching is required: LMDB fully exploits the operating
  system's buffer cache.


When to use py-lmdb
++++++++++++++++++++

Python has several key-value and embedded database options.  LMDB fills a
specific niche — here is how it compares.

**vs. dbm (shelve, gdbm, ndbm)**

The ``dbm`` family ships with Python and provides a simple ``dict``-like
interface.  LMDB is faster for read-heavy workloads (zero-copy reads via
``mmap``), supports concurrent readers without locking, provides ACID
transactions, and allows multiple processes to share a database safely.
``dbm`` databases do not support transactions and offer no crash-safety
guarantees.  Choose ``dbm`` only when simplicity matters more than
performance or durability.

**vs. SQLite**

SQLite is a full relational database with SQL, joins, indexes, and
aggregation.  If your data is naturally relational, SQLite is the better
choice.  LMDB is a *key-value store* — it has no query language, no schema,
and no secondary indexes.  Where LMDB excels is raw throughput: reads are
memory-mapped with zero system calls, and readers never block writers.
LMDB is a good fit when you need a fast persistent ordered map rather
than a relational database — for example, caches, lookup tables, message
queues, or ML feature stores.

**vs. Redis**

Redis is an in-memory data-structure server accessed over the network.
LMDB is an embedded library — no server, no network round-trips, no
serialization overhead.  LMDB data is persistent on disk by default, while
Redis persistence is optional and adds latency.  LMDB can also handle
datasets much larger than available RAM (the OS pages data in and out
transparently), whereas Redis requires all data to fit in memory.  Use
Redis when you need shared state across machines, pub/sub, expiration, or
its rich data structures (lists, sets, sorted sets).  Use LMDB when you
need fast local persistence within a single machine.

**vs. RocksDB (python-rocksdb)**

RocksDB is an LSM-tree store optimized for write-heavy workloads.  It
can sustain higher write throughput than LMDB, especially for large
datasets that exceed RAM.  LMDB uses a B+ tree with copy-on-write, giving
it consistently fast reads and predictable latency — there are no
background compactions that can cause latency spikes.  LMDB's read path
is a simple ``mmap`` lookup with no copying, making it significantly
faster for read-dominated workloads.  RocksDB also has a much larger
dependency footprint.

**vs. pickle / JSON files**

Serializing a Python ``dict`` to a pickle or JSON file is the simplest
form of persistence, but it requires loading the entire dataset into memory
and rewriting the whole file on every save.  Pickle files are typically more
space-efficient since they have no page overhead or free-space tracking.
LMDB reads and writes individual records without loading the full dataset,
supports concurrent readers, and provides crash-safe transactions.  For
anything beyond a small configuration file, LMDB is dramatically faster
and more robust.

**Summary**

.. list-table::
   :header-rows: 1
   :widths: 18 12 12 12 12 12 12

   * -
     - py-lmdb
     - pickle
     - dbm
     - SQLite
     - Redis
     - RocksDB
   * - ACID transactions
     - Yes
     - No
     - No
     - Yes
     - No
     - Yes
   * - Concurrent readers
     - Lock-free
     - No
     - No
     - WAL mode
     - Yes
     - Yes
   * - Read performance
     - Excellent
     - Poor
     - Fair
     - Good
     - Good
     - Good
   * - Write performance
     - Good
     - Poor
     - Fair
     - Good
     - Excellent
     - Excellent
   * - Larger than RAM
     - Yes
     - No
     - Yes
     - Yes
     - No
     - Yes
   * - Embedded (no server)
     - Yes
     - Yes
     - Yes
     - Yes
     - No
     - Yes
   * - Multi-process safe
     - Yes
     - No
     - No
     - Yes
     - N/A
     - Yes
   * - Zero-copy reads
     - Yes
     - No
     - No
     - No
     - No
     - No


Installation: binary wheels
+++++++++++++++++++++++++++

Binary wheels are published via PyPI for Linux (glibc), macOS and Windows,
allowing the binding to be installed via pip without the need for a compiler
to be present. The binary releases statically link against both bundled
versions of LMDB.

Wheels are also published for the free-threaded builds of CPython (3.14 and
later), but py-lmdb has not yet declared that it is safe to run without the
GIL. Importing the C extension, which is what the wheels contain, on a
free-threaded interpreter therefore re-enables the GIL, with a
``RuntimeWarning``, and it then behaves as on a regular build. Forcing the GIL
off with ``PYTHON_GIL=0`` or ``-X gil=0`` is unsupported, as is selecting the
CFFI implementation (``LMDB_FORCE_CFFI=1``) on a free-threaded interpreter,
which leaves the GIL off.

To install:

    ::

        pip install lmdb


Installation: from source
+++++++++++++++++++++++++

A compiler is needed only when no wheel matches the platform (for example on
musl-based Linux), or to build with any of the options below.

For convenience, both supported versions of LMDB (0.9.x and 1.0.x; see `LMDB
versions`_) are bundled with the binding and built statically by default. If
your system distribution includes LMDB, set the ``LMDB_FORCE_SYSTEM``
environment variable, and optionally ``LMDB_INCLUDEDIR`` and ``LMDB_LIBDIR``,
before building; this produces a build with a single engine, matching the
system library's version.

By default, the bundled LMDB libraries are patched before building.  The
patches (located in ``lib/py-lmdb/`` and ``lib1/py-lmdb/``) provide security
hardening, bug fixes, and the ability to copy/backup an environment under a
particular transaction.  If you prefer to build both bundled versions without
patches, set the environment variable ``LMDB_PURE``.

The CFFI variant depends on CFFI, which in turn depends on ``libffi``, which
may need to be installed from a package. On CPython, both variants additionally
depend on the CPython development headers. On Debian/Ubuntu:

    ::

        apt-get install libffi-dev python3-dev build-essential

On openSUSE:

    ::

        zypper install libffi-devel python3-devel gcc gcc-c++ make

To build the C extension from source, ensure a C compiler and ``pip`` are
available and type:

    ::

        pip install --no-binary lmdb lmdb

The CFFI variant may be used on CPython by setting the ``LMDB_FORCE_CFFI``
environment variable before installation, or, for an installation built from
source, before module import:

    ::

        >>> import os
        >>> os.environ['LMDB_FORCE_CFFI'] = '1'

        >>> # CFFI variant is loaded.
        >>> import lmdb


Getting Help
++++++++++++

Before getting in contact, please ensure you have thoroughly reviewed this
documentation, and if applicable, the associated
`official Doxygen documentation <http://lmdb.tech/doc/>`_.

If you have found a bug or have a question, please report it on the
`GitHub issue tracker <https://github.com/jnwatson/py-lmdb/issues>`_.


LMDB versions
+++++++++++++

py-lmdb bundles two binary-incompatible LMDB releases and links both into a
single extension module:

* **LMDB 0.9.x**, which reads and writes data format v1.
* **LMDB 1.0.x**, which reads and writes data format v3.

The two formats are mutually unreadable: LMDB 1.0 has no support for opening
0.9 files and vice versa, and the two cannot share an environment even for
reading.  Migration is via ``mdb_dump`` on the old version followed by
``mdb_load`` on the new one.

py-lmdb hides this from callers.  Each :py:class:`Environment` is bound to one
engine when it is constructed:

* Opening an **existing** environment reads the data file's format version and
  selects the matching engine automatically.  Files written by either version
  just work.
* Creating a **new** environment uses LMDB 0.9 by default, so databases stay
  readable by other tools and by older py-lmdb releases.

Pass ``lib_version=`` to :py:func:`lmdb.open` to choose explicitly — ``0`` for
0.9.x, ``1`` for 1.0.x.  It applies only when creating a new environment; for
an existing one, leave it unset and the file's own format is detected.
Passing a version that does not match an existing file raises
:py:class:`lmdb.InvalidError` rather than converting anything::

    env = lmdb.open('/tmp/db', lib_version=1)   # new database in v3 format

:py:meth:`Environment.lib_version` reports the engine backing an environment,
and :py:func:`lmdb.version` accepts ``lib_version=`` to report either bundled
version.  Setting the ``LMDB_DEFAULT_LIB_VERSION`` environment variable
changes the default for new environments process-wide, which is mainly useful
for testing an application against both engines.

The exception hierarchy, buffer semantics and object types are shared across
engines, so ``except lmdb.Error`` and ``isinstance`` checks behave identically
whichever engine is in use.  In particular, writing in a read-only transaction
raises :py:class:`lmdb.ReadonlyError` on both, even though the underlying
error code differs (0.9 reports ``EACCES``, 1.0 ``MDB_IS_READONLY``).

Two differences do remain visible:

* LMDB 1.0 defines error codes 0.9 does not, so
  :py:class:`lmdb.ProblemError`, :py:class:`lmdb.BadChecksumError`,
  :py:class:`lmdb.CryptoFailError` and :py:class:`lmdb.EnvEncryptionError`
  can only be raised by a 1.0 environment.  They are always defined on a
  bundled build, so ``except lmdb.ProblemError`` is safe to write even in
  code that only ever opens 0.9 databases.
* LMDB 1.0 stores sub-database names with a trailing NUL byte where 0.9 does
  not.  :py:meth:`Environment.dbs` strips it so it returns the same names on
  either engine, but the raw byte is still there if you iterate the main
  database yourself with a cursor.

Building with ``LMDB_FORCE_SYSTEM=1`` produces a single-engine build against
whatever version the system ``liblmdb`` provides.  ``lib_version=`` then
accepts only that version.  When that system library is 0.9, the C extension
does not define the 1.0-only exception classes above (the CFFI variant always
defines them), so portable code should look them up with
``getattr(lmdb, 'ProblemError', ())``.


Named Databases
+++++++++++++++

Named databases require the ``max_dbs=`` parameter to be provided when calling
:py:func:`lmdb.open` or :py:class:`lmdb.Environment`. The limit is not stored
in the environment, so every process (and every :py:class:`Environment`
instance) that uses named databases must pass it.

Once a correctly configured :py:class:`Environment` is created, new named
databases may be created via :py:meth:`Environment.open_db`.

Existing named databases can be listed with :py:meth:`Environment.dbs`.  This
works by iterating the main database and attempting to open each key as a named
database.  It only returns reliable results when the main database is **not**
also used to store regular key-value pairs — do not mix named databases with
application keys in the main database.


Cursors & iteration
++++++++++++++++++++

A :py:class:`Cursor` provides fine-grained navigation over the key-value pairs
in a database.  Cursors are created from a transaction and share its lifetime.

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            ...  # use the cursor

Full scan
#########

Iterate every key-value pair in the database:

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            for key, value in cur.iternext():
                print(key, value)

:py:meth:`~Cursor.iternext` starts from the first key if the cursor is
unpositioned, or from the current position otherwise.  Use
:py:meth:`~Cursor.iterprev` for reverse iteration (starts from the last key):

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            for key, value in cur.iterprev():
                print(key, value)        # last key first

The ``keys`` and ``values`` parameters control what is yielded.  Passing
``values=False`` avoids touching value data, which can be faster when you only
need keys:

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            for key in cur.iternext(values=False):
                print(key)

Range queries
#############

:py:meth:`~Cursor.set_range` seeks to the first key **greater than or equal
to** the given key, enabling range scans and prefix scans:

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            # Iterate all keys from b'order-100' onward:
            if cur.set_range(b'order-100'):
                for key, value in cur.iternext():
                    print(key, value)

For prefix scanning, combine ``set_range`` with a key check:

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            prefix = b'user:'
            if cur.set_range(prefix):
                for key, value in cur.iternext():
                    if not key.startswith(prefix):
                        break
                    print(key, value)

Exact lookup
############

:py:meth:`~Cursor.set_key` seeks to an exact key.  It returns ``True`` if the
key exists, ``False`` otherwise.  :py:meth:`~Cursor.get` is a convenience
wrapper that returns the value directly (or a default):

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            if cur.set_key(b'mykey'):
                print(cur.value())     # the value

            # Or more concisely via Transaction.get():
            val = txn.get(b'mykey')    # returns None if missing

Batch reads
###########

:py:meth:`~Cursor.getmulti` looks up multiple keys in a single call, returning
a list of ``(key, value)`` tuples for each key found:

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            results = cur.getmulti([b'key1', b'key2', b'key3'])
            for key, value in results:
                print(key, value)

Keys that do not exist are silently skipped.

Batch writes
############

:py:meth:`~Cursor.putmulti` writes multiple records efficiently.  It returns
a ``(consumed, added)`` tuple:

.. code-block:: python

    with env.begin(write=True) as txn:
        with txn.cursor() as cur:
            items = [(b'key1', b'val1'), (b'key2', b'val2')]
            consumed, added = cur.putmulti(items)

If the keys are in sorted order, pass ``append=True`` for a significant speed
improvement — LMDB skips its internal search and appends directly:

.. code-block:: python

    with env.begin(write=True) as txn:
        with txn.cursor() as cur:
            sorted_items = sorted(items)
            cur.putmulti(sorted_items, append=True)

``append=True`` requires every key to sort after all keys already in the
database and after the preceding key in the batch.  A record that breaks this
is silently skipped and not counted in ``added``.

Cursor positioning
##################

Navigation methods like :py:meth:`~Cursor.first`, :py:meth:`~Cursor.last`,
:py:meth:`~Cursor.next`, :py:meth:`~Cursor.prev`, :py:meth:`~Cursor.set_key`,
and :py:meth:`~Cursor.set_range` all return ``True`` on success and ``False``
when there is no matching element.  After a ``False`` return (or before any
positioning call) the cursor is unpositioned — :py:meth:`~Cursor.key` and
:py:meth:`~Cursor.value` return empty bytestrings.

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as cur:
            cur.first()                # True (unless DB is empty)
            print(cur.key())           # first key
            print(cur.value())         # first value

            cur.last()
            print(cur.item())          # (last_key, last_value)

            while cur.prev():          # walk backward from last
                print(cur.key())

Writing & deleting at the cursor
################################

:py:meth:`~Cursor.put` stores a record and positions the cursor on it.
:py:meth:`~Cursor.delete` removes the current record and advances to the next.
:py:meth:`~Cursor.replace` and :py:meth:`~Cursor.pop` combine a read and write
in a single call:

.. code-block:: python

    with env.begin(write=True) as txn:
        with txn.cursor() as cur:
            cur.put(b'key', b'value')

            # Overwrite, returning old value:
            old = cur.replace(b'key', b'new_value')  # returns b'value'

            # Fetch and delete in one step:
            val = cur.pop(b'key')                     # returns b'new_value'


Duplicate-sort databases
++++++++++++++++++++++++

By default each key in a database maps to exactly one value.  Opening a database
with ``dupsort=True`` allows a key to have multiple values, stored in sorted
order.  This is useful for modelling one-to-many relationships (e.g. tags per
document, edges per vertex) without encoding multiple values into a single
record.

.. code-block:: python

    env = lmdb.open('/tmp/test', max_dbs=1)
    db = env.open_db(b'edges', dupsort=True)

    with env.begin(write=True, db=db) as txn:
        txn.put(b'node1', b'node2')
        txn.put(b'node1', b'node3')
        txn.put(b'node1', b'node4')
        txn.put(b'node2', b'node5')

Duplicate values for a key are always sorted lexicographically, just like keys.
The maximum size of a duplicate value is the same as the maximum key size
(see :py:meth:`Environment.max_key_size`), because LMDB stores duplicates in a
nested B-tree that treats each value as a key internally: 511 bytes with LMDB
0.9, and derived from the page size with LMDB 1.0 (1978 bytes with 4 KiB
pages).

Reading
#######

:py:meth:`Transaction.get` returns the first (lowest-sorted) value for a key.
To access all values, use a :py:class:`Cursor`:

.. code-block:: python

    with env.begin(db=db) as txn:
        # Position on key, then iterate its values:
        with txn.cursor() as cur:
            if cur.set_key(b'node1'):
                for value in cur.iternext_dup(values=True):
                    print(value)       # b'node2', b'node3', b'node4'

        # Count values for a key:
        with txn.cursor() as cur:
            if cur.set_key(b'node1'):
                print(cur.count())     # 3

        # Check if a specific (key, value) pair exists:
        with txn.cursor() as cur:
            print(cur.set_key_dup(b'node1', b'node3'))  # True

        # Iterate all unique keys (skipping duplicates):
        with txn.cursor() as cur:
            for key in cur.iternext_nodup():
                print(key)             # b'node1', b'node2'

Batch reading with :py:meth:`Cursor.getmulti` supports ``dupdata=True`` to
return all values per key in a single call:

.. code-block:: python

    with env.begin(db=db) as txn:
        with txn.cursor() as cur:
            results = cur.getmulti([b'node1', b'node2'], dupdata=True)
            # [(b'node1', b'node2'), (b'node1', b'node3'),
            #  (b'node1', b'node4'), (b'node2', b'node5')]

Deleting
########

:py:meth:`Transaction.delete` accepts a ``value`` parameter to remove a
specific duplicate.  Without it, all values for the key are removed.
:py:meth:`Cursor.delete` takes ``dupdata=True`` to remove all values for the
current key, or ``dupdata=False`` (the default) to remove only the current
value.

.. code-block:: python

    with env.begin(write=True, db=db) as txn:
        txn.delete(b'node1', b'node3')   # remove one value
        txn.delete(b'node2')             # remove all values for key

Cursor methods
##############

The following cursor methods are specific to ``dupsort=True`` databases:

* :py:meth:`~Cursor.first_dup` / :py:meth:`~Cursor.last_dup` — move to the
  first/last value for the current key.
* :py:meth:`~Cursor.next_dup` / :py:meth:`~Cursor.prev_dup` — move to the
  next/previous value for the current key.
* :py:meth:`~Cursor.next_nodup` / :py:meth:`~Cursor.prev_nodup` — skip to
  the next/previous distinct key.
* :py:meth:`~Cursor.iternext_dup` / :py:meth:`~Cursor.iterprev_dup` — iterate
  values for the current key.
* :py:meth:`~Cursor.iternext_nodup` / :py:meth:`~Cursor.iterprev_nodup` —
  iterate distinct keys only, skipping duplicates.
* :py:meth:`~Cursor.set_key_dup` — seek to an exact ``(key, value)`` pair.
* :py:meth:`~Cursor.set_range_dup` — seek to the first ``(key, value)`` pair
  greater than or equal to a given pair.
* :py:meth:`~Cursor.count` — return the number of values for the current key.

Related flags
#############

Two additional flags modify how duplicate values are stored:

* ``dupfixed=True``: all values for a given key have the same fixed size.
  LMDB packs them more efficiently, omitting per-value size headers.  Implies
  ``dupsort=True``.

* ``integerdup=True``: values are C unsigned integers in native byte order.
  Implies ``dupsort=True`` and ``dupfixed=True``.


Storage efficiency & limits
+++++++++++++++++++++++++++

Records are grouped into pages matching the operating system's VM page size,
which is usually 4096 bytes. Each page must contain at least 2 records, in
addition to about 10 bytes per record (an 8 byte node header and a 2 byte slot)
and a page header of 16 bytes with LMDB 0.9 or 24 bytes with LMDB 1.0. Due to
this the engine is most space-efficient when the combined size of any
(8+key+value) combination stays under roughly 2KB.

When an attempt to store a record would exceed the maximum size, its value part
is written separately to one or more dedicated pages. Since the trailer of the
last page containing the record value cannot be shared with other records, it
is more efficient when large values are an approximate multiple of 4096 bytes,
minus the page header size (16 or 24 bytes, as above).

Space usage can be monitored using :py:meth:`Environment.stat`:

        ::

            >>> pprint(env.stat())
            {'branch_pages': 1040,
             'depth': 4,
             'entries': 3761848,
             'leaf_pages': 73658,
             'overflow_pages': 0,
             'psize': 4096}

This database contains 3,761,848 records and no values were spilled
(``overflow_pages``).  :py:meth:`Environment.stat` only returns information
for the default database.  If named databases are used, you must add the
results from :py:meth:`Transaction.stat` on each named database.

Record keys are limited to 511 bytes with LMDB 0.9, a compile-time constant.
With LMDB 1.0 the limit is derived from the page size: 1978 bytes with 4 KiB
pages. :py:meth:`Environment.max_key_size` reports the limit for a given
environment.


Memory usage
++++++++++++

Diagnostic tools often overreport the memory usage of LMDB databases, since the
tools poorly classify that memory. The Linux ``ps`` command ``RSS`` measurement
may report a process as having an entire database resident, causing user alarm.
While the entire database may really be resident, it is half the story.

Unlike heap memory, pages in file-backed memory maps, such as those used by
LMDB, may be efficiently reclaimed by the OS at any moment so long as the pages
in the map are `clean`. `Clean` simply means that the resident pages' contents
match the associated pages that live in the disk file that backs the mapping. A
clean mapping works exactly like a cache, and in fact it is a cache: the `OS
page cache <http://en.wikipedia.org/wiki/Page_cache>`_.

On Linux, the ``/proc/<pid>/smaps`` file contains one section for each memory
mapping in a process. To inspect the actual memory usage of an LMDB database,
look for a ``data.mdb`` entry, then observe its `Dirty` and `Clean` values.

When no write transaction is active, all pages in an LMDB database should be
marked `clean`, unless the Environment was opened with ``sync=False``, and no
explicit :py:meth:`Environment.sync` has been called since the last write
transaction, and the OS writeback mechanism has not yet opportunistically
written the dirty pages to disk.


Bytestrings
+++++++++++

This documentation uses `bytestring` to mean the :py:class:`bytes` type.
All keys and values must be :py:class:`bytes` (not :py:class:`str`).

Buffers
+++++++

Since LMDB is memory mapped it is possible to access record data without keys
or values ever being copied by the kernel, database library, or application. To
exploit this the library can be instructed to return :py:class:`memoryview`
objects instead of bytestrings by passing ``buffers=True`` to
:py:meth:`Environment.begin` or :py:class:`Transaction`.  (The CFFI variant
returns a ``cffi`` buffer object instead; it supports the same operations, but
indexing it returns a length-1 bytestring rather than an integer.)

:py:class:`memoryview` objects can be used in many places where bytestrings are
expected. They support slicing, indexing, iteration, and taking their length.
Many Python APIs will automatically convert them to bytestrings as necessary:

    ::

        >>> txn = env.begin(buffers=True)
        >>> buf = txn.get(b'somekey')
        >>> buf
        <memory at 0x10d93b970>

        >>> len(buf)
        4096
        >>> buf[0]
        97
        >>> bytes(buf[:2])
        b'ab'
        >>> value = bytes(buf)
        >>> len(value)
        4096
        >>> type(value)
        <class 'bytes'>

It is also possible to pass buffers directly to many native APIs, for example
:py:meth:`file.write`, :py:meth:`socket.socket.send`,
:py:func:`zlib.decompress` and so on. A buffer may be sliced without copying:

    ::

        >>> # Extract bytes 10 through 210:
        >>> sub_buf = buf[10:210]
        >>> len(sub_buf)
        200

In both PyPy and CPython, returned buffers *must be discarded* after their
producing transaction has completed or been modified in any way. To preserve
buffer's contents, copy it using :py:class:`bytes`:

    .. code-block:: python

        with env.begin(write=True, buffers=True) as txn:
            buf = txn.get(b'foo')          # only valid until the next write.
            buf_copy = bytes(buf)          # valid forever
            txn.delete(b'foo')             # this is a write!
            txn.put(b'foo2', b'bar2')      # this is also a write!

            print('foo: %r' % (buf,))      # ERROR! invalidated by write
            print('foo: %r' % (buf_copy,)) # OK

        print('foo: %r' % (buf,))          # ERROR! also invalidated by txn end
        print('foo: %r' % (buf_copy,))     # still OK


``writemap`` mode
+++++++++++++++++

When :py:class:`Environment` or :py:func:`open` is invoked with
``writemap=True``, the library will use a writeable memory mapping to directly
update storage. This improves performance at a cost to safety: it is possible
(though fairly unlikely) for buggy C code in the Python process to accidentally
overwrite the map, resulting in database corruption.

.. caution::

    This option may cause filesystems that don't support sparse files, such as
    HFS+ on older macOS, to immediately preallocate `map_size=` bytes of
    underlying storage when the environment is opened or closed for the first
    time.

.. caution::

    A filesystem failure (such as running out of space), will crash the Python
    process if this option is enabled.  (This is a general OS limitation, and
    not limited to LMDB).

Resource Management
+++++++++++++++++++

:py:class:`Environment`, :py:class:`Transaction`, and :py:class:`Cursor`
support the context manager protocol, allowing for robust resource cleanup in
the case of exceptions.

.. code-block:: python

    with env.begin() as txn:
        with txn.cursor() as curs:
            # do stuff
            print('key is:', curs.get(b'key'))

On CFFI it is important to use the :py:class:`Cursor` context manager, or
explicitly call :py:meth:`Cursor.close` if many cursors are created within a
single transaction. Failure to close a cursor on CFFI may cause many dead
objects to accumulate until the parent transaction is aborted or committed.


Transaction management
++++++++++++++++++++++

While any reader exists, writers cannot reuse space in the database file that
has become unused in later versions. Due to this, continual use of long-lived
read transactions may cause the database to grow without bound. A lost
reference to a read transaction will simply be aborted (and its reader slot
freed) when the :py:class:`Transaction` is eventually garbage collected. This
should occur immediately on CPython, but may be deferred indefinitely on PyPy.

However the same is *not* true for write transactions: losing a reference to a
write transaction can lead to deadlock, particularly on PyPy, since if the same
process that lost the :py:class:`Transaction` reference immediately starts
another write transaction, it will deadlock on its own lock. Subsequently the
lost transaction may never be garbage collected (since the process is now
blocked on itself) and the database will become unusable.

These problems are easily avoided by always wrapping :py:class:`Transaction` in
a ``with`` statement somewhere on the stack:

.. code-block:: python

    # Even if this crashes, txn will be correctly finalized.
    with env.begin() as txn:
        if txn.get(b'foo'):
            function_that_stashes_away_txn_ref(txn)
            function_that_leaks_txn_refs(txn)
            crash()


Threads
+++++++

``MDB_NOTLS`` mode is used exclusively, which allows read transactions to
freely migrate across threads and for a single thread to maintain multiple read
transactions. This enables mostly care-free use of read transactions, for
example when using `gevent <http://www.gevent.org/>`_.

Most objects can be safely called by a single caller from a single thread, and
usually it only makes sense to have a single caller, except in the case of
:py:class:`Environment`.

:py:class:`Environment` methods are thread-safe and may be called
concurrently.  :py:meth:`Environment.close` waits for in-flight operations, and
for a write transaction owned by another thread, to finish; it then
invalidates every transaction and cursor, and later use of them raises an
exception.

A write :py:class:`Transaction` may only be used from the thread it was created
on.

A read-only :py:class:`Transaction` can move across threads, but it cannot be
used concurrently from multiple threads.

:py:class:`Cursor` is not thread-safe, but it does not make sense to use it on
any thread except the thread that currently owns its associated
:py:class:`Transaction`.

Forking & multiprocessing
+++++++++++++++++++++++++

LMDB environments must not be used across a ``fork()`` call.  The memory map,
lock table, and file descriptors are not valid in the child process.  Attempting
to use an inherited :py:class:`Environment` in the child will corrupt the
database or crash.

py-lmdb detects ``fork()`` via a cached process ID and skips cleanup of
inherited transactions in the child, preventing the child from corrupting the
parent's state.  However, inherited :py:class:`Environment` objects are **not
usable** in the child — they must be discarded and re-opened.

The safe patterns for multiprocessing are:

1. **Open after fork**: Open a fresh :py:class:`Environment` in each child
   process.  The children can safely share the same database path.

2. **Use spawn**: Use ``multiprocessing.get_context('spawn')`` (or
   ``'forkserver'``) rather than ``fork``.  ``spawn`` starts a new Python
   interpreter, avoiding the problem entirely.  ``spawn`` is the default on
   Windows and macOS, and since Python 3.14 the default elsewhere on POSIX is
   ``forkserver``, which also avoids inheriting an open environment.
   ``fork`` remains the default only on Linux and other POSIX systems with
   Python 3.13 and earlier.

.. code-block:: python

    import multiprocessing

    import lmdb

    def worker(path):
        env = lmdb.open(path)          # open fresh in child
        with env.begin() as txn:
            print(txn.get(b'key'))
        env.close()

    if __name__ == '__main__':
        env = lmdb.open('/tmp/mydb')
        with env.begin(write=True) as txn:
            txn.put(b'key', b'value')
        env.close()                    # close before starting children

        p = multiprocessing.Process(target=worker, args=('/tmp/mydb',))
        p.start()
        p.join()

.. caution::

    If the process will be forked while an :py:class:`Environment` is open,
    leave ``max_spare_txns`` at its default of ``0``.  Cached read-only
    transactions hold a slot in the LMDB reader lock table; after ``fork()``,
    the child inherits these stale slots that it cannot clean up, which can
    exhaust the reader table.


Asyncio
+++++++

LMDB is fundamentally synchronous (memory-mapped file I/O), but py-lmdb's C
extension releases the GIL during nearly all LMDB calls, so read operations
can be offloaded to a thread pool via :meth:`asyncio.loop.run_in_executor`.  A
write transaction, however, must begin, operate and commit or abort on a single
OS thread, so it cannot simply be dispatched to a shared multi-threaded pool.

The ``lmdb.aio`` module provides thin async wrappers that handle this
automatically, giving each write transaction its own single-thread executor.
The synchronous code path is completely unaffected — this is an opt-in
import.

.. code-block:: python

    import lmdb
    import lmdb.aio

    env = lmdb.open('/tmp/mydb')
    aenv = lmdb.aio.wrap(env)

    # async context managers work naturally:
    async with aenv.begin(write=True) as txn:
        await txn.put(b'key', b'value')

    async with aenv.begin() as txn:
        val = await txn.get(b'key')

        async with txn.cursor() as cur:
            await cur.first()
            items = await cur.iternext()

Low-overhead accessors like ``key()``, ``value()``, ``item()``, ``id()``,
``path()``, and ``max_key_size()`` are called directly without dispatching to
the executor.

Iterators (``iternext()``, ``iterprev()``, etc.) are consumed in the executor
and returned as a list.

All objects support ``async with`` for lifetime management.  Write transactions
are committed on clean exit and aborted on exception, matching the synchronous
behavior.

Because LMDB transactions are not thread-safe, each
:class:`lmdb.aio.AsyncTransaction` holds an :class:`asyncio.Lock` that
serializes all operations dispatched through it (including operations on its
cursors).  This means :func:`asyncio.gather` and other forms of concurrency are
safe on the same transaction — calls are automatically queued.

.. caution::

    Do not mix synchronous and async access to the same
    :py:class:`Environment`.  Once an environment is wrapped with
    :func:`lmdb.aio.wrap`, all access should go through the async wrapper.

Handling database growth
++++++++++++++++++++++++

LMDB uses a fixed-size memory map.  When the database is full, write operations
raise :py:class:`lmdb.MapFullError`.  There are two strategies for handling
this.

**Set a large initial map size**

On 64-bit systems the map size is a virtual address reservation, not a physical
allocation — the OS only allocates pages as they are written.  It is safe to
set ``map_size`` to a value much larger than the current data (e.g. several
GiB) when opening the environment:

.. code-block:: python

    # Reserve 1 GiB of address space.  Only pages actually written
    # consume physical memory/disk.
    env = lmdb.open('/tmp/mydb', map_size=1024 * 1024 * 1024)

.. caution::

    On filesystems that don't support sparse files — notably older macOS
    (HFS+) — the full ``map_size`` may be preallocated on disk.  On such
    systems, choose a map size closer to the expected data size and use
    ``set_mapsize()`` to grow as needed.

    On Windows, the bundled LMDB 0.9 engine marks the data file sparse and the
    LMDB 1.0 engine grows the file incrementally, so large ``map_size`` values
    do not waste disk space there.  This does not apply to ``LMDB_PURE=1`` or
    system-``liblmdb`` builds of the 0.9 engine.

**Resize at runtime with set_mapsize()**

If the database outgrows its map, call :py:meth:`Environment.set_mapsize` to
enlarge it:

.. code-block:: python

    import lmdb

    env = lmdb.open('/tmp/mydb', map_size=1024 * 1024)

    try:
        with env.begin(write=True) as txn:
            txn.put(b'key', large_value)
    except lmdb.MapFullError:
        # Double the map size and retry.
        env.set_mapsize(env.info()['map_size'] * 2)
        with env.begin(write=True) as txn:
            txn.put(b'key', large_value)

Calling ``set_mapsize()`` replaces the underlying memory map.  This means:

* **All open transactions, cursors, and iterators are invalidated.**  Any
  attempt to use them after the call will raise an exception.  Always finish or
  abort transactions before calling ``set_mapsize()``.

* A write transaction must **not** be active — the call will raise an error if
  one is.

* The environment itself remains usable: new transactions can be opened
  immediately after the resize.

A typical pattern for applications that grow organically is a retry loop:

.. code-block:: python

    def put_with_retry(env, key, value):
        """Put a key/value pair, growing the map if necessary."""
        while True:
            try:
                with env.begin(write=True) as txn:
                    txn.put(key, value)
                return
            except lmdb.MapFullError:
                env.set_mapsize(env.info()['map_size'] * 2)

.. caution::

    In multi-process scenarios, all processes sharing the environment should
    use the same map size.  If another process enlarges the map and the data
    then grows past this process's map size, this process's next transaction
    raises :py:class:`lmdb.MapResizedError`.  Call ``set_mapsize(0)`` (which
    adopts the current size from the file) or ``set_mapsize(new_size)`` to pick
    up the change, then retry.

**32-bit processes**

32-bit processes are severely limited in the amount of virtual memory that can
be mapped.  The maximum file that can be mapped is around 1.1 GiB, and that
ceiling decreases as the process runs due to address space fragmentation.  LMDB
requires a *contiguous* range of virtual addresses for its map, so
fragmentation is especially harmful.  See `this analysis
<https://web.archive.org/web/20170701204304/http://forthescience.org/blog/2014/08/16/python-and-memory-fragmentation>`_
for more information.

On Windows, you can inspect the precise maximum mapping size using the
SysInternals tool VMMap: select your Python process, select the "free" row, and
sort by size.

This is not a concern for 64-bit processes.


Interface
+++++++++

.. py:function:: open(path, **kwargs)

   Shortcut for :py:class:`Environment` constructor.

.. autofunction:: lmdb.version


Environment class
#################

.. autoclass:: lmdb.Environment
    :members:

Database class
##############

.. autoclass:: lmdb._Database
    :members:

Transaction class
#################

.. autoclass:: lmdb.Transaction
    :members:

Cursor class
############

.. autoclass:: lmdb.Cursor
    :members:

Async classes
#############

.. autofunction:: lmdb.aio.wrap

.. autoclass:: lmdb.aio.AsyncEnvironment
    :members: begin

    All other :py:class:`~lmdb.Environment` methods are available as
    coroutines, except the accessors ``path()``, ``lib_version()``,
    ``max_key_size()``, ``max_readers()`` and ``flags()``, which are called
    directly.

.. autoclass:: lmdb.aio.AsyncTransaction
    :members: cursor

    All other :py:class:`~lmdb.Transaction` methods are available as
    coroutines, except ``id()``, which is called directly.

.. autoclass:: lmdb.aio.AsyncCursor
    :members: iternext, iternext_dup, iternext_nodup, iterprev, iterprev_dup, iterprev_nodup

    All other :py:class:`~lmdb.Cursor` methods are available as coroutines,
    except ``key()``, ``value()`` and ``item()``, which are called directly.

Exceptions
##########

.. autoclass:: lmdb.Error ()
.. autoclass:: lmdb.KeyExistsError ()
.. autoclass:: lmdb.NotFoundError ()
.. autoclass:: lmdb.PageNotFoundError ()
.. autoclass:: lmdb.CorruptedError ()
.. autoclass:: lmdb.PanicError ()
.. autoclass:: lmdb.VersionMismatchError ()
.. autoclass:: lmdb.InvalidError ()
.. autoclass:: lmdb.MapFullError ()
.. autoclass:: lmdb.DbsFullError ()
.. autoclass:: lmdb.ReadersFullError ()
.. autoclass:: lmdb.TlsFullError ()
.. autoclass:: lmdb.TxnFullError ()
.. autoclass:: lmdb.CursorFullError ()
.. autoclass:: lmdb.PageFullError ()
.. autoclass:: lmdb.MapResizedError ()
.. autoclass:: lmdb.IncompatibleError ()
.. autoclass:: lmdb.BadDbiError ()
.. autoclass:: lmdb.BadRslotError ()
.. autoclass:: lmdb.BadTxnError ()
.. autoclass:: lmdb.BadValsizeError ()
.. autoclass:: lmdb.ReadonlyError ()
.. autoclass:: lmdb.InvalidParameterError ()
.. autoclass:: lmdb.LockError ()
.. autoclass:: lmdb.MemoryError ()
.. autoclass:: lmdb.DiskError ()

The following correspond to error codes added in LMDB 1.0.  With the C
extension they exist only when the 1.0 engine is present, so they are absent
from builds made with ``LMDB_FORCE_SYSTEM=1`` against a 0.9 system
``liblmdb``; the CFFI variant always defines them.  Use
``getattr(lmdb, 'ProblemError', ())`` in an ``except`` clause if you need to
handle them in code that must also import against such a build.

.. autoclass:: lmdb.ProblemError ()
.. autoclass:: lmdb.BadChecksumError ()
.. autoclass:: lmdb.CryptoFailError ()
.. autoclass:: lmdb.EnvEncryptionError ()

Note that LMDB 1.0 reports a write attempt in a read-only transaction as
``MDB_IS_READONLY`` where 0.9 reports ``EACCES``.  Both surface as
:py:class:`lmdb.ReadonlyError`, so no code change is needed to handle either
engine.


Trust model and offline verification
++++++++++++++++++++++++++++++++++++

LMDB, and therefore py-lmdb, was designed for data files a process owns and
trusts. An LMDB data file (``data.mdb`` in a directory environment; any name
with ``subdir=False``) is a memory-mapped on-disk structure whose page
pointers the engine follows directly; a file crafted by a hostile party can
steer those reads out of bounds. py-lmdb's threat model is layered:

- **Do not open an untrusted data file without verifying it first.** "Open"
  here means handing the file to the engine — ``lmdb.open()`` and everything
  after it; examining the raw bytes, which is all ``verify`` does, is always
  safe. Opening is not a read-only inspection: the engine may write to the
  lock file and, under some flags, to the data file, and it trusts the meta
  page's parameters immediately.

- **If an unverified file is opened anyway, the protection is for the
  process, not the data.** The bundled engines carry a series of hardening patches that bound
  every structure the read and write paths consume at its point of use, so
  traversing even a malformed file fails cleanly with an
  :py:class:`lmdb.Error` subclass (typically :py:class:`lmdb.CorruptedError`)
  instead of a segfault. This backstop does not weaken the rule above: it is
  best-effort, it is absent from builds that omit the bundled patches
  (``LMDB_PURE=1``, or ``LMDB_FORCE_SYSTEM=1`` against a system
  ``liblmdb``), and it cannot make the file's contents true.

- **Writing is where a dishonest file does real damage.** The same hardening
  bounds the write paths, so writing should not crash the process either —
  but a file can be perfectly well-formed at the structural level and still
  lie about its global state in a way no per-transaction check can catch. A
  free-page list that names a live page, for example, directs a later write
  transaction to overwrite good data in place: silent corruption, no error
  raised. Whether a file's contents are truthful is a matter of trust,
  established either by provenance (you wrote it, or received it from someone
  you trust) or by running ``verify`` over it.

``verify`` implements the "verify-then-trust" model (the same one behind
SQLite's ``PRAGMA integrity_check`` and Berkeley DB's ``db_verify``). It is a
pure-Python byte walker that never hands the file to the C engine, so it is
safe to point at a file you do not yet trust::

    $ python -mlmdb verify -e /path/to/untrusted.lmdb
    verify: OK

    $ python -mlmdb verify -s single-file.mdb          # single-file environment

It reads the file as raw bytes and uses a global view of the file to check
every invariant the write paths assume: meta-page selection, a full walk of
every tree from the committed roots, the structural bounds the engine
enforces, key ordering and per-database page/entry counters, the absence of
dirty markers at rest, and — the check only an offline pass can make — that
the set of free pages and the set of reachable pages are disjoint and together
cover every page up to the committed high-water mark. It exits ``0`` on success
and ``1`` (printing each problem) on failure. The check is also available in
Python as ``from lmdb import verify; verify.verify(path)``, which returns a
list of problem strings (empty if the file is sound) and raises
``verify.VerifyError`` if the file cannot be verified at all, for example
because it is not an LMDB file or is a 32-bit or foreign-endian file.

LMDB 0.9.36 and 1.0.2, bundled with py-lmdb 3.0.0 to 3.0.2, could leave a
``dupsort`` database's page counts too high after deleting a key whose
duplicates had their own sub-tree (ITS#10643). The counts only feed
``stat()``, but ``verify`` reports them by default. Pass
``--tolerate-dupsort-overcount`` (``tolerate_dupsort_overcount=True`` in
Python) to accept them.

Once a file passes ``verify``, you may treat it as trusted, subject to these
operational caveats:

- **Time-of-check/time-of-use.** Verify a *private copy* that no untrusted
  writer can touch afterwards. Verifying a file and then opening the original,
  which an attacker may have replaced in between, proves nothing.

- **The lock file.** Discard any lock file that arrived alongside the data
  file (``lock.mdb``, or ``<name>-lock`` for a single-file environment) and
  let LMDB regenerate it; a supplied lock file is not covered by ``verify``
  and is itself an input to the engine.

- **Co-writers.** Trust extends to every process that holds write access to
  the environment from that point on. A single hostile writer reintroduces
  the whole problem.

- **Architecture.** LMDB files are architecture-specific. ``verify`` answers
  "is this file safe for the engine running on *this* host?", assuming the
  host's native byte order and a 64-bit build; it reports a 32-bit or
  foreign-endian file as unsupported rather than guessing.


Command line tools
++++++++++++++++++

A rudimentary interface to most of the binding's functionality is provided.
These functions are useful for e.g. backup jobs.

::

    $ python -mlmdb --help
    Usage: python -mlmdb [options] <command>

    Basic tools for working with LMDB.

        copy: Consistent high speed backup an environment.
            python -mlmdb copy -e source.lmdb target.lmdb

        copyfd: Consistent high speed backup an environment to stdout.
            python -mlmdb copyfd -e source.lmdb > target.lmdb/data.mdb

        drop: Delete one or more sub-databases.
            python -mlmdb drop -e /path/to/db db1

        dump: Dump one or more databases to disk in 'cdbmake' format.
            python -mlmdb dump -e /path/to/db [db1=file1.cdbmake db2=file2.cdbmake]

            If no databases are given, dumps the main database to 'main.cdbmake'.
            With --all, dumps the main database and every named database, each
            to '<name>.cdbmake'.

        edit: Add/delete/replace values from a database.
            python -mlmdb edit --set key=value --set-file key=/path \
                       --add key=value --add-file key=/path/to/file \
                       --delete key

        get: Read one or more values from a database.
            python -mlmdb get -e /path/to/db [<key1> [<keyN> [..]]]

        readers: Display readers in the lock table
            python -mlmdb readers -e /path/to/db [-c]

            If -c is specified, clear stale readers.

        restore: Read one or more database from disk in 'cdbmake' format.
            python -mlmdb restore -e /path/to/db db1=file1.cdbmake db2=file2.cdbmake

            The special db name ":main:" may be used to indicate the main DB.

        rewrite: Re-create an environment using MDB_APPEND
            python -mlmdb rewrite -e src.lmdb -E dst.lmdb [<db1> [<dbN> ..]]

            If no databases are given, rewrites only the main database.

        shell: Open interactive console with ENV set to the open environment.

        stat: Print environment statistics.

        verify: Offline structural audit of a data file (verify-then-trust).
            python -mlmdb verify -e /path/to/db     # subdir environment
            python -mlmdb verify -s single.mdb      # single-file environment

            Reads the file as raw bytes without opening it through liblmdb, and
            checks every invariant the engine's write paths assume.  Exits 0 and
            prints "verify: OK" if the file is sound; otherwise prints each problem
            and exits 1.  Run this on a file you do not control before trusting it.

        warm: Read environment into page cache sequentially.

        watch: Show live environment statistics

    Options:
      -h, --help            show this help message and exit
      -e ENV, --env=ENV     Environment file to open
      -d DB, --db=DB        Database to open (default: main)
      -r, --read            Open environment read-only
      -S MAP_SIZE, --map_size=MAP_SIZE
                            Map size in megabytes (default: 10)
      -s, --use-single-file
                            The database was created as a single file and not a
                            subdirectory
      -a, --all             Make "dump" dump all databases
      -E TARGET_ENV, --target_env=TARGET_ENV
                            Target environment file for "rewrite"
      -x, --xxd             Print values in xxd format
      -M MAX_DBS, --max-dbs=MAX_DBS
                            Maximum open DBs (default: 128)
      --out-fd=OUT_FD       "copyfd" command target fd

      Options for "copy" command:
        --compact           Perform compaction while copying.

      Options for "edit" command:
        --set=SET           List of key=value pairs to set.
        --set-file=SET_FILE
                            List of key pairs to read from files.
        --add=ADD           List of key=value pairs to add.
        --add-file=ADD_FILE
                            List of key pairs to read from files.
        --delete=DELETE     List of key=value pairs to delete.

      Options for "readers" command:
        -c, --clean         Clean stale readers? (default: no)

      Options for "watch" command:
        --csv               Generate CSV instead of terminal output.
        --interval=INTERVAL
                            Interval size (default: 1sec)
        --window=WINDOW     Average window size (default: 10)


Implementation Notes
++++++++++++++++++++


Iterators
#########

It was tempting to make :py:class:`Cursor` directly act as an iterator, however
that would require overloading its `next()` method to mean something other than
the natural definition of `next()` on an LMDB cursor. It would additionally
introduce unintuitive state tied to the cursor that does not exist in LMDB:
such as iteration direction and the type of value yielded.

Instead a separate iterator is produced by `__iter__()`, `iternext()`, and
`iterprev()`, with easily described semantics regarding how they interact with
the cursor.


Memsink Protocol
################

If the ``memsink`` package is available during installation of the CPython
extension, then the resulting module's :py:class:`Transaction` object will act
as a `source` for the `Memsink Protocol
<https://github.com/dw/acid/issues/23>`_. This is an experimental protocol to
allow extension of LMDB's zero-copy design outward to other C types, without
requiring explicit management by the user.

This design is a work in progress; if you have an application that would
benefit from it, please leave a comment on the ticket above.


Deviations from LMDB API
########################

`mdb_dbi_close()`:
    This is not exposed since its use is perilous at best. Users must ensure
    all activity on the DBI has ceased in all threads before closing the
    handle. Failure to do this could result in "impossible" errors, or the DBI
    slot becoming reused, resulting in operations being serviced by the wrong
    named database. Leaving handles open wastes a tiny amount of memory, which
    seems a good price to avoid subtle data corruption.

:py:meth:`Cursor.replace`, :py:meth:`Cursor.pop`:
    There are no native equivalents to these calls, they just implement common
    operations in C to avoid a chunk of error prone, boilerplate Python from
    having to do the same.

`mdb_set_compare()`, `mdb_set_dupsort()`:
    Neither function is exposed for a variety of reasons. In particular,
    neither can be supported safely, since exceptions cannot be propagated
    through LMDB callbacks, and can lead to database corruption if used
    incorrectly. Secondarily, since both functions are repeatedly invoked for
    every single lookup in the LMDB read path, most of the performance benefit
    of LMDB is lost by introducing Python interpreter callbacks to its hot path.

    There are a variety of workarounds that could make both functions useful,
    but not without either punishing binding users who do not require these
    features (especially on CFFI), or needlessly complicating the binding for
    what is essentially an edge case.

    In all cases where `mdb_set_compare()` might be useful, use of a special
    key encoding that encodes your custom order is usually desirable. See
    `issue #79 <https://github.com/jnwatson/py-lmdb/issues/79>`_ for example
    approaches.

    The answer is not so clear for `mdb_set_dupsort()`, since a custom encoding
    there may necessitate wasted storage space, or complicating record decoding
    in an application's hot path. Please file a ticket if you think you have a
    use for `mdb_set_dupsort()`.


Technology
##########

The binding is implemented twice: once using CFFI, and once as native C
extension. This is since a CFFI binding is necessary for PyPy, but its
performance on CPython is very poor. For good performance on CPython, only
Cython and a native extension are viable options. Initially Cython was used,
however this was abandoned due to the effort and relative mismatch involved
compared to writing a native extension.


Invalidation lists
##################

Much effort has gone into avoiding crashes: when some object is invalidated
(e.g. due to :py:meth:`Transaction.abort`), child objects are updated to ensure
they don't access memory of the no-longer-existent resource, and that they
correspondingly free their own resources. On CPython this is accomplished by
weaving a linked list into all ``PyObject`` structures. This avoids the need to
maintain a separate heap-allocated structure, or produce excess ``weakref``
objects (which internally simply manage their own lists).

With CFFI this isn't possible. Instead each object has a ``_deps`` set
holding its dependent objects. Weakrefs are avoided
since they are very inefficient on PyPy. Prior to invalidation ``_deps`` is
walked to notify each dependent that the resource is about to disappear.

Finally, each object may either store an explicit ``_invalid`` attribute and
check it prior to every operation, or rely on another mechanism to avoid the
crash resulting from using an invalidated resource. Instead of performing these
explicit tests continuously, on CFFI a magic
``Some_LMDB_Resource_That_Was_Deleted_Or_Closed`` object is used. During
invalidation, all native handles are replaced with an instance of this object.
Since CFFI cannot convert the magical object to a C type, any attempt to make a
native call will raise ``TypeError`` with a nice descriptive type name
indicating the problem. Hacky but efficient, and mission accomplished.


Argument parsing
################

The CPython module `parse_args()` may look "special", at best. The alternative
`PyArg_ParseTupleAndKeywords` performs continuous heap allocations and string
copies, resulting in a difference of 10,000 lookups/sec slowdown in a
particular microbenchmark. The 10k/sec slowdown could potentially disappear
given a sufficiently large application, so this decision needs revisited at
some stage.


ChangeLog
+++++++++

.. include:: ../ChangeLog


License
+++++++

.. include:: ../LICENSE
    :literal:
