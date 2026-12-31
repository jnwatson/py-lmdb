"""Run the test suite under AddressSanitizer and LeakSanitizer.

Build the C extension with ASan first:

    CFLAGS="-fsanitize=address -fno-omit-frame-pointer -g -O1" \
    LDFLAGS=-fsanitize=address python setup.py build_ext --inplace

then run `python misc/asan_check.py [pytest args]`.  Python itself is not
built with ASan, so the runtime is preloaded and pymalloc is disabled.

CPython leaks plenty at exit, so a leak report counts only if one of its
frames is in py-lmdb's own code.  Any ASan memory error fails the run.
Reports go to files rather than stderr: a child process writing a large
report to a pipe nobody reads would otherwise hang the test that started it.
"""

import glob
import os
import re
import subprocess
import sys
import sysconfig
import tempfile

# Frames that mark a leak as py-lmdb's.
OURS = re.compile(r' in \S+ (?:\S*/)?(?:lmdb/[\w.]+\.c|build/lib\d+\w*/m\w+\.c)')
# Leaks that reach our frames but belong to the interpreter: modules
# imported on our behalf, and dict keys interned for the life of the process.
IGNORE = re.compile(r'marshal_loads|PyImport_Import|'
                    r'PyUnicode_FromString .*\n.* in PyDict_SetItemString ')


def asan_runtime():
    cc = (os.environ.get('CC') or sysconfig.get_config_var('CC') or 'cc').split()[0]
    path = subprocess.check_output([cc, '-print-file-name=libasan.so'],
                                   text=True).strip()
    if not os.path.isabs(path):
        sys.exit('could not find libasan.so via %s' % cc)
    return path


def main():
    logdir = tempfile.mkdtemp(prefix='asan-')
    env = dict(os.environ,
               LD_PRELOAD=asan_runtime(),
               PYTHONMALLOC='malloc',
               LSAN_OPTIONS='exitcode=0',
               ASAN_OPTIONS='detect_leaks=1:fast_unwind_on_malloc=0:'
                            'log_path=%s/asan' % logdir)
    rc = subprocess.call([sys.executable, '-m', 'pytest', '-p',
                          'no:cacheprovider'] + sys.argv[1:], env=env)

    errors = leaks = 0
    for path in sorted(glob.glob(os.path.join(logdir, 'asan.*'))):
        with open(path) as f:
            text = f.read()
        if 'ERROR: AddressSanitizer' in text:
            errors += 1
            print(text)
            continue
        for report in re.split(r'\n(?=(?:Direct|Indirect) leak of )', text):
            if not report.startswith('Direct leak of '):
                continue
            if OURS.search(report) and not IGNORE.search(report):
                leaks += 1
                print(report.split('\n\n')[0], end='\n\n')

    print('asan_check: pytest exit %d, %d memory error report(s), '
          '%d py-lmdb leak(s)' % (rc, errors, leaks))
    sys.exit(rc or errors or leaks)


if __name__ == '__main__':
    main()
