#!/usr/bin/env python3
"""#34: exercise real C width probes and record the resulting Cargo invocations."""
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class PackagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="pgnats-packaging-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.log = self.root / "cargo.jsonl"
        self.env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}",
                        PACKAGE_TEST_LOG=str(self.log))
        self.write_program(self.bin / "cargo", """#!/usr/bin/env python3
import json, os, sys
with open(os.environ['PACKAGE_TEST_LOG'], 'a') as log:
    log.write(json.dumps({'args': sys.argv[1:], 'target': os.environ['CARGO_TARGET_DIR'],
                         'pgrx': os.environ['PGRX_HOME'],
                         'config': os.environ['PGRX_PG_CONFIG_PATH']}) + '\\n')
sys.exit(int(os.environ.get('PACKAGE_TEST_CARGO_EXIT', '0')))
""")
        (self.root / "pkgBuild").mkdir()
        shutil.copy(ROOT / "pkgBuild/package.sh", self.root / "pkgBuild/package.sh")

    @staticmethod
    def write_program(path, text):
        path.write_text(text)
        path.chmod(0o755)

    def server(self, name, c_type):
        directory = self.root / name
        directory.mkdir()
        (directory / "postgres.h").write_text(
            f"#include <stdint.h>\ntypedef {c_type} TransactionId;\n")
        config = directory / "pg_config"
        self.write_program(config, "#!/bin/sh\ncase \"$1\" in\n"
                           "--includedir-server|--includedir) printf '%s\\n' "
                           f"{shlex.quote(str(directory))};;\n*) exit 1;;\nesac\n")
        return config

    def package(self, name, major, config, success=True):
        result = subprocess.run(
            ["bash", "pkgBuild/package.sh", name, str(major), str(config), f"output/{name}"],
            cwd=self.root, env=self.env, text=True, capture_output=True)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        return result

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()]

    def test_interleaved_vendors_and_versions(self):
        std = self.server("std headers", "uint32_t")
        ent = self.server("ent headers", "uint64_t")
        # Reproduce Jatoba -> Standard from job 822496, then switch back.
        for name, major, config in [("jatoba", 15, ent), ("pgpro-std", 15, std),
                                    ("pgpro-ent", 15, ent), ("pgpro-std", 17, std),
                                    ("jatoba", 15, ent)]:
            self.package(name, major, config)
        calls = self.calls()
        packages = calls[1::2]
        targets = [call['target'] for call in packages]
        self.assertEqual(len(set(targets[:4])), 4)
        self.assertEqual(targets[0], targets[4])
        for index, call in enumerate(packages):
            args = call['args']
            features = args[args.index('--features') + 1].split(',')
            self.assertEqual('xid8' in features, index in (0, 2, 4))
            self.assertIn('pg17' if index == 3 else 'pg15', features)
            self.assertIn('--no-default-features', args)
            self.assertIn('--cargo=--locked', args)
            self.assertEqual(call['pgrx'], call['target'] + '/pgrx')
            self.assertEqual(calls[index * 2]['target'], call['target'])
            self.assertEqual(args[args.index('--pg-config') + 1], call['config'])

    def test_headers_override_vendor_name_and_isolate_width(self):
        for width in (32, 64):
            self.package('pgpro-ent', 15, self.server(f'headers{width}', f'uint{width}_t'))
        first, second = self.calls()[1::2]
        self.assertNotEqual(first['target'], second['target'])
        self.assertNotIn('xid8', first['args'][first['args'].index('--features') + 1])
        self.assertIn('xid8', second['args'][second['args'].index('--features') + 1])

    def test_invalid_headers_fail_before_cargo(self):
        config = self.server('invalid', 'uint16_t')
        self.assertIn('Cannot determine', self.package('invalid', 15, config, False).stderr)
        self.assertFalse(self.log.exists())
        (config.parent / 'postgres.h').unlink()
        self.package('missing', 15, config, False)
        self.assertFalse(self.log.exists())

    def test_init_failure_stops_packaging(self):
        self.env['PACKAGE_TEST_CARGO_EXIT'] = '1'
        self.package('std', 15, self.server('std', 'uint32_t'), False)
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.calls()[0]['args'][:2], ['pgrx', 'init'])

    def test_astra_recipes_use_selected_headers_and_package_output(self):
        configs = {'pgpro15-nats': self.server('std15', 'uint32_t'),
                   'pgpro15ent-nats': self.server('ent15', 'uint64_t'),
                   'pgpro17-nats': self.server('std17', 'uint32_t')}
        for version in ('1.7', '1.8'):
            with self.subTest(astra=version):
                self.log.unlink(missing_ok=True)
                result = subprocess.run(
                    ['make', '-f', str(ROOT / f'pkgBuild/ALSE{version}/rules'),
                     'override_dh_auto_install', 'PKG_LIST=' + ' '.join(configs),
                     'PATH=' + self.env['PATH'],
                     *(f'PGCONFIG_{name}={config}' for name, config in configs.items())],
                    cwd=self.root, env=self.env, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(len(self.calls()), 2 * len(configs))
                for name, call in zip(configs, self.calls()[1::2]):
                    args = call['args']
                    self.assertEqual(args[args.index('--out-dir') + 1], f'debian/{name}')
                    self.assertEqual('xid8' in args[args.index('--features') + 1],
                                     name == 'pgpro15ent-nats')


if __name__ == '__main__':
    unittest.main()
