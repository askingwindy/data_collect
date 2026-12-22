"""ScanCode uncertainty and exact-blob cache behavior, without executing ScanCode."""
from hashlib import sha256
import json
from pathlib import Path
import os
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect import repository_licenses as licenses


def detection(expression='MPL-2.0', text=b'terms', *, rule_text=None, start_line=1,
              is_grant=True):
    """Bind each fake match to actual input bytes and an explicit rule text."""
    text = text.decode() if isinstance(text, bytes) else text
    rule_text = text if rule_text is None else rule_text
    return dict(license_references=[dict(spdx_license_key=identifier, text=rule_text)
                                   for identifier in licenses.evaluate_spdx(expression)['all_ids']],
                license_rule_references=[dict(identifier='fixture.RULE', text=rule_text,
                                             is_license_text=is_grant)],
                files=[dict(detected_license_expression_spdx=expression,
                            percentage_of_license_text=100,
                            license_detections=[dict(matches=[dict(
                                license_expression_spdx=expression, rule_identifier='fixture.RULE',
                                start_line=start_line, end_line=start_line + len(text.splitlines()) - 1,
                                matched_text=text, score=100, match_coverage=100, rule_relevance=100)])])])


class ScanCodeFallbackTests(unittest.TestCase):
    def setUp(self):
        licenses._SCANCODE_MEMORY.clear()

    def tearDown(self):
        licenses._SCANCODE_MEMORY.clear()

    def test_no_match_is_uncertain_but_empty_material_has_no_grant(self):
        for payload in ('', 'NONE', {}, {'files': [{'detected_license_expression_spdx': None}]}):
            with self.subTest(payload=payload):
                result = licenses.scan_license(b'Unrecognized terms', runner=lambda _: payload)
                self.assertEqual(result['status'], 'defer')
                self.assertEqual(result['reason'], 'scancode_no_detection')
        self.assertEqual(licenses.scan_license(b' \n')['status'], 'no_license')

    def test_complete_matches_allow_but_partial_or_uncovered_terms_stay_review(self):
        self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: detection())['status'], 'allow')
        for field in ('score', 'match_coverage', 'rule_relevance', 'percentage_of_license_text'):
            payload = detection()
            entry = payload['files'][0]
            target = entry if field == 'percentage_of_license_text' else entry['license_detections'][0]['matches'][0]
            target[field] = 99
            with self.subTest(field=field):
                self.assertEqual(licenses.scan_license(b'terms plus extra clause', runner=lambda _: payload)['status'], 'defer')
        self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: 'MIT')['status'], 'defer')

    def test_nonperfect_percentages_still_require_complete_operative_words(self):
        payload = detection('MIT')
        payload['files'][0]['percentage_of_license_text'] = 70
        match = payload['files'][0]['license_detections'][0]['matches'][0]
        match.update(score=99.53, match_coverage=99.8, rule_relevance=99)
        self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: payload)['status'], 'allow')
        self.assertEqual(licenses.scan_license(b'terms plus additional fees', runner=lambda _: payload)['status'], 'defer')

    def test_weak_restricted_match_clues_and_reference_only_are_uncertain(self):
        payload = detection('SSPL-1.0')
        payload['files'][0]['license_detections'][0]['matches'][0].update(score=1, match_coverage=2, rule_relevance=3)
        self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: payload)['status'], 'defer')
        payload = detection('MIT')
        payload['files'][0]['license_clues'] = [dict(license_expression_spdx='LicenseRef-extra')]
        self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: payload)['reason'], 'scancode_unresolved_license_clues')
        title = detection('MIT', b'MIT License', is_grant=False)
        self.assertEqual(licenses.scan_license(b'MIT License', runner=lambda _: title)['reason'], 'scancode_reference_without_grant')
        truncated = detection('MIT', b'terms', rule_text='terms complete')
        self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: truncated)['status'], 'defer')

    def test_attribution_head_and_entire_component_comment(self):
        grant = b'Permission to use this software is granted without restriction.\n'
        prefix = b'Example Project\n================\nCopyright (c) 2025 Example Project\n\n'
        payload = detection('MIT', grant, start_line=5)
        self.assertEqual(licenses.scan_license(prefix + grant, runner=lambda _: payload)['status'], 'allow')
        for extra in (b'Additional restrictions apply.\n',
                      b'Copyright (c) 2025 Example Project; a fee is required.\n',
                      b'Copyright 2025 Example Project; additional obligations apply.\n',
                      b'Copyright 2025 Example Project. additional obligations apply.\n'):
            self.assertEqual(licenses.scan_license(prefix + grant + extra, runner=lambda _: payload)['reason'], 'scancode_uncovered_terms')
        block = b'/*\n * ' + grant + b' */\n'
        payload = detection('MIT', grant, start_line=2)
        self.assertEqual(licenses.scan_component(block, runner=lambda _: payload)['status'], 'allow')
        changed = block.replace(b' */', b' * Additional fees apply.\n */')
        self.assertEqual(licenses.scan_component(changed, runner=lambda _: payload)['status'], 'defer')
        self.assertEqual(licenses.scan_component(block + b'executable_code()\n', runner=lambda _: payload)['status'], 'defer')

    def test_a_complete_match_to_a_truncated_rule_is_not_a_complete_license(self):
        decoration = detection('MIT', b'---.')
        self.assertEqual(licenses.scan_license(b'---.', runner=lambda _: decoration)['status'], 'defer')
        payload = detection('MIT', b'permission to use')
        payload['license_references'][0]['text'] = 'permission to use, subject to these complete conditions'
        self.assertEqual(licenses.scan_component(b'permission to use', runner=lambda _: payload)['reason'],
                         'scancode_incomplete_license_text')

    def test_grouped_with_is_invalid_and_or_keeps_only_applicable_choice(self):
        for expr in ('(MIT AND Apache-2.0) WITH Classpath-exception-2.0',
                     '(MIT OR Apache-2.0) WITH LLVM-exception', '(MIT) WITH LLVM-exception'):
            self.assertEqual(licenses.evaluate_spdx(expr)['status'], 'defer')
        result = licenses.evaluate_spdx('Apache-2.0 OR (MIT OR SSPL-1.0)', repo_families=['MIT'])
        self.assertEqual(result['selected'], ['MIT'])
        result = licenses.evaluate_spdx('MIT AND Apache-2.0')
        self.assertEqual(result['selected'], ['MIT', 'Apache-2.0'])

    def test_restrictive_and_unknown_expressions_are_not_allowed(self):
        for expr, expected in [('MIT AND SSPL-1.0', 'block'), ('MIT WITH Commons-Clause-1.0', 'block'),
                               ('MIT AND LicenseRef-extra', 'defer'), ('MIT OR Apache-2.0', 'allow')]:
            with self.subTest(expression=expr):
                self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: detection(expr))['status'], expected)

    def test_scan_failures_and_malformed_output_are_not_no_grant(self):
        for payload in (None, [], {'files': []}, {'files': [dict(scan_errors=['failed'])]},
                        {'files': [dict(detected_license_expression_spdx=['MIT'])]},
                        {'headers': [dict(errors=['scan failed'])], 'files': detection()['files']}):
            with self.subTest(payload=payload):
                self.assertEqual(licenses.scan_license(b'terms', runner=lambda _: payload)['status'], 'error')
        def timeout(_):
            raise subprocess.TimeoutExpired('scancode', 60)
        self.assertEqual(licenses.scan_license(b'terms', runner=timeout)['status'], 'error')

    def test_exact_blob_cache_reuses_raw_evidence_and_reevaluates_policy(self):
        with TemporaryDirectory() as tmp:
            binary = Path(tmp) / 'scanner'
            binary.write_text('unused executable fixture')
            cache = Path(tmp) / 'cache'
            calls = []
            def run(args, **kwargs):
                calls.append(args)
                Path(args[args.index('--json-pp') + 1]).write_text(json.dumps(detection(text=Path(args[-1]).read_bytes())))
            with patch.dict('os.environ', DATACOLLECT_SCANCODE_BIN=str(binary)), \
                 patch.object(licenses.subprocess, 'run', side_effect=run):
                self.assertEqual(licenses.scan_license(b'first', cache_dir=cache)['status'], 'allow')
                self.assertEqual(licenses.scan_license(b'first', cache_dir=cache)['status'], 'allow')
                licenses._SCANCODE_MEMORY.clear()
                self.assertEqual(licenses.scan_license(b'first', cache_dir=cache)['status'], 'allow')
                self.assertEqual(len(calls), 1)
                # A policy change is evaluated from the cached evidence.
                with patch.object(licenses, 'ALLOWED_SPDX', frozenset()):
                    self.assertEqual(licenses.scan_license(b'first', cache_dir=cache)['status'], 'defer')
                licenses.scan_license(b'second', cache_dir=cache)
                self.assertEqual(len(calls), 2)
                binary.write_text('changed scanner installation')
                licenses.scan_license(b'first', cache_dir=cache)
                self.assertEqual(len(calls), 3)

    def test_old_corrupt_cache_and_failed_scan_do_not_prevent_retry(self):
        with TemporaryDirectory() as tmp:
            binary = Path(tmp) / 'scanner'
            binary.touch()
            content = b'unknown terms'
            cache_file = Path(tmp) / (sha256(content).hexdigest() + '.json')
            def run(args, **kwargs):
                Path(args[args.index('--json-pp') + 1]).write_text(json.dumps(detection(text=Path(args[-1]).read_bytes())))
            with patch.dict('os.environ', DATACOLLECT_SCANCODE_BIN=str(binary)):
                for old in ('{broken', json.dumps(dict(status='no_license', sha256=sha256(content).hexdigest()))):
                    licenses._SCANCODE_MEMORY.clear()
                    cache_file.write_text(old)
                    with patch.object(licenses.subprocess, 'run', side_effect=run) as mocked:
                        self.assertEqual(licenses.scan_license(content, cache_dir=tmp)['status'], 'allow')
                        self.assertEqual(mocked.call_count, 1)
                licenses._SCANCODE_MEMORY.clear()
                cache_file.unlink()
                with patch.object(licenses.subprocess, 'run', side_effect=subprocess.TimeoutExpired('scancode', 60)):
                    self.assertEqual(licenses.scan_license(content, cache_dir=tmp)['status'], 'error')
                with patch.object(licenses.subprocess, 'run', side_effect=run):
                    self.assertEqual(licenses.scan_license(content, cache_dir=tmp)['status'], 'allow')


class ScanCodeProcessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        package = self.root / 'scancode'
        package.mkdir()
        (package / '__init__.py').touch()
        (package / 'cli.py').write_text('''import json, os, time
from pathlib import Path
count = 0
class CLI:
    def main(self, args, standalone_mode):
        global count
        count += 1
        text = Path(args[-1]).read_text()
        if text == 'slow': time.sleep(3)
        if text == 'error': raise ValueError('single file failed')
        Path(args[args.index('--json-pp') + 1]).write_text(json.dumps(
            dict(text=text, count=count, pid=os.getpid(), args=args)))
        return 0
scancode = CLI()
''')
        self.binary = self.root / 'scanner'
        self.binary.write_text('#!' + sys.executable + '''
import sys
from scancode.cli import scancode
if __name__ == "__main__":
    if sys.argv[0].endswith("-script.pyw"):
        sys.argv[0] = sys.argv[0][:-11]
    elif sys.argv[0].endswith(".exe"):
        sys.argv[0] = sys.argv[0][:-4]
    sys.exit(scancode())
''')
        self.environment = patch.dict(os.environ, PYTHONPATH=str(self.root))
        self.environment.start()

    def tearDown(self):
        licenses._close_scancode_worker()
        self.environment.stop()
        self.tmp.cleanup()

    def scan(self, text, timeout=5):
        # Distinct one-file codebases are required even when the name is LICENSE.
        with TemporaryDirectory(dir=self.root) as tmp:
            target, output = Path(tmp) / 'LICENSE', Path(tmp) / 'scan.json'
            target.write_text(text)
            licenses._run_scancode(self.binary, output, target, timeout)
            return json.loads(output.read_text())

    def test_reuses_initialization_but_keeps_inputs_and_full_options_independent(self):
        first, second = self.scan('first material'), self.scan('different material')
        self.assertEqual(first['pid'], second['pid'])
        self.assertEqual([first['count'], second['count']], [1, 2])
        self.assertEqual([first['text'], second['text']], ['first material', 'different material'])
        self.assertNotEqual(first['args'][-1], second['args'][-1])
        self.assertEqual(first['args'][:-3], ['--processes', '0', '--license', '--license-text',
                                           '--license-references', '--quiet'])

    def test_timeout_kills_worker_and_next_input_starts_cleanly(self):
        first = self.scan('first')
        process = licenses._SCANCODE_WORKER[2]
        with self.assertRaises(subprocess.TimeoutExpired):
            self.scan('slow', timeout=0.2)
        self.assertIsNotNone(process.poll())
        self.assertIsNone(licenses._SCANCODE_WORKER)
        recovered = self.scan('recovered')
        self.assertNotEqual(first['pid'], recovered['pid'])
        self.assertEqual(recovered['count'], 1)

    def test_single_input_failure_does_not_poison_next_scan(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.scan('error')
        self.assertEqual(self.scan('next')['count'], 1)

    def test_custom_wrapper_preserves_original_cli(self):
        self.binary.write_text('#!/usr/bin/env python\nfrom scancode.cli import scancode\n')
        with patch.object(licenses.subprocess, 'run') as run:
            licenses._run_scancode(self.binary, Path('output'), Path('LICENSE'), 7)
        self.assertEqual(run.call_args.args[0], [str(self.binary), '--license', '--license-text',
                         '--license-references', '--quiet', '--json-pp', 'output', 'LICENSE'])
        self.assertEqual(run.call_args.kwargs['timeout'], 7)
        self.assertIsNone(licenses._SCANCODE_WORKER)

    def test_shared_unix_socket_server_reuses_worker_and_isolates_errors(self):
        import time
        sock_path = self.root / 'scancode.sock'
        server = subprocess.Popen(
            [sys.executable, '-m', 'datacollect.repository_licenses',
             '--scancode-server', str(sock_path), '--workers', '1'],
            env=dict(os.environ, PYTHONPATH=str(self.root) + os.pathsep + str(Path(__file__).resolve().parents[1])),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 5
            while not sock_path.exists() and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertTrue(sock_path.exists())
            with patch.dict(os.environ, DATACOLLECT_SCANCODE_SOCKET=str(sock_path)):
                first = self.scan('socket first')
                second = self.scan('socket second')
                self.assertEqual(first['pid'], second['pid'])
                self.assertEqual([first['count'], second['count']], [1, 2])
                self.assertEqual([first['text'], second['text']], ['socket first', 'socket second'])
                with self.assertRaises(subprocess.CalledProcessError):
                    self.scan('error')
                recovered = self.scan('socket recovered')
                self.assertEqual(recovered['text'], 'socket recovered')
                self.assertEqual(recovered['pid'], first['pid'])
                self.assertEqual(recovered['count'], 4)
        finally:
            server.terminate()
            server.wait(timeout=5)
            self.assertFalse(sock_path.exists())


if __name__ == '__main__':
    unittest.main()
