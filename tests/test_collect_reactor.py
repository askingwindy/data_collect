import io
from pathlib import Path
import tempfile
import tarfile
import unittest
from scripts.collect_reactor import native_members, reconcile, owner, SOURCE, ROOT, collect, rel, run


class ReactorCacheTests(unittest.TestCase):
    def test_relative_work_and_preserved_release_conflict(self):
        folder = ROOT / 'work' / 'reactor' / 'tests'
        folder.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=folder) as temp:
            work = Path(temp)
            self.assertEqual(rel(work.relative_to(ROOT)), str(work.relative_to(ROOT)))
            source = work / 'repo.tar.gz'
            with tarfile.open(source, 'w:gz') as archive:
                for name, data in [('pom.xml', b'<project/>'), ('Foo.java', b'class Foo {}')]:
                    item = tarfile.TarInfo('repo-rel-release/' + name)
                    item.size = len(data)
                    archive.addfile(item, io.BytesIO(data))
            counter = type('Tokens', (), {'count': staticmethod(len)})()
            args = ('demo', 'org/repo', 'rel/release', '.', True, source, work, counter)
            rows, _, _ = collect(*args)
            self.assertEqual(rows[0]['status'], 'counted')
            with self.assertRaisesRegex(ValueError, 'archive root'):
                collect('demo', 'org/repo', 'other', *args[3:])
            final = ROOT / rows[0]['clean_path']
            final.write_text('class Bar {}')
            rows, _, report = collect(*args)
            self.assertEqual(report['failed'], 1)
            self.assertIn('Cached final text', rows[0]['failure'])
            self.assertEqual(final.read_text(), 'class Bar {}')

    def test_unknown_project_does_not_create_empty_report(self):
        with self.assertRaises(ValueError):
            run(projects=['unknown-project'])


class ReactorTest(unittest.TestCase):
    def test_profiles_missing_physical_and_nested(self):
        poms={
            'pom.xml':b'<project><artifactId>root</artifactId><properties><child>a</child></properties><modules><module>${child}</module></modules><profiles><profile><id>extra</id><modules><module>b</module><module>absent</module></modules></profile></profiles></project>',
            'a/pom.xml':b'<project><artifactId>a</artifactId><modules><module>deep</module></modules></project>',
            'a/deep/pom.xml':b'<project><artifactId>deep</artifactId></project>',
            'b/pom.xml':b'<project><artifactId>b</artifactId></project>',
            'standalone/pom.xml':b'<project><artifactId>standalone</artifactId></project>'}
        modules,edges,errors=reconcile(poms)
        self.assertFalse(errors)
        self.assertEqual(sum(m['root_reachable'] for m in modules),4)
        self.assertEqual([e['target_pom'] for e in edges if e['status']=='missing_pom'],['absent/pom.xml'])
        self.assertTrue(next(e for e in edges if e['target_pom']=='b/pom.xml')['conditional'])
        self.assertEqual(owner('a/deep/src/X.java',modules),'a/deep')
        self.assertEqual(owner('root.java',modules),'.')

    def test_namespace_and_unresolved(self):
        modules,edges,errors=reconcile({'pom.xml':b'<project xmlns="http://maven.apache.org/POM/4.0.0"><modules><module>${unknown}</module></modules></project>','bad/pom.xml':b'not xml'})
        self.assertEqual(len(errors),1)
        self.assertEqual(edges[0]['status'],'unresolved_property')
        self.assertEqual(modules[0]['module'],'.')

    def test_complete_tree_and_link_not_followed(self):
        stream=io.BytesIO()
        with tarfile.open(fileobj=stream,mode='w:gz') as out:
            data=b'x'*65000
            info=tarfile.TarInfo('release/module/src/main/java/A.java');info.size=len(data);out.addfile(info,io.BytesIO(data))
            link=tarfile.TarInfo('release/link.java');link.type=tarfile.SYMTYPE;link.linkname='/outside';out.addfile(link)
        stream.seek(0)
        with tarfile.open(fileobj=stream,mode='r:gz') as archive:
            members=native_members(archive)
            self.assertEqual(list(members),['module/src/main/java/A.java'])
            self.assertEqual(archive.extractfile(next(iter(members.values()))).read(),data)
        self.assertTrue({'.java','.kt','.groovy','.scala','.clj','.js'}<=SOURCE)


if __name__=='__main__':unittest.main()
