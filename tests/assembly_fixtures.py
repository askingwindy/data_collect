"""Small offline inputs for rendering and round trips. Never used for supply measurement."""
from hashlib import sha1


def independent_commit(project):
    """Give unrelated synthetic repositories distinct, stable fixed commits."""
    return sha1(('fixture repository ' + project.lower()).encode()).hexdigest()


def material(kind='repo', project='demo/cache', number=42, text='print(1)\n', sha='a' * 40):
    raw = text.encode('utf-8')
    blob = sha1(f'blob {len(raw)}\0'.encode() + raw).hexdigest()
    data = dict(kind=kind, project=project, sha=sha, domain='General Library', major=False,
                files=[dict(path='a.py', text=text, blob=blob, size=len(raw))])
    if kind == 'pr':
        patch = dict(path='a.py', diff='diff --git a/a.py b/a.py\n--- a/a.py\n+++ b/a.py\n'
                     '@@ -1 +1 @@\n-print(0)\n+print(1)\n', status='modified')
        data.update(number=number, title='Correct the result', body='Fix the output.',
                    author='author', created_at='2020-01-01', merged_at='2020-01-02',
                    issues=[], comments=[], reviews=[], review_comments=[],
                    commits=[dict(sha=sha, message='Fix the output', patches=[patch])])
    return data


def row_for(data):
    repo = data['kind'] == 'repo'
    key = 'repo' if repo else f"pull/{data['number']}"
    reference = 'tree/' + data['sha'] if repo else key
    return dict(kind=data['kind'], channel='GitHub', project=data['project'], native_key=key,
                url=f"https://github.com/{data['project']}/{reference}")
