"""Scan the release index without printing potentially sensitive contents."""
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
BLOCKED_DIRS = {'.runtime', 'output', 'tmp', 'data', '.venv', '.uv-cache',
                '__pycache__', '.pytest_cache', 'node_modules', '.aws', '.ssh', '.codex', '.agents'}
BLOCKED_SUFFIXES = {'.db', '.sqlite', '.sqlite3', '.parquet', '.arrow', '.feather',
                    '.csv', '.xlsx', '.docx', '.zip', '.pdf', '.log', '.tap', '.har',
                    '.png', '.jpg', '.jpeg', '.pem', '.key', '.p12', '.pfx'}
PATTERNS = {
    'private-key': r'-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----',
    'provider-token': r'\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|sk-(?:proj-)?[A-Za-z0-9_-]{20,}|AKIA[A-Z0-9]{16})\b',
    'credential-url': r'https?://[^\s/\"\']+:[^\s/\"\']+@',
    'personal-path': r'(?:[A-Za-z]:[/\\]+Us' + r'ers[/\\]+[^/\\\s\"\']+|/ho' + r'me/[^/\s\"\']+|/Us' + r'ers/[^/\s\"\']+)',
    'email': r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b',
    'literal-credential': r'''(?i)(?:api[_-]?key|access[_-]?token|auth[_-]?token|password|client[_-]?secret)["']?\s*[:=]\s*["'][^"'\r\n]{12,}["']''',
}


def main():
    indexed = (ROOT / '.git').exists()
    if indexed:
        raw = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT)
        paths = [p for p in raw.decode('utf-8').split('\0') if p]
        # Inspect exact index bytes, not only the working tree that may differ.
        def read(name):
            return subprocess.check_output(['git', 'show', ':' + name], cwd=ROOT)
    else:
        paths = [p.relative_to(ROOT).as_posix() for p in ROOT.rglob('*')
                 if p.is_file() and not any(x in BLOCKED_DIRS or x == '.git' for x in p.relative_to(ROOT).parts)]
        def read(name):
            return (ROOT / name).read_bytes()
    findings = []
    for name in paths:
        p = Path(name)
        if (any(x in BLOCKED_DIRS for x in p.parts) or '/docs/evidence/' in '/' + name
                or p.suffix.lower() in BLOCKED_SUFFIXES
                or (p.name.startswith('.env') and p.name != '.env.example')):
            findings.append((name, 0, 'excluded-file'))
            continue
        if (ROOT / name).is_symlink():
            findings.append((name, 0, 'symlink'))
            continue
        try:
            text = read(name).decode('utf-8-sig')
        except UnicodeDecodeError:
            findings.append((name, 0, 'unreviewed-binary'))
            continue
        for label, pattern in PATTERNS.items():
            for match in re.finditer(pattern, text):
                findings.append((name, text.count('\n', 0, match.start()) + 1, label))
    for name, line, label in findings:
        print(f'{name}:{line}: {label}')
    print(f'Scanned {len(paths)} files ({"Git index" if indexed else "source tree"}); {len(findings)} findings.')
    return 1 if findings or not paths else 0


if __name__ == '__main__':
    sys.exit(main())
