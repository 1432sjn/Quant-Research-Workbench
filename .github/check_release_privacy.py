"""Scan the release index without printing potentially sensitive contents."""
from hashlib import sha256
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
# A new export must be reviewed again, even if it has the same file name.
APPENDIX = 'OpenAssetPricing 既有因子於台股市場的實證分析/第一版修訂稿_研究數據附錄'
REVIEWED_FILES = {
    f'{APPENDIX}/00_附錄總覽.xlsx': '6890c082006ca6e070ed1a7715ef1ad1333936cf54d5c34051b540e6b56533f2',
    f'{APPENDIX}/A_報告圖表.xlsx': 'ce29e664078ba4dd467202adddc413f404fdc349d914189405e74c61ccfe8d5b',
    f'{APPENDIX}/B_主要期限.xlsx': '715c3629040c1789b15be0be586f248db988869f99c7b3f4d94ce03513eff007',
    f'{APPENDIX}/C_因子與日曆.xlsx': '887c3bbe5fd15364312723bd0c2b1d916a0b8729f14e3c699eeb157df25836a3',
    f'{APPENDIX}/D_補充檢驗.xlsx': 'c63e22a56092609f2d5d05a42365ee4c47d0f59b02e4dc58b12610a9634a4701',
    f'{APPENDIX}/臺灣股票市場之大規模預測因子實證研究_第一版修訂稿.pdf': '1d18d8347c20ccebea060e854b248e6a9535e65aef4e10484c6049c6968d8d72',
    f'{APPENDIX}/臺灣股票市場之大規模預測因子實證研究_第一版修訂稿.docx': '1c570db5ff329009bd728396e8376141e1767db764e934ffc0030b594b48b29f',
}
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
        if (ROOT / name).is_symlink():
            findings.append((name, 0, 'symlink'))
            continue
        if name in REVIEWED_FILES:
            if sha256(read(name)).hexdigest() != REVIEWED_FILES[name]:
                findings.append((name, 0, 'unreviewed-document-version'))
            continue
        if (any(x in BLOCKED_DIRS for x in p.parts) or '/docs/evidence/' in '/' + name
                or p.suffix.lower() in BLOCKED_SUFFIXES
                or (p.name.startswith('.env') and p.name != '.env.example')):
            findings.append((name, 0, 'excluded-file'))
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
