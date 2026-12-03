"""Visibility state kept outside the immutable split manifest and ZIPs."""
from pathlib import Path


def removal_marker(directory: Path) -> Path:
    marker = directory / '.removed.json'
    if marker.is_symlink() or marker.resolve() != marker:
        raise ValueError('分割刪除標記不可轉址。')
    return marker


def is_removed(directory: Path) -> bool:
    marker = removal_marker(directory)
    if marker.exists() and not marker.is_file():
        raise ValueError('分割刪除標記格式不符。')
    return marker.is_file()
