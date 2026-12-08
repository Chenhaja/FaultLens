"""显式从本地审核工件准备固定 V4.1 词表，绝不联网或保存 Python。"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from faultlens.tokens import FILE_SHA256, load_tokenizer, validate_data


def prepare_tokenizer(destination: Path, source: Path) -> None:
    """从显式本地来源校验并复制白名单数据，验证失败前不写目标。

    Args:
        destination: 目标数据目录。
        source: 已下载并审核的固定 V4.1 工件目录。

    Raises:
        ValueError: 文件缺失或摘要不匹配。
        OSError: 本地工件不能读写。
    """
    files = {name: (source / name).read_bytes() for name in FILE_SHA256}
    for name, data in files.items():
        validate_data(name, data)
    load_tokenizer(source)
    destination.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (destination / name).write_bytes(data)
    load_tokenizer(destination)


def main() -> None:
    """执行显式离线准备，不读取模型凭证或部署配置。

    Raises:
        ValueError: 工件校验失败。
        OSError: 本地工件不能读写。
    """
    parser = argparse.ArgumentParser(description="离线准备固定官方 V4.1 tokenizer 数据")
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    prepare_tokenizer(args.destination, args.source)
    print(json.dumps({"files_sha256": FILE_SHA256}))


if __name__ == "__main__":
    main()
