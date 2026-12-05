"""显式准备固定摘要的官方 tokenizer，仅保存两个 JSON 工件。"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
from pathlib import Path
import zipfile

import httpx

from faultlens.tokens import ARCHIVE_SHA256, FILE_SHA256, TOKENIZER_URL, load_tokenizer, validate_data

MAX_ARCHIVE_BYTES = 128 * 1024 * 1024


def prepare_tokenizer(destination: Path) -> None:
    """下载并校验官方 ZIP，只读取允许的 JSON，不提取或执行 Python 文件。

    Args:
        destination: 存储两个经过校验 JSON 文件的本地目录。

    Raises:
        ValueError: 下载过大、ZIP 或 JSON 摘要不匹配、工件无法加载。
        httpx.HTTPError: 官方下载请求失败。
        OSError: 本地工件无法写入。
    """
    archive = bytearray()
    with httpx.Client(trust_env=False, follow_redirects=False, timeout=60) as client:
        with client.stream("GET", TOKENIZER_URL) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes():
                if len(archive) + len(chunk) > MAX_ARCHIVE_BYTES:
                    raise ValueError("官方 tokenizer ZIP 超过准备限额")
                archive.extend(chunk)
    if hashlib.sha256(archive).hexdigest() != ARCHIVE_SHA256:
        raise ValueError("官方 tokenizer ZIP 摘要不匹配")
    with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
        files = {}
        for name in FILE_SHA256:
            member = bundle.getinfo("deepseek_v4_tokenizer/" + name)
            if member.file_size > MAX_ARCHIVE_BYTES:
                raise ValueError("官方 tokenizer JSON 超过准备限额")
            data = bundle.read(member)
            validate_data(name, data)
            files[name] = data
    destination.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (destination / name).write_bytes(data)
    load_tokenizer(destination)


def main() -> None:
    """执行显式联网准备命令，输出固定工件摘要；不读取模型凭证或部署配置。

    Raises:
        ValueError: 工件校验失败。
        httpx.HTTPError: 官方下载失败。
        OSError: 本地写入失败。
    """
    parser = argparse.ArgumentParser(description="准备固定官方 V4 tokenizer JSON（不调用模型 API）")
    parser.add_argument("--destination", type=Path, default=Path(".local/deepseek-v4"))
    args = parser.parse_args()
    prepare_tokenizer(args.destination)
    print(json.dumps({"archive_sha256": ARCHIVE_SHA256, "files_sha256": FILE_SHA256}))


if __name__ == "__main__":
    main()
