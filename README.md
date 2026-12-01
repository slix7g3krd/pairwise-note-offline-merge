# pairwise-note-offline-merge

## 领域

应用开发

## 主题

离线笔记三方归并与附件占位

## 说明

合并按字符级三方归并、附件按内容哈希占位、队列按事务日志恢复。

## 目录

- `cross/__init__.py`
- `cross/notemerge.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_notemerge.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
